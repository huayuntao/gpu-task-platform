package com.jobprep.gputask.task;

import java.util.List;
import java.util.Map;
import java.util.Set;

import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.batch.BatchMapper;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.common.TaskSettings;
import com.jobprep.gputask.script.Script;
import com.jobprep.gputask.script.ScriptMapper;
import com.jobprep.gputask.script.ScriptParams;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** 成员的操作：提交、查看、取消、重跑。 */
@Service
public class TaskService {

    private static final int PAGE_SIZE = 20;

    /** 最高优先级：排在最前，而且不用等就收回借出去的卡。推理服务用它。 */
    public static final int MAX_PRIORITY = 9;

    private static final Set<String> STATUSES =
            Set.of(Task.WAITING, Task.RUNNING, Task.SUCCESS, Task.FAILED, Task.CANCELLED, Task.SKIPPED, Task.PRUNED);

    private final TaskMapper tasks;

    private final AttemptMapper attempts;

    private final ScriptMapper scripts;

    private final ScriptParams scriptParams;

    private final SubmitLimiter limiter;

    private final LiveLog liveLog;

    private final BatchMapper batches;

    private final TaskSettings settings;

    public TaskService(TaskMapper tasks, AttemptMapper attempts, ScriptMapper scripts, ScriptParams scriptParams,
            SubmitLimiter limiter, LiveLog liveLog, BatchMapper batches, TaskSettings settings) {
        this.settings = settings;
        this.tasks = tasks;
        this.attempts = attempts;
        this.scripts = scripts;
        this.scriptParams = scriptParams;
        this.limiter = limiter;
        this.liveLog = liveLog;
        this.batches = batches;
    }

    public record SubmitRequest(String submitNo, long scriptId, Map<String, Object> params, int gpuNeed, int priority) {
    }

    /** liveLog：正在执行时的最新日志，其他时候为空。 */
    public record TaskDetail(Task task, List<Attempt> attempts, String liveLog) {
    }

    /**
     * 提交任务。同一个提交编号来多少次，都只有一个任务。
     * 不先查再插：两个请求可能同时查到“没有”，然后都插入。直接插入，让唯一索引来挡。
     */
    public Task submit(Caller caller, SubmitRequest req) {
        Script script = checkSubmit(caller, req.submitNo(), req.scriptId(), req.gpuNeed());
        if (req.priority() < 0 || req.priority() > MAX_PRIORITY || (req.priority() > 0 && !caller.admin())) {
            throw ApiException.badRequest("只有管理员能提高优先级，范围是 0 到 " + MAX_PRIORITY);
        }
        String params = scriptParams.check(script, req.params());
        try {
            tasks.insert(caller.id(), req.submitNo(), script.id(), params, req.gpuNeed(), req.priority());
        }
        catch (DuplicateKeyException e) {
            Task old = tasks.findBySubmitNo(caller.id(), req.submitNo());
            boolean same = old.scriptId().equals(script.id()) && old.gpuNeed() == req.gpuNeed()
                    && old.priority() == req.priority() && scriptParams.same(old.params(), params);
            if (!same) {
                throw ApiException.conflict("这个提交编号已经用过，内容却不一样");
            }
            return old;
        }
        return tasks.findBySubmitNo(caller.id(), req.submitNo());
    }

    /** 单个提交和整批提交共用的检查，返回要执行的脚本。 */
    public Script checkSubmit(Caller caller, String submitNo, long scriptId, int gpuNeed) {
        if (submitNo == null || submitNo.isBlank() || submitNo.length() > 64) {
            throw ApiException.badRequest("提交编号不能为空，也不能超过 64 个字符");
        }
        if (!limiter.allow(caller.id())) {
            throw ApiException.tooMany("提交太频繁，请一分钟后再试");
        }
        Script script = scripts.findEnabled(scriptId);
        if (script == null) {
            throw ApiException.badRequest("脚本不存在或已停用");
        }
        // 能接着训练的脚本，超出限额的部分可以借别人空着的卡，最多到最大的那台机器；其他脚本不能超出限额
        boolean borrow = settings.borrow() && Boolean.TRUE.equals(script.resumable());
        int most = borrow ? Math.max(caller.maxGpu(), tasks.biggestWorker()) : caller.maxGpu();
        if (gpuNeed < 1 || gpuNeed > most) {
            throw ApiException.badRequest(borrow ? "最多 " + most + " 张卡（最大的那台执行机），至少要 1 张"
                    : "你最多能用 " + caller.maxGpu() + " 张卡，至少要 1 张");
        }
        return script;
    }

    public List<Task> list(Caller caller, String status, Long beforeId) {
        if (status != null && !STATUSES.contains(status)) {
            throw ApiException.badRequest("没有这个状态");
        }
        return tasks.list(caller.admin() ? null : caller.id(), status, beforeId, PAGE_SIZE);
    }

    public TaskDetail detail(Caller caller, long id) {
        Task t = mine(caller, id);
        String live = t.status().equals(Task.RUNNING) ? liveLog.read(id, t.attempt()) : null;
        return new TaskDetail(t, attempts.listByTask(id), live);
    }

    /**
     * 先查是不是本人的任务，再改。真正防止并发出错的，是 UPDATE 里的状态条件。
     * 等待中的直接取消；运行中的先记下申请，执行机下次续租时（最多 5 秒）会停下来。
     */
    public void cancel(Caller caller, long id) {
        mine(caller, id);
        if (tasks.cancelWaiting(id) == 0 && tasks.requestCancel(id) == 0) {
            throw ApiException.conflict("任务已经结束，不能取消");
        }
    }

    @Transactional
    public void retry(Caller caller, long id) {
        Task t = mine(caller, id);
        if (tasks.retry(id) == 0) {
            throw ApiException.conflict("只能重跑失败或已取消的任务");
        }
        if (t.batchId() != null) {
            batches.nextRound(t.batchId());
        }
    }

    /** 别人的任务也返回“不存在”，不透露这个编号有没有任务。 */
    private Task mine(Caller caller, long id) {
        Task t = tasks.findById(id);
        if (t == null || (!caller.admin() && t.userId() != caller.id())) {
            throw ApiException.notFound("任务不存在");
        }
        return t;
    }
}
