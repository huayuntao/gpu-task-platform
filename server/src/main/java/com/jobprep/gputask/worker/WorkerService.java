package com.jobprep.gputask.worker;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.jobprep.gputask.auth.AuthMapper;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.common.TaskSettings;
import com.jobprep.gputask.event.Outbox;
import com.jobprep.gputask.experiment.CodeStore;
import com.jobprep.gputask.script.Script;
import com.jobprep.gputask.script.ScriptMapper;
import com.jobprep.gputask.script.ScriptParams;
import com.jobprep.gputask.search.EarlyStop;
import com.jobprep.gputask.task.Attempt;
import com.jobprep.gputask.task.AttemptMapper;
import com.jobprep.gputask.task.LiveLog;
import com.jobprep.gputask.task.PointMapper.Point;
import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.task.TaskMapper;
import com.jobprep.gputask.task.TaskMapper.Candidate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/** 执行机的操作：领取任务、续租、交结果。 */
@Service
public class WorkerService {

    private static final Logger log = LoggerFactory.getLogger(WorkerService.class);

    /** 一次多取几个候选：第一个被别人抢走时，接着试下一个。 */
    private static final int CANDIDATES = 10;

    private static final int MAX_LOG_CHARS = 64_000;

    private static final int MAX_REPORT_CHARS = 2_000_000;

    private static final int MAX_METRICS = 20;

    /** 一次最多收多少轮。执行机已经抽稀过，这里只是兜底。 */
    private static final int MAX_STEPS = 200;

    private static final int MAX_METRIC_NAME = 50;

    private final TaskMapper tasks;

    private final AttemptMapper attempts;

    private final AuthMapper users;

    private final ScriptMapper scripts;

    private final ScriptParams scriptParams;

    private final LiveLog liveLog;

    private final EarlyStop earlyStop;

    private final CodeStore codes;

    private final Outbox outbox;

    private final TaskSettings settings;

    private final TransactionTemplate tx;

    public WorkerService(TaskMapper tasks, AttemptMapper attempts, AuthMapper users, ScriptMapper scripts,
            ScriptParams scriptParams, LiveLog liveLog, EarlyStop earlyStop, CodeStore codes, Outbox outbox,
            TaskSettings settings, TransactionTemplate tx) {
        this.tasks = tasks;
        this.attempts = attempts;
        this.users = users;
        this.scripts = scripts;
        this.scriptParams = scriptParams;
        this.liveLog = liveLog;
        this.earlyStop = earlyStop;
        this.codes = codes;
        this.outbox = outbox;
        this.settings = settings;
        this.tx = tx;
    }

    /** input 是要写成文件给脚本读的 JSON，大多数任务没有。idleLimitS：多少秒没有新输出就当作卡住，0 表示不管。 */
    public record ClaimedTask(long taskId, int attempt, int gpuNeed, List<String> command, String input, int idleLimitS) {
    }

    /** 脚本某一轮的指标。 */
    public record Step(int step, JsonNode metrics) {
    }

    /** steps 是上次续租之后新增的轮次。 */
    public record RunningTask(long taskId, int attempt, String logTail, List<Step> steps) {
    }

    /** savedStep：指标已经存到第几轮，这之前的不用再发；没存成就是空，执行机下次会重发。 */
    public record RenewResult(long taskId, int attempt, Action action, Integer savedStep) {
    }

    /**
     * 执行机接下来该怎么做：CONTINUE 继续跑；CANCEL 用户取消了，或者平台决定提前停止，停下并交结果；
     * STOP 任务已经不归你，停下，结果不用交。
     */
    public enum Action {
        CONTINUE, CANCEL, STOP
    }

    /** code 是启动时的代码，文件名对应内容。 */
    public record FinishRequest(long taskId, int attempt, int exitCode, String logTail, JsonNode metrics, List<Step> steps,
            JsonNode report, Map<String, String> code) {
    }

    /** 领取一个任务，没有就返回 null。freeCpu 是这台机器还能接几个不用显卡的任务。 */
    public ClaimedTask claim(Caller worker, int freeGpu, int freeCpu) {
        boolean cpu = freeCpu > 0 && tasks.cpuTaskWaiting();
        if (freeGpu == 0 && !cpu) {
            return null;
        }
        int minGpu = cpu ? 0 : 1;
        // 攒卡（默认关闭）。有大任务等太久了：卡够就先给它；不够，就由空卡最多的那一台攒卡，其他机器照常接任务
        // 不能让所有机器都攒：用真实日志回放时试过，平均等待从 0.5 小时涨到 37 小时
        Candidate big = settings.reserveAfterSeconds() == 0 ? null
                : tasks.starvingBigTask(worker.maxGpu(), settings.reserveAfterSeconds());
        if (big != null && big.gpuNeed() <= freeGpu) {
            ClaimedTask claimed = tx.execute(status -> tryClaim(big, worker.id(), false));
            if (claimed != null) {
                return claimed;
            }
        }
        else if (big != null && Objects.equals(tasks.workerWithMostFreeGpu(big.gpuNeed()), worker.id())) {
            return null;
        }
        // 很多执行机同时来领时，看到的是同一张名单。第一轮谁被锁着就跳过谁，各领各的；
        // 一个都没领到，说明排队的人都正被别的执行机处理，第二轮重新查一次名单，排队等
        for (boolean wait : new boolean[] {false, true}) {
            List<Candidate> candidates = settings.fair() ? tasks.fairCandidates(minGpu, freeGpu, CANDIDATES)
                    : tasks.fifoCandidates(minGpu, freeGpu, CANDIDATES);
            for (Candidate c : candidates) {
                ClaimedTask claimed = tx.execute(status -> tryClaim(c, worker.id(), wait));
                if (claimed != null) {
                    return claimed;
                }
            }
            if (candidates.isEmpty()) {
                return null;
            }
        }
        return null;
    }

    /**
     * 在一个事务里：检查限额 → 改任务状态 → 记录这次执行。
     *
     * 第一条语句必须是“锁住用户那一行”。MySQL 默认的隔离级别下，事务里第一次普通查询看到的数据会固定下来；
     * 如果先查再锁，等到锁以后算出来的占卡数还是旧的，两个任务就可能同时通过限额检查。
     * 查候选任务放在事务外面，也是这个原因。
     */
    private ClaimedTask tryClaim(Candidate c, long workerId, boolean wait) {
        Integer maxGpu = wait ? Integer.valueOf(users.lockMaxGpu(c.userId())) : users.tryLockMaxGpu(c.userId());
        if (maxGpu == null || tasks.usedGpu(c.userId()) + c.gpuNeed() > maxGpu) {
            return null;
        }
        // 多台执行机可能看到同一批候选，带着“状态仍是等待中”的条件，只有一台能改成功
        if (tasks.claim(c.id(), workerId, settings.leaseSeconds()) == 0) {
            return null;
        }
        Task t = tasks.findById(c.id());
        Script script = scripts.findById(t.scriptId());
        List<String> command = scriptParams.buildCommand(script, t.params());
        attempts.insert(t.id(), t.attempt(), workerId, scriptParams.json(command));
        return new ClaimedTask(t.id(), t.attempt(), t.gpuNeed(), command, tasks.input(t.id()), script.idleLimitS());
    }

    /** 续租，顺便带上最新的日志和指标。 */
    public RenewResult renew(long workerId, RunningTask r) {
        if (tasks.renew(r.taskId(), workerId, r.attempt(), settings.leaseSeconds()) == 0) {
            return new RenewResult(r.taskId(), r.attempt(), Action.STOP, null);
        }
        liveLog.save(r.taskId(), r.attempt(), tail(r.logTail()));
        Integer saved = saveSteps(r.taskId(), r.attempt(), r.steps());
        Action action = tasks.stopRequested(r.taskId()) ? Action.CANCEL : Action.CONTINUE;
        return new RenewResult(r.taskId(), r.attempt(), action, saved);
    }

    /** 返回存到第几轮。存不进去只记日志、返回空，不能影响续租和交结果，否则好好的任务会被收回。 */
    public Integer saveSteps(long taskId, int attempt, List<Step> steps) {
        if (steps == null || steps.isEmpty()) {
            return null;
        }
        try {
            List<Point> points = steps.stream().limit(MAX_STEPS).sorted(Comparator.comparing(Step::step))
                    .map(s -> new Point(taskId, s.step(), cleanMetrics(s.metrics()))).filter(p -> p.metrics() != null).toList();
            if (!points.isEmpty()) {
                earlyStop.saveAndCheck(taskId, attempt, points);
            }
        }
        catch (RuntimeException e) {
            log.warn("任务 {} 的中间指标没有存成，等执行机重发", taskId, e);
            return null;
        }
        return steps.stream().limit(MAX_STEPS).mapToInt(Step::step).max().getAsInt();
    }

    /**
     * 交结果。只认“这台执行机、这一次执行”的结果；任务已经换人执行时，旧结果会被拒绝。
     * 网络超时后执行机会重发，所以同一份结果交两次也算成功。
     * 结果和待发消息在同一个事务里写入：不会出现结果存了、通知却永远不发的情况。
     * 代码在事务外面先存：存不成时结果照样能交。
     */
    public void finish(long workerId, FinishRequest req) {
        String codeHash = codes.save(req.code());
        tx.executeWithoutResult(status -> saveResult(workerId, req, codeHash));
    }

    private void saveResult(long workerId, FinishRequest req, String codeHash) {
        if (tasks.finish(req.taskId(), workerId, req.attempt(), req.exitCode()) == 1) {
            attempts.finish(req.taskId(), req.attempt(), req.exitCode(), tail(req.logTail()),
                    cleanMetrics(req.metrics()), report(req.report()), codeHash);
            String status = tasks.findById(req.taskId()).status();
            outbox.add("task." + status.toLowerCase(), Map.of("taskId", req.taskId(), "attempt", req.attempt()));
            return;
        }
        Attempt done = attempts.find(req.taskId(), req.attempt());
        boolean resend = done != null && done.workerId() == workerId && done.exitCode() != null
                && done.exitCode() == req.exitCode();
        if (!resend) {
            throw ApiException.conflict("任务已经不归你执行，这份结果作废");
        }
    }

    /** 只留下数字。格式不对的指标直接丢掉，不能拒绝请求：指标没了可以重算，任务结果丢了就要重跑。 */
    static String cleanMetrics(JsonNode metrics) {
        ObjectNode out = JsonNodeFactory.instance.objectNode();
        if (metrics != null && metrics.isObject()) {
            metrics.fields().forEachRemaining(e -> {
                boolean ok = e.getValue().isNumber() && Double.isFinite(e.getValue().asDouble());
                if (ok && e.getKey().length() <= MAX_METRIC_NAME && out.size() < MAX_METRICS) {
                    out.put(e.getKey(), e.getValue().asDouble());
                }
            });
        }
        return out.isEmpty() ? null : out.toString();
    }

    /** 太大的报告不存，任务结果不受影响；流水线要用到它时会发现没有清单。 */
    private static String report(JsonNode report) {
        String text = report == null || !report.isObject() ? null : report.toString();
        return text == null || text.length() > MAX_REPORT_CHARS ? null : text;
    }

    private static String tail(String log) {
        return log == null || log.length() <= MAX_LOG_CHARS ? log : log.substring(log.length() - MAX_LOG_CHARS);
    }
}
