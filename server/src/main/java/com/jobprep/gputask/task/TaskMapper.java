package com.jobprep.gputask.task;

import java.util.List;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

/**
 * 改状态的语句都带着“当前状态必须是什么”的条件，返回值是影响的行数：
 * 1 表示改成功，0 表示已经被别人抢先改掉了。
 */
@Mapper
public interface TaskMapper {

    /** 一个可以领取的任务。 */
    record Candidate(Long id, Long userId, Integer gpuNeed) {
    }

    /** 租约过期的任务。 */
    record Expired(Long id, Integer attempt) {
    }

    /** 借着卡在跑的任务。used 是提交人现在一共占了几张卡，超出 maxGpu 的部分是借来的。 */
    record Borrowed(Long id, Integer attempt, Long userId, Integer gpuNeed, Long workerId, Integer maxGpu, Integer used) {
    }

    /** 一台在线执行机还空着几张卡。 */
    record Free(Long workerId, Integer free) {
    }

    // ---------- 提交和查询 ----------

    /** 唯一索引 uk_task_submit 保证同一个人的同一个提交编号只能插入一次，重复时抛 DuplicateKeyException。 */
    @Insert("""
            INSERT INTO task (user_id, submit_no, script_id, params, gpu_need, priority, status)
            VALUES (#{userId}, #{submitNo}, #{scriptId}, #{params}, #{gpuNeed}, #{priority}, 'WAITING')
            """)
    void insert(@Param("userId") long userId, @Param("submitNo") String submitNo, @Param("scriptId") long scriptId,
            @Param("params") String params, @Param("gpuNeed") int gpuNeed, @Param("priority") int priority);

    Task findBySubmitNo(@Param("userId") long userId, @Param("submitNo") String submitNo);

    Task findById(long id);

    /** 列表：userId 为空表示看所有人的（管理员）。beforeId 是上一页最后一条的 id，用它翻页不会越翻越慢。 */
    List<Task> list(@Param("userId") Long userId, @Param("status") String status, @Param("beforeId") Long beforeId,
            @Param("limit") int limit);

    // ---------- 领取 ----------

    /** 执行机写成文件给脚本读的内容，大多数任务没有。 */
    @Select("SELECT input FROM task WHERE id = #{id}")
    String input(long id);

    /** 有没有不用显卡的任务在等。 */
    @Select("SELECT EXISTS (SELECT 1 FROM task WHERE status = 'WAITING' AND gpu_need = 0)")
    boolean cpuTaskWaiting();

    /**
     * 公平排队：每人只出一个任务（优先级最高、提交最早的），当前占卡少的人排在前面。
     * minGpu 是 0 时也包括不用显卡的任务，是 1 时只看要用显卡的。
     * 刚被收回的任务，一段时间内只让原来那台机器（workerId）领，检查点在那里。
     */
    List<Candidate> fairCandidates(@Param("minGpu") int minGpu, @Param("freeGpu") int freeGpu, @Param("workerId") long workerId,
            @Param("limit") int limit);

    /** 先来先服务，只用来和公平排队对比。 */
    List<Candidate> fifoCandidates(@Param("minGpu") int minGpu, @Param("freeGpu") int freeGpu, @Param("workerId") long workerId,
            @Param("limit") int limit);

    /** 借卡：超出提交人限额、脚本能接着训练的任务。排序和公平排队一样，占卡少的人先借。 */
    List<Candidate> borrowCandidates(@Param("freeGpu") int freeGpu, @Param("workerId") long workerId, @Param("limit") int limit);

    /** 要两张卡以上、等了太久的任务里，最早的一个；没有就是 null。 */
    Candidate starvingBigTask(@Param("gpuTotal") int gpuTotal, @Param("waitSeconds") int waitSeconds);

    /** 该由哪台机器给它攒卡：空卡最多的那台。它不再接小任务，空卡只会变多，所以不会换来换去。 */
    Long workerWithMostFreeGpu(int gpuNeed);

    @Select("SELECT COALESCE(SUM(gpu_need), 0) FROM task WHERE user_id = #{userId} AND status = 'RUNNING'")
    int usedGpu(long userId);

    /** 启用的执行机里，卡最多的那台有几张。借卡的任务最多能要这么多。 */
    @Select("SELECT COALESCE(MAX(gpu_total), 0) FROM worker WHERE enabled")
    int biggestWorker();

    @Update("""
            UPDATE task SET status = 'RUNNING', worker_id = #{workerId}, attempt = attempt + 1, started_at = NOW(3),
                            finished_at = NULL, next_run_at = NULL, cancel_requested = 0, prune_requested = 0,
                            preempt_at = NULL, resume_until = NULL, note = NULL,
                            lease_until = NOW(3) + INTERVAL #{leaseSeconds} SECOND
            WHERE id = #{id} AND status = 'WAITING'
            """)
    int claim(@Param("id") long id, @Param("workerId") long workerId, @Param("leaseSeconds") int leaseSeconds);

    // ---------- 执行中 ----------

    /**
     * 要收回的任务，过了 overdueSeconds 还没退出，就不再续租：不能全靠执行机配合，租约到期后照常收回。
     */
    @Update("""
            UPDATE task SET lease_until = NOW(3) + INTERVAL #{leaseSeconds} SECOND
            WHERE id = #{id} AND worker_id = #{workerId} AND attempt = #{attempt} AND status = 'RUNNING'
              AND (preempt_at IS NULL OR preempt_at > NOW(3) - INTERVAL #{overdueSeconds} SECOND)
            """)
    int renew(@Param("id") long id, @Param("workerId") long workerId, @Param("attempt") int attempt,
            @Param("leaseSeconds") int leaseSeconds, @Param("overdueSeconds") int overdueSeconds);

    /** 执行机接下来该怎么做：CANCEL 用户取消或提前停止；PREEMPT 借来的卡要还；CONTINUE 继续。 */
    @Select("SELECT IF(cancel_requested OR prune_requested, 'CANCEL', IF(preempt_at IS NOT NULL, 'PREEMPT', 'CONTINUE')) FROM task WHERE id = #{id}")
    String action(long id);

    /** 平台决定提前停止，note 写清楚落后了多少。 */
    @Update("""
            UPDATE task SET prune_requested = 1, note = #{note}
            WHERE id = #{id} AND attempt = #{attempt} AND status = 'RUNNING' AND prune_requested = 0
            """)
    int requestPrune(@Param("id") long id, @Param("attempt") int attempt, @Param("note") String note);

    /**
     * “停下”和“跑完”可能同时发生，以执行机交来的退出码为准：0 就是跑完了，结果有用，算成功。
     * 不是 0 的：用户取消过，算已取消；平台要求提前停止，算提前停止；借来的卡被收回，重新排队；否则是失败。
     * 重新排队时记下这台机器，resumeSeconds 秒内只让它领，好从它那里的检查点接着训练。
     * MySQL 从左到右执行赋值，后面的列看到的是已经改过的 status，worker_id 和 preempt_at 要放在用到它们的列后面改。
     */
    @Update("""
            UPDATE task SET lease_until = NULL,
                            status = IF(#{exitCode} = 0, 'SUCCESS', IF(cancel_requested = 1, 'CANCELLED',
                                     IF(prune_requested = 1, 'PRUNED', IF(preempt_at IS NOT NULL, 'WAITING', 'FAILED')))),
                            finished_at = IF(status = 'WAITING', NULL, NOW(3)),
                            note = IF(status = 'PRUNED', note, IF(status = 'WAITING', '借用的卡被收回，重新排队，回来后从检查点接着训练', NULL)),
                            queued_at = IF(status = 'WAITING', NOW(3), queued_at),
                            preempted = preempted + (status = 'WAITING'),
                            resume_worker_id = IF(status = 'WAITING', worker_id, resume_worker_id),
                            resume_until = IF(status = 'WAITING', NOW(3) + INTERVAL #{resumeSeconds} SECOND, NULL),
                            worker_id = IF(status = 'WAITING', NULL, worker_id),
                            preempt_at = NULL
            WHERE id = #{id} AND worker_id = #{workerId} AND attempt = #{attempt} AND status = 'RUNNING'
            """)
    int finish(@Param("id") long id, @Param("workerId") long workerId, @Param("attempt") int attempt,
            @Param("exitCode") int exitCode, @Param("resumeSeconds") int resumeSeconds);

    @Select("SELECT id, attempt FROM task WHERE status = 'RUNNING' AND lease_until < NOW(3) ORDER BY lease_until LIMIT 100")
    List<Expired> findExpired();

    /**
     * 收回租约过期的任务。本来就要停的，不用再排队；正在收回借用卡的，重新排队，不算一次重试；
     * 自动重试次数没用完的重新排队；否则算失败。
     * 再检查一次 lease_until：查出来之后，执行机可能刚好续租成功。
     * MySQL 从左到右执行赋值，用到 worker_id、auto_retries、preempt_at 的列要放在改它们之前。
     */
    @Update("""
            UPDATE task SET status = IF(cancel_requested = 1, 'CANCELLED', IF(prune_requested = 1, 'PRUNED',
                                     IF(preempt_at IS NOT NULL OR auto_retries < #{maxRetries}, 'WAITING', 'FAILED'))),
                            finished_at = IF(status = 'WAITING', NULL, NOW(3)),
                            preempted = preempted + (preempt_at IS NOT NULL AND status = 'WAITING'),
                            resume_worker_id = IF(preempt_at IS NOT NULL, worker_id, resume_worker_id),
                            resume_until = IF(preempt_at IS NOT NULL AND status = 'WAITING', NOW(3) + INTERVAL #{resumeSeconds} SECOND, NULL),
                            worker_id = NULL, lease_until = NULL, queued_at = NOW(3),
                            auto_retries = auto_retries + (preempt_at IS NULL),
                            preempt_at = NULL
            WHERE id = #{id} AND attempt = #{attempt} AND status = 'RUNNING' AND lease_until < NOW(3)
            """)
    int reclaim(@Param("id") long id, @Param("attempt") int attempt, @Param("maxRetries") int maxRetries,
            @Param("resumeSeconds") int resumeSeconds);

    /** 这次执行是不是正被收回。收回时租约过期，要记成“被收回”，不是“执行机失去联系”。 */
    @Select("SELECT preempt_at IS NOT NULL FROM task WHERE id = #{id}")
    boolean beingPreempted(long id);

    // ---------- 收回借出去的卡 ----------

    /**
     * 限额内、等了 waitSeconds 秒以上、哪台机器的空卡都放不下的任务，按排队顺序。
     * 要几张卡相同的只取最前的一个：能不能收够只看要几张卡，前一个收不够，后面的也收不够。
     */
    List<Candidate> blockedTasks(@Param("waitSeconds") int waitSeconds);

    /** 锁住这个等待中的任务，多份平台同时替它收卡时排队；它已经不在等了就是 null。 */
    @Select("SELECT id FROM task WHERE id = #{id} AND status = 'WAITING' FOR UPDATE")
    Long lockWaiting(long id);

    /** 正在收回、卡还没腾出来的任务有几个。 */
    @Select("SELECT COUNT(*) FROM task WHERE status = 'RUNNING' AND preempt_at IS NOT NULL")
    int preempting();

    /** 借着卡在跑、可以收回的任务，最晚开始的在前：它跑得最少，换了机器也丢得最少。 */
    List<Borrowed> borrowed();

    /** 在线、启用、装得下 gpuNeed 张卡的执行机，各空着几张。 */
    List<Free> freeGpus(int gpuNeed);

    @Update("""
            UPDATE task SET preempt_at = NOW(3)
            WHERE id = #{id} AND attempt = #{attempt} AND status = 'RUNNING' AND preempt_at IS NULL
              AND cancel_requested = 0 AND prune_requested = 0
            """)
    int requestPreempt(@Param("id") long id, @Param("attempt") int attempt);

    // ---------- 取消和重跑 ----------

    @Update("UPDATE task SET status = 'CANCELLED', finished_at = NOW(3) WHERE id = #{id} AND status = 'WAITING'")
    int cancelWaiting(long id);

    @Update("UPDATE task SET cancel_requested = 1 WHERE id = #{id} AND status = 'RUNNING'")
    int requestCancel(long id);

    @Update("""
            UPDATE task SET status = 'WAITING', worker_id = NULL, started_at = NULL, finished_at = NULL, queued_at = NOW(3),
                            auto_retries = 0
            WHERE id = #{id} AND status IN ('FAILED', 'CANCELLED')
            """)
    int retry(long id);

    /** 自动重试：等待时间每次翻倍（10、20、40 秒），避免对方还没恢复就反复去撞。 */
    @Update("""
            UPDATE task SET status = 'WAITING', worker_id = NULL, started_at = NULL, finished_at = NULL, queued_at = NOW(3),
                            next_run_at = NOW(3) + INTERVAL 10 * POW(2, auto_retries) SECOND,
                            auto_retries = auto_retries + 1
            WHERE id = #{id} AND attempt = #{attempt} AND status = 'FAILED' AND auto_retries < #{maxRetries}
            """)
    int autoRetry(@Param("id") long id, @Param("attempt") int attempt, @Param("maxRetries") int maxRetries);
}
