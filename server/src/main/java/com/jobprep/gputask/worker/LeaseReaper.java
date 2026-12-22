package com.jobprep.gputask.worker;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import com.jobprep.gputask.common.TaskSettings;
import com.jobprep.gputask.event.Outbox;
import com.jobprep.gputask.task.AttemptMapper;
import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.task.TaskMapper;
import com.jobprep.gputask.task.TaskMapper.Expired;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** 定时收回租约过期的任务：执行机死了或断网了，任务重新排队。 */
@Component
public class LeaseReaper {

    private static final Logger log = LoggerFactory.getLogger(LeaseReaper.class);

    private final TaskMapper tasks;

    private final AttemptMapper attempts;

    private final Outbox outbox;

    private final TaskSettings settings;

    private final TransactionTemplate tx;

    /** 从什么时候开始，平台和数据库一直是正常的。 */
    private Instant healthySince;

    /** 测试时换成假时钟。 */
    Clock clock = Clock.systemUTC();

    public LeaseReaper(TaskMapper tasks, AttemptMapper attempts, Outbox outbox, TaskSettings settings,
            TransactionTemplate tx) {
        this.tasks = tasks;
        this.attempts = attempts;
        this.outbox = outbox;
        this.settings = settings;
        this.tx = tx;
    }

    /**
     * 平台刚启动、或数据库刚恢复时，所有租约看起来都过期了，其实是执行机没法续租。
     * 所以要先正常运行满一个租约的时间，再开始收回，否则一次重启就会误收所有任务。
     */
    @Scheduled(fixedDelayString = "${gputask.reap-interval-ms}")
    public void tick() {
        List<Expired> expired;
        try {
            expired = tasks.findExpired();
        }
        catch (RuntimeException e) {
            healthySince = null;
            log.warn("查询过期任务失败，恢复后会重新等待一个租约：{}", e.toString());
            return;
        }
        if (healthySince == null) {
            healthySince = clock.instant();
        }
        if (Duration.between(healthySince, clock.instant()).toSeconds() >= settings.leaseSeconds()) {
            expired.forEach(this::reclaim);
        }
    }

    /** 部署多份平台时，两边可能同时收回同一个任务；UPDATE 带着条件，只有一边能成功。 */
    public void reclaim(Expired e) {
        tx.executeWithoutResult(s -> {
            boolean preempting = tasks.beingPreempted(e.id());
            if (tasks.reclaim(e.id(), e.attempt(), settings.maxAutoRetries(), settings.resumeWaitSeconds()) == 0) {
                return;
            }
            attempts.lost(e.id(), e.attempt());
            if (preempting) {
                attempts.saveReason(e.id(), e.attempt(), WorkerService.PREEMPTED,
                        "借用的卡要收回，执行机没有按时交结果，平台停止续租、等租约到期后收回", "SYSTEM");
            }
            String status = tasks.findById(e.id()).status();
            log.warn("任务 {} 第 {} 次执行的租约过期，执行机失去联系，状态改为 {}", e.id(), e.attempt(), status);
            if (status.equals(Task.FAILED)) {
                outbox.add("task.analyzed", Map.of("taskId", e.id(), "attempt", e.attempt()));
            }
        });
    }
}
