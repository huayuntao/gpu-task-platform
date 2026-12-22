package com.jobprep.gputask.ops;

import java.time.Duration;
import java.util.function.Function;

import com.jobprep.gputask.common.JobLock;
import com.jobprep.gputask.event.ConsumedMapper;
import com.jobprep.gputask.event.Outbox.OutboxMapper;
import com.jobprep.gputask.ops.OpsMapper.Sample;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** 定时记录运行状况，清理过期数据。 */
@Component
public class Housekeeping {

    private final OpsMapper ops;

    private final OutboxMapper outbox;

    private final ConsumedMapper consumed;

    private final JobLock lock;

    private volatile Sample latest;

    public Housekeeping(OpsMapper ops, OutboxMapper outbox, ConsumedMapper consumed, JobLock lock, MeterRegistry registry) {
        this.ops = ops;
        this.outbox = outbox;
        this.consumed = consumed;
        this.lock = lock;
        gauge(registry, "tasks.waiting", "排队的任务", Sample::waiting);
        gauge(registry, "tasks.oldest.wait.seconds", "排得最久的任务等了多少秒", Sample::oldestWaitS);
        gauge(registry, "tasks.running", "正在跑的任务", Sample::running);
        gauge(registry, "workers.online", "15 秒内来过的执行机", Sample::workersOnline);
        gauge(registry, "outbox.pending", "还没发出去的消息。一直涨，说明 RabbitMQ 停了，或者有消息没有队列要", Sample::outboxPending);
    }

    private void gauge(MeterRegistry registry, String name, String description, Function<Sample, Integer> value) {
        Gauge.builder(name, () -> latest == null ? null : value.apply(latest)).description(description).register(registry);
    }

    /**
     * 每份平台都每 10 秒查一次，留给监控来取；往库里记一行的只有一份，谁先到谁记。锁 9 秒、不主动释放：这 10 秒里只记一行，图上不会有重复的点；
     * 记的那份停了，下一个 10 秒由另一份接上。Redis 连不上就跳过，少一个点没关系。
     */
    @Scheduled(fixedRate = 10_000)
    void sample() {
        latest = ops.current();
        if (lock.tryLock("sample", Duration.ofSeconds(9), null) != null) {
            ops.saveSample(latest);
        }
    }

    /**
     * 去重记录要比消息留得久：消息还可能重发时，记录不能先被删掉。
     * 两份平台同时删，会互相等行锁，所以只让一份做；做完释放。Redis 连不上就照常做，删两遍也不出错。
     */
    @Scheduled(cron = "0 30 4 * * *")
    void cleanUp() {
        String token = lock.tryLock("cleanup", Duration.ofMinutes(30), "redis-down");
        if (token == null) {
            return;
        }
        try {
            ops.deleteOldSamples();
            while (outbox.deleteOld() > 0) {
                // 每次最多删 5000 行，避免一条语句锁太久
            }
            while (consumed.deleteOld() > 0) {
                // 同上
            }
        }
        finally {
            lock.unlock("cleanup", token);
        }
    }
}
