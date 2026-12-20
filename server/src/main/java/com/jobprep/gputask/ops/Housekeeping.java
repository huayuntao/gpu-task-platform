package com.jobprep.gputask.ops;

import com.jobprep.gputask.event.ConsumedMapper;
import com.jobprep.gputask.event.Outbox.OutboxMapper;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** 定时记录运行状况，清理过期数据。 */
@Component
public class Housekeeping {

    private final OpsMapper ops;

    private final OutboxMapper outbox;

    private final ConsumedMapper consumed;

    public Housekeeping(OpsMapper ops, OutboxMapper outbox, ConsumedMapper consumed) {
        this.ops = ops;
        this.outbox = outbox;
        this.consumed = consumed;
    }

    @Scheduled(fixedRate = 10_000)
    void sample() {
        ops.saveSample(ops.current());
    }

    /** 去重记录要比消息留得久：消息还可能重发时，记录不能先被删掉。 */
    @Scheduled(cron = "0 30 4 * * *")
    void cleanUp() {
        ops.deleteOldSamples();
        while (outbox.deleteOld() > 0) {
            // 每次最多删 5000 行，避免一条语句锁太久
        }
        while (consumed.deleteOld() > 0) {
            // 同上
        }
    }
}
