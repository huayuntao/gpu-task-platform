package com.jobprep.gputask.common;

import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * 调度参数，对应 application.yml 的 gputask.*。
 *
 * @param leaseSeconds        租约多长；执行机每 5 秒续一次，所以连续失败好几次才会过期
 * @param maxAutoRetries      自动重试最多几次
 * @param reserveAfterSeconds 大任务等了多少秒以后，开始给它攒卡；0 表示不攒。默认不攒：回放真实日志时，攒卡让平均等待变长
 * @param submitPerMinute     每人每分钟最多提交多少次
 * @param scheduler           fair 公平排队 / fifo 先来先服务（只用来对比）
 * @param suggestCommand      自动搜索时，推荐下一组参数的命令
 * @param borrow              超出限额的人能不能借空着的卡（只限能接着训练的脚本）；限额内的人要用时收回
 * @param preemptAfterSeconds 限额内的任务等了多少秒还没有卡，才去收回借出去的卡。马上收回的话，刚借出去就收回，白白丢掉进度
 * @param preemptGraceSeconds 通知收回后，给脚本多少秒存检查点、自己退出；过了还没退出，执行机强制结束
 * @param resumeWaitSeconds   被收回的任务，多少秒内只让原来那台机器领，好从那里的检查点接着训练；过了就谁都能领
 */
@ConfigurationProperties("gputask")
public record TaskSettings(@DefaultValue("30") int leaseSeconds, @DefaultValue("3") int maxAutoRetries,
        @DefaultValue("0") int reserveAfterSeconds, @DefaultValue("30") int submitPerMinute,
        @DefaultValue("fair") String scheduler,
        @DefaultValue({"python3", "search/suggest.py"}) List<String> suggestCommand,
        @DefaultValue("true") boolean borrow, @DefaultValue("60") int preemptAfterSeconds,
        @DefaultValue("60") int preemptGraceSeconds, @DefaultValue("300") int resumeWaitSeconds) {

    public boolean fair() {
        return !scheduler.equals("fifo");
    }
}
