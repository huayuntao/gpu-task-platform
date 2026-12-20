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
 */
@ConfigurationProperties("gputask")
public record TaskSettings(@DefaultValue("30") int leaseSeconds, @DefaultValue("3") int maxAutoRetries,
        @DefaultValue("0") int reserveAfterSeconds, @DefaultValue("30") int submitPerMinute,
        @DefaultValue("fair") String scheduler,
        @DefaultValue({"python3", "search/suggest.py"}) List<String> suggestCommand) {

    public boolean fair() {
        return !scheduler.equals("fifo");
    }
}
