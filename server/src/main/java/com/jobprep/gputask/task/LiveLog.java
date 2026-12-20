package com.jobprep.gputask.task;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * 运行中的日志放在 Redis：每 5 秒覆盖一次、跑完就没用了，不值得反复写 MySQL。
 * Redis 出故障时只是看不到实时日志，任务照常执行。
 */
@Component
public class LiveLog {

    private static final Logger log = LoggerFactory.getLogger(LiveLog.class);

    private static final Duration TTL = Duration.ofMinutes(10);

    private final StringRedisTemplate redis;

    public LiveLog(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public void save(long taskId, int attempt, String tail) {
        if (tail == null) {
            return;
        }
        try {
            redis.opsForValue().set(key(taskId, attempt), tail, TTL);
        }
        catch (DataAccessException e) {
            log.warn("实时日志写入 Redis 失败：{}", e.getMessage());
        }
    }

    /** 没有日志返回 null；Redis 不可用时返回说明，不让整个页面报错。 */
    public String read(long taskId, int attempt) {
        try {
            return redis.opsForValue().get(key(taskId, attempt));
        }
        catch (DataAccessException e) {
            return "（实时日志暂时不可用，任务不受影响，跑完后可以看完整的结尾）";
        }
    }

    private static String key(long taskId, int attempt) {
        return "gputask:log:" + taskId + ":" + attempt;
    }
}
