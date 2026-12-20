package com.jobprep.gputask.task;

import java.util.List;

import com.jobprep.gputask.common.TaskSettings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

/**
 * 限制每人每分钟的提交次数，防止脚本写错后把队列灌满。
 * 计数放 Redis：部署多份平台时，大家数的是同一个数。
 */
@Component
public class SubmitLimiter {

    private static final Logger log = LoggerFactory.getLogger(SubmitLimiter.class);

    /** 加 1 和设置过期时间必须一起完成；分两步做，中间崩溃的话，这个计数就永远不会清零。 */
    private static final DefaultRedisScript<Long> COUNT = new DefaultRedisScript<>("""
            local n = redis.call('INCR', KEYS[1])
            if n == 1 then redis.call('EXPIRE', KEYS[1], 60) end
            return n
            """, Long.class);

    private final StringRedisTemplate redis;

    private final int limit;

    public SubmitLimiter(StringRedisTemplate redis, TaskSettings settings) {
        this.redis = redis;
        this.limit = settings.submitPerMinute();
    }

    /** Redis 不可用时放行：限流是保护手段，不能因为它坏了就谁都不能提交。 */
    public boolean allow(long userId) {
        try {
            return redis.execute(COUNT, List.of("gputask:submit:" + userId)) <= limit;
        }
        catch (DataAccessException e) {
            log.warn("限流计数失败，先放行：{}", e.getMessage());
            return true;
        }
    }
}
