package com.jobprep.gputask.common;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

/**
 * 部署多份平台时，让定时任务只在一份上做。用 Redis 的 SET key 令牌 NX PX：没有这个键才设置成功，到时间自动删掉。
 *
 * 只用来减少重复劳动，不用来保证正确：锁会过期，拿着锁的那份可能卡住（比如长时间 GC），过期后另一份也会做。
 * 所以交给它的任务本身要能重复做——采样多一行、清理多删一遍都没关系。要保证正确的地方（领任务、收回租约、收卡）
 * 靠的是数据库的条件更新和行锁，不靠这把锁。
 */
@Component
public class JobLock {

    private static final Logger log = LoggerFactory.getLogger(JobLock.class);

    /** 只删自己的锁：锁可能已经过期、被别人拿走了，直接 DEL 会把别人的锁删掉。判断和删除要在一个脚本里，中间不能插进别的命令。 */
    private static final DefaultRedisScript<Long> RELEASE = new DefaultRedisScript<>("""
            if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
            return 0
            """, Long.class);

    private final StringRedisTemplate redis;

    public JobLock(StringRedisTemplate redis) {
        this.redis = redis;
    }

    /** 拿到锁返回令牌，拿不到返回 null；Redis 连不上时返回 ifRedisDown。 */
    public String tryLock(String name, Duration ttl, String ifRedisDown) {
        String token = UUID.randomUUID().toString();
        try {
            return Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(key(name), token, ttl)) ? token : null;
        }
        catch (DataAccessException e) {
            log.warn("Redis 连不上，定时任务 {} {}：{}", name, ifRedisDown == null ? "这次跳过" : "照常做", e.getMessage());
            return ifRedisDown;
        }
    }

    public void unlock(String name, String token) {
        try {
            redis.execute(RELEASE, List.of(key(name)), token);
        }
        catch (DataAccessException e) {
            log.warn("释放锁 {} 失败，等它自己过期：{}", name, e.getMessage());
        }
    }

    private static String key(String name) {
        return "gputask:lock:" + name;
    }
}
