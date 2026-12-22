package com.jobprep.gputask.worker;

import java.time.Duration;
import java.util.List;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.worker.WorkerMapper.WorkerView;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * 执行机列表。每个打开的页面每 3 秒要一次，所有人看到的一样，要按执行机汇总正在跑的任务；
 * 结果放 Redis 里，几份平台共用，freshMs 毫秒内直接用，页面最多晚这么久看到变化。
 *
 * 过期了不删：只让一个请求去查库，其他请求先用旧的（逻辑过期）。直接删掉的话，过期那一刻所有页面会同时去查库（击穿）。
 * 只有这一个键，不存在大量键同时过期（雪崩）；也没有按编号查、查不到的情况（穿透）。Redis 连不上就直接查库。
 */
@Component
public class WorkerBoard {

    private static final Logger log = LoggerFactory.getLogger(WorkerBoard.class);

    private static final String KEY = "gputask:cache:workers";

    private static final TypeReference<Cached> TYPE = new TypeReference<>() {
    };

    /** at：什么时候查的库。 */
    record Cached(long at, List<WorkerView> data) {
    }

    private final WorkerMapper workers;

    private final StringRedisTemplate redis;

    private final ObjectMapper om;

    private final long freshMs;

    public WorkerBoard(WorkerMapper workers, StringRedisTemplate redis, ObjectMapper om,
            @Value("${gputask.worker-cache-ms:2000}") long freshMs) {
        this.workers = workers;
        this.redis = redis;
        this.om = om;
        this.freshMs = freshMs;
    }

    public List<WorkerView> list() {
        if (freshMs == 0) {
            return workers.list();
        }
        try {
            Cached c = read();
            long now = System.currentTimeMillis();
            if (c != null && now - c.at() < freshMs) {
                return c.data();
            }
            // 锁的时间就是一次查询最多该用多久；查库那个请求卡住了，过期后换别人查
            boolean mine = Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(KEY + ":lock", "1", Duration.ofMillis(freshMs)));
            if (c != null && !mine) {
                return c.data();
            }
            List<WorkerView> fresh = workers.list();
            redis.opsForValue().set(KEY, om.writeValueAsString(new Cached(now, fresh)), Duration.ofMinutes(1));
            return fresh;
        }
        catch (DataAccessException | JsonProcessingException e) {
            log.warn("执行机列表的缓存不可用，直接查库：{}", e.getMessage());
            return workers.list();
        }
    }

    /**
     * 管理员改了执行机：事务提交以后再删缓存。提交前删的话，别的请求可能马上又把改之前的数据放回去。
     * 提交后删也有很小的可能放回旧数据（读库在提交前、写缓存在删除后），最多旧 freshMs 毫秒，这里能接受。
     */
    public void changed() {
        Runnable evict = () -> {
            try {
                redis.delete(KEY);
            }
            catch (DataAccessException e) {
                log.warn("删除执行机列表的缓存失败，最多 {} 毫秒后自己更新：{}", freshMs, e.getMessage());
            }
        };
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    evict.run();
                }
            });
        }
        else {
            evict.run();
        }
    }

    private Cached read() throws JsonProcessingException {
        String text = redis.opsForValue().get(KEY);
        return text == null ? null : om.readValue(text, TYPE);
    }
}
