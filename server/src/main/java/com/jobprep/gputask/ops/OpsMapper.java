package com.jobprep.gputask.ops;

import java.time.LocalDateTime;
import java.util.List;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

/** 管理页面和运行状况用到的查询。 */
@Mapper
public interface OpsMapper {

    record UserView(Long id, String name, String role, Integer maxGpu, Integer usedGpu, Integer waiting) {
    }

    record Sample(LocalDateTime at, Integer waiting, Integer running, Integer oldestWaitS, Integer success1m,
            Integer failed1m, Integer workersOnline, Integer outboxPending) {
    }

    record Change(Long id, String actor, String target, String oldValue, String newValue, LocalDateTime createdAt) {
    }

    @Select("""
            SELECT u.id, u.name, u.role, u.max_gpu, COALESCE(SUM(IF(t.status = 'RUNNING', t.gpu_need, 0)), 0) AS used_gpu,
                   COALESCE(SUM(t.status = 'WAITING'), 0) AS waiting
            FROM app_user u LEFT JOIN task t ON t.user_id = u.id AND t.status IN ('RUNNING', 'WAITING')
            GROUP BY u.id ORDER BY u.id
            """)
    List<UserView> users();

    @Update("UPDATE app_user SET max_gpu = #{maxGpu} WHERE id = #{id}")
    void setMaxGpu(@Param("id") long id, @Param("maxGpu") int maxGpu);

    @Update("UPDATE worker SET enabled = #{enabled} WHERE id = #{id}")
    void setWorkerEnabled(@Param("id") long id, @Param("enabled") boolean enabled);

    @Insert("INSERT INTO change_log (actor, target, old_value, new_value) VALUES (#{actor}, #{target}, #{oldValue}, #{newValue})")
    void logChange(@Param("actor") String actor, @Param("target") String target, @Param("oldValue") String oldValue,
            @Param("newValue") String newValue);

    @Select("SELECT id, actor, target, old_value, new_value, created_at FROM change_log ORDER BY id DESC LIMIT #{limit}")
    List<Change> changes(int limit);

    /**
     * 当前状况，时间取整到 10 秒。
     * 不写成 INSERT ... SELECT：那样 MySQL 会给读到的任务行加锁，每次采样都会挡住领取任务。
     */
    @Select("""
            SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP() / 10) * 10) AS at,
                   (SELECT COUNT(*) FROM task WHERE status = 'WAITING') AS waiting,
                   (SELECT COUNT(*) FROM task WHERE status = 'RUNNING') AS running,
                   (SELECT COALESCE(TIMESTAMPDIFF(SECOND, MIN(queued_at), NOW(3)), 0) FROM task WHERE status = 'WAITING') AS oldest_wait_s,
                   (SELECT COUNT(*) FROM task_attempt WHERE ended_at > NOW(3) - INTERVAL 60 SECOND AND exit_code = 0) AS success_1m,
                   (SELECT COUNT(*) FROM task_attempt WHERE ended_at > NOW(3) - INTERVAL 60 SECOND AND (exit_code <> 0 OR exit_code IS NULL)) AS failed_1m,
                   (SELECT COUNT(*) FROM worker WHERE last_seen_at > NOW(3) - INTERVAL 15 SECOND) AS workers_online,
                   (SELECT COUNT(*) FROM outbox WHERE sent_at IS NULL) AS outbox_pending
            """)
    Sample current();

    /** 部署多份平台时，同一时刻只会留下一行。 */
    @Insert("""
            INSERT IGNORE INTO metric_sample (at, waiting, running, oldest_wait_s, success_1m, failed_1m, workers_online, outbox_pending)
            VALUES (#{at}, #{waiting}, #{running}, #{oldestWaitS}, #{success1m}, #{failed1m}, #{workersOnline}, #{outboxPending})
            """)
    void saveSample(Sample s);

    @Select("""
            SELECT at, waiting, running, oldest_wait_s, success_1m, failed_1m, workers_online, outbox_pending
            FROM metric_sample WHERE at > NOW() - INTERVAL #{minutes} MINUTE ORDER BY at
            """)
    List<Sample> samples(int minutes);

    @Update("DELETE FROM metric_sample WHERE at < NOW() - INTERVAL 7 DAY")
    void deleteOldSamples();
}
