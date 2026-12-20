package com.jobprep.gputask.batch;

import java.util.List;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface BatchMapper {

    String COUNTS = """
            SELECT b.id, b.user_id, b.script_id, b.params, b.gpu_need, b.created_at, u.name AS user_name,
                   s.name AS script_name, s.metrics AS script_metrics, COUNT(*) AS total,
                   SUM(t.status = 'WAITING') AS waiting, SUM(t.status = 'RUNNING') AS running,
                   SUM(t.status = 'SUCCESS') AS success, SUM(t.status = 'FAILED') AS failed,
                   SUM(t.status = 'CANCELLED') AS cancelled, SUM(t.status = 'SKIPPED') AS skipped,
                   SUM(t.status = 'PRUNED') AS pruned, MAX(h.status) AS search_status
            """;

    /** 这一批里的一个任务。metrics 是最近一次执行的结果。 */
    record Row(Long taskId, String params, String status, Integer attempt, String failReason, String metrics, String note) {
    }

    /** 还有几个没结束，现在是第几轮。 */
    record Progress(Integer round, Integer unfinished, Integer success, Integer failed, Integer total) {
    }

    @Insert("""
            INSERT INTO task_batch (user_id, submit_no, script_id, params, gpu_need)
            VALUES (#{userId}, #{submitNo}, #{scriptId}, #{params}, #{gpuNeed})
            """)
    void insert(@Param("userId") long userId, @Param("submitNo") String submitNo, @Param("scriptId") long scriptId,
            @Param("params") String params, @Param("gpuNeed") int gpuNeed);

    @Select("SELECT id FROM task_batch WHERE user_id = #{userId} AND submit_no = #{submitNo}")
    Long findId(@Param("userId") long userId, @Param("submitNo") String submitNo);

    /** 一条语句插入整批任务。 */
    @Insert("""
            <script>
            INSERT INTO task (user_id, submit_no, script_id, params, gpu_need, priority, status, batch_id) VALUES
            <foreach collection="params" item="p" index="i" separator=",">
                (#{userId}, CONCAT('batch-', #{batchId}, '-', #{i}), #{scriptId}, #{p}, #{gpuNeed}, 0, 'WAITING', #{batchId})
            </foreach>
            </script>
            """)
    void insertTasks(@Param("batchId") long batchId, @Param("userId") long userId, @Param("scriptId") long scriptId,
            @Param("params") List<String> params, @Param("gpuNeed") int gpuNeed);

    @Select(COUNTS + """
            FROM task_batch b JOIN app_user u ON u.id = b.user_id JOIN script s ON s.id = b.script_id
            JOIN task t ON t.batch_id = b.id LEFT JOIN search h ON h.batch_id = b.id
            WHERE b.id = #{id} GROUP BY b.id
            """)
    Batch find(long id);

    /** 先取出最近几批，再去数任务，否则要把所有历史批次都数一遍。 */
    @Select("<script>" + COUNTS + """
            FROM (SELECT * FROM task_batch <if test="userId != null">WHERE user_id = #{userId}</if>
                  ORDER BY id DESC LIMIT #{limit}) b
            JOIN app_user u ON u.id = b.user_id JOIN script s ON s.id = b.script_id
            JOIN task t ON t.batch_id = b.id LEFT JOIN search h ON h.batch_id = b.id
            GROUP BY b.id ORDER BY b.id DESC
            </script>""")
    List<Batch> list(@Param("userId") Long userId, @Param("limit") int limit);

    @Select("""
            SELECT t.id AS task_id, t.params, t.status, t.attempt, a.fail_reason, a.metrics, t.note
            FROM task t LEFT JOIN task_attempt a ON a.task_id = t.id AND a.attempt = t.attempt
            WHERE t.batch_id = #{id} ORDER BY t.id
            """)
    List<Row> rows(long id);

    /**
     * 等待中的直接取消，运行中的记下申请。用一条语句改完：分成两条的话，两条之间有任务换了状态就会漏掉。
     * MySQL 从左到右执行赋值，所以 status 放在最后改。
     */
    @Update("""
            UPDATE task SET cancel_requested = IF(status = 'RUNNING', 1, cancel_requested),
                            finished_at = IF(status = 'WAITING', NOW(3), finished_at),
                            status = IF(status = 'WAITING', 'CANCELLED', status)
            WHERE batch_id = #{id} AND status IN ('WAITING', 'RUNNING')
            """)
    int cancel(long id);

    @Update("""
            UPDATE task SET status = 'WAITING', worker_id = NULL, started_at = NULL, finished_at = NULL, queued_at = NOW(3),
                            auto_retries = 0
            WHERE batch_id = #{id} AND status = 'FAILED'
            """)
    int retryFailed(long id);

    /** 有任务重跑，就算新的一轮，结束后会再通知一次。 */
    @Update("UPDATE task_batch SET round = round + 1 WHERE id = #{id}")
    void nextRound(long id);

    /** 刚失败、还没判断出原因的也算没结束，因为它可能会自动重试；搜索还在进行也算，因为还会加新任务。 */
    @Select("""
            SELECT b.round,
                   SUM(t.status IN ('WAITING', 'RUNNING') OR (t.status = 'FAILED' AND a.fail_reason IS NULL))
                       + COALESCE(MAX(h.status = 'RUNNING'), 0) AS unfinished,
                   SUM(t.status = 'SUCCESS') AS success, SUM(t.status = 'FAILED') AS failed, COUNT(*) AS total
            FROM task_batch b JOIN task t ON t.batch_id = b.id LEFT JOIN search h ON h.batch_id = b.id
            LEFT JOIN task_attempt a ON a.task_id = t.id AND a.attempt = t.attempt
            WHERE b.id = #{id} GROUP BY b.id
            """)
    Progress progress(long id);

    /** 几个任务同时结束时，每个都会发现“全部结束了”。每一轮只有一个能改成功，由它来发通知。 */
    @Update("UPDATE task_batch SET notified_round = #{round} WHERE id = #{id} AND notified_round < #{round}")
    int markNotified(@Param("id") long id, @Param("round") int round);
}
