package com.jobprep.gputask.search;

import java.util.List;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface SearchMapper {

    record Search(Long batchId, String config, Integer trials, String status, String note) {
    }

    /** 这次搜索现在的情况。active：排队、运行，或刚失败、还可能自动重试的；used：占了名额的，跳过的不算；total：全部。 */
    record Counts(Integer active, Integer used, Integer success, Integer failed, Integer total) {
    }

    /** 已有的一组参数和结果。step 和 stepMetrics 是它最后上报的一轮。 */
    record Trial(String params, String status, String metrics, Integer step, String stepMetrics) {
    }

    String COLUMNS = """
            SELECT s.batch_id, b.params AS config, s.trials, s.status, s.note
            FROM search s JOIN task_batch b ON b.id = s.batch_id
            """;

    @Insert("INSERT INTO search (batch_id, trials) VALUES (#{batchId}, #{trials})")
    void insert(@Param("batchId") long batchId, @Param("trials") int trials);

    /** 普通的批次返回 null。 */
    @Select(COLUMNS + " WHERE s.batch_id = #{id}")
    Search find(long id);

    /** 任务属于正在进行的搜索时，返回这次搜索。 */
    @Select(COLUMNS + " JOIN task t ON t.batch_id = s.batch_id WHERE t.id = #{taskId} AND s.status = 'RUNNING'")
    Search runningByTask(long taskId);

    // ---------- 加新任务 ----------

    @Select("SELECT batch_id FROM search WHERE status = 'RUNNING' AND busy_until <= NOW(3) ORDER BY busy_until LIMIT 50")
    List<Long> due();

    /** 占住这次搜索一段时间：部署多份平台时，不用两边都去算下一组。占住的一方崩溃了，到时间别人自动接手。 */
    @Update("""
            UPDATE search SET busy_until = NOW(3) + INTERVAL #{seconds} SECOND
            WHERE batch_id = #{id} AND status = 'RUNNING' AND busy_until <= NOW(3)
            """)
    int occupy(@Param("id") long id, @Param("seconds") int seconds);

    @Update("UPDATE search SET busy_until = NOW(3) + INTERVAL #{waitSeconds} SECOND WHERE batch_id = #{id}")
    void release(@Param("id") long id, @Param("waitSeconds") int waitSeconds);

    @Update("UPDATE search SET note = #{note} WHERE batch_id = #{id}")
    void note(@Param("id") long id, @Param("note") String note);

    /** 加任务、取消、结束都先锁这一行，三件事不会同时发生。 */
    @Select(COLUMNS + " WHERE s.batch_id = #{id} FOR UPDATE OF s")
    Search lock(long id);

    @Select("""
            SELECT COALESCE(SUM(t.status IN ('WAITING', 'RUNNING') OR (t.status = 'FAILED' AND a.fail_reason IS NULL)), 0) AS active,
                   COALESCE(SUM(t.status <> 'SKIPPED'), 0) AS used, COALESCE(SUM(t.status = 'SUCCESS'), 0) AS success,
                   COALESCE(SUM(t.status = 'FAILED'), 0) AS failed, COUNT(*) AS total
            FROM task t LEFT JOIN task_attempt a ON a.task_id = t.id AND a.attempt = t.attempt
            WHERE t.batch_id = #{id}
            """)
    Counts counts(long id);

    @Select("""
            SELECT t.params, t.status, a.metrics, p.step, p.metrics AS step_metrics
            FROM task t
            LEFT JOIN task_attempt a ON a.task_id = t.id AND a.attempt = t.attempt
            LEFT JOIN task_point p ON p.task_id = t.id AND p.step = (SELECT MAX(step) FROM task_point WHERE task_id = t.id)
            WHERE t.batch_id = #{id} ORDER BY t.id
            """)
    List<Trial> trials(long id);

    /** 加一组。note 不为空表示资源超出范围：只留记录，不排队。 */
    @Insert("""
            INSERT INTO task (user_id, submit_no, script_id, params, gpu_need, status, batch_id, note, finished_at)
            SELECT user_id, CONCAT('batch-', id, '-', #{number}), script_id, #{params}, gpu_need,
                   IF(#{note} IS NULL, 'WAITING', 'SKIPPED'), id, #{note}, IF(#{note} IS NULL, NULL, NOW(3))
            FROM task_batch WHERE id = #{id}
            """)
    void addTrial(@Param("id") long id, @Param("number") int number, @Param("params") String params,
            @Param("note") String note);

    // ---------- 结束 ----------

    /** 提前结束：不再加新的，等正在跑的结束。 */
    @Update("UPDATE search SET trials = #{trials}, note = #{note} WHERE batch_id = #{id}")
    void stopAt(@Param("id") long id, @Param("trials") int trials, @Param("note") String note);

    @Update("UPDATE search SET status = #{status} WHERE batch_id = #{id} AND status = 'RUNNING'")
    int end(@Param("id") long id, @Param("status") String status);
}
