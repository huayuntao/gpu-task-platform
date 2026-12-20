package com.jobprep.gputask.pipeline;

import java.time.LocalDateTime;
import java.util.List;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

/** 改状态的语句都带着“现在必须是第几步、什么状态”，影响 0 行说明已经被别人改过，或者消息重复了。 */
@Mapper
public interface PipelineMapper {

    record Pipeline(Long id, String name, String steps) {
    }

    record Run(Long id, Long userId, String name, String source, String steps, Integer step, String status,
            String decisions, LocalDateTime createdAt, String userName) {
    }

    /** 某一步的任务，和它最近一次执行的结果。 */
    record StepTask(Integer step, Long taskId, String status, Integer attempt, String metrics, String advice, String codeHash) {
    }

    String RUN = """
            SELECT r.id, r.user_id, r.name, r.source, r.steps, r.step, r.status, r.decisions, r.created_at, u.name AS user_name
            FROM pipeline_run r JOIN app_user u ON u.id = r.user_id
            """;

    // ---------- 登记的流水线 ----------

    @Insert("INSERT INTO pipeline (name, steps) VALUES (#{name}, #{steps}) ON DUPLICATE KEY UPDATE steps = VALUES(steps)")
    void register(@Param("name") String name, @Param("steps") String steps);

    @Select("SELECT id, name, steps FROM pipeline ORDER BY id")
    List<Pipeline> pipelines();

    @Select("SELECT id, name, steps FROM pipeline WHERE id = #{id}")
    Pipeline pipeline(long id);

    // ---------- 一次处理 ----------

    @Insert("""
            INSERT INTO pipeline_run (user_id, submit_no, name, source, steps, decisions)
            VALUES (#{userId}, #{submitNo}, #{name}, #{source}, #{steps}, '{}')
            """)
    void insert(@Param("userId") long userId, @Param("submitNo") String submitNo, @Param("name") String name,
            @Param("source") String source, @Param("steps") String steps);

    @Select(RUN + " WHERE r.id = #{id}")
    Run find(long id);

    @Select(RUN + " WHERE r.user_id = #{userId} AND r.submit_no = #{submitNo}")
    Run findBySubmitNo(@Param("userId") long userId, @Param("submitNo") String submitNo);

    @Select("<script>" + RUN + """
            <if test="userId != null">WHERE r.user_id = #{userId}</if> ORDER BY r.id DESC LIMIT 20
            </script>""")
    List<Run> list(@Param("userId") Long userId);

    @Select("""
            SELECT t.run_step AS step, t.id AS task_id, t.status, t.attempt, a.metrics, a.advice, a.code_hash
            FROM task t LEFT JOIN task_attempt a ON a.task_id = t.id AND a.attempt = t.attempt
            WHERE t.run_id = #{id} ORDER BY t.run_step
            """)
    List<StepTask> stepTasks(long id);

    /** 可能有几百 KB，只在要看的时候取。 */
    @Select("""
            SELECT a.report FROM task t JOIN task_attempt a ON a.task_id = t.id AND a.attempt = t.attempt
            WHERE t.run_id = #{id} AND t.run_step = #{step} AND t.status = 'SUCCESS'
            """)
    String report(@Param("id") long id, @Param("step") int step);

    // ---------- 往前走 ----------

    /** 做完一步，从 from 变成 to；往下走一步时 step 加 1。 */
    @Update("""
            UPDATE pipeline_run SET step = step + #{forward}, status = #{to}
            WHERE id = #{id} AND step = #{step} AND status = #{from}
            """)
    int move(@Param("id") long id, @Param("step") int step, @Param("from") String from, @Param("to") String to,
            @Param("forward") int forward);

    @Update("UPDATE pipeline_run SET decisions = JSON_MERGE_PATCH(decisions, #{decision}) WHERE id = #{id}")
    void decide(@Param("id") long id, @Param("decision") String decision);

    /** 处理数据不用显卡，gpu_need 是 0。 */
    @Insert("""
            INSERT INTO task (user_id, submit_no, script_id, params, gpu_need, status, run_id, run_step, input)
            VALUES (#{run.userId}, CONCAT('run-', #{run.id}, '-', #{step}), #{scriptId}, #{params}, 0, 'WAITING', #{run.id},
                    #{step}, #{input})
            """)
    void addTask(@Param("run") Run run, @Param("step") int step, @Param("scriptId") long scriptId,
            @Param("params") String params, @Param("input") String input);

    @Update("UPDATE pipeline_run SET status = 'CANCELLED' WHERE id = #{id} AND status IN ('RUNNING', 'CONFIRMING')")
    int cancel(long id);

    /** 和取消整批一样，用一条语句改完。 */
    @Update("""
            UPDATE task SET cancel_requested = IF(status = 'RUNNING', 1, cancel_requested),
                            finished_at = IF(status = 'WAITING', NOW(3), finished_at),
                            status = IF(status = 'WAITING', 'CANCELLED', status)
            WHERE run_id = #{id} AND status IN ('WAITING', 'RUNNING')
            """)
    void cancelTasks(long id);
}
