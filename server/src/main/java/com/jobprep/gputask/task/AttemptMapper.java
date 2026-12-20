package com.jobprep.gputask.task;

import java.util.List;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface AttemptMapper {

    String COLUMNS = """
            SELECT a.task_id, a.attempt, a.worker_id, w.name AS worker_name, a.started_at, a.ended_at, a.exit_code,
                   a.log_tail, a.fail_reason, a.advice, a.analyzed_by, a.metrics, a.command, a.code_hash
            FROM task_attempt a JOIN worker w ON w.id = a.worker_id
            """;

    @Insert("""
            INSERT INTO task_attempt (task_id, attempt, worker_id, command) VALUES (#{taskId}, #{attempt}, #{workerId}, #{command})
            """)
    void insert(@Param("taskId") long taskId, @Param("attempt") int attempt, @Param("workerId") long workerId,
            @Param("command") String command);

    @Update("""
            UPDATE task_attempt SET ended_at = NOW(3), exit_code = #{exitCode}, log_tail = #{logTail}, metrics = #{metrics},
                                    report = #{report}, code_hash = #{codeHash}
            WHERE task_id = #{taskId} AND attempt = #{attempt}
            """)
    void finish(@Param("taskId") long taskId, @Param("attempt") int attempt, @Param("exitCode") int exitCode,
            @Param("logTail") String logTail, @Param("metrics") String metrics, @Param("report") String report,
            @Param("codeHash") String codeHash);

    @Update("""
            UPDATE task_attempt SET ended_at = NOW(3), fail_reason = 'WORKER_LOST', analyzed_by = 'SYSTEM',
                                    advice = '执行机失去联系，平台收回了任务'
            WHERE task_id = #{taskId} AND attempt = #{attempt}
            """)
    void lost(@Param("taskId") long taskId, @Param("attempt") int attempt);

    @Update("""
            UPDATE task_attempt SET fail_reason = #{reason}, advice = #{advice}, analyzed_by = #{by}
            WHERE task_id = #{taskId} AND attempt = #{attempt}
            """)
    void saveReason(@Param("taskId") long taskId, @Param("attempt") int attempt, @Param("reason") String reason,
            @Param("advice") String advice, @Param("by") String by);

    @Select(COLUMNS + " WHERE a.task_id = #{taskId} AND a.attempt = #{attempt}")
    Attempt find(@Param("taskId") long taskId, @Param("attempt") int attempt);

    @Select(COLUMNS + " WHERE a.task_id = #{taskId} ORDER BY a.attempt DESC")
    List<Attempt> listByTask(long taskId);
}
