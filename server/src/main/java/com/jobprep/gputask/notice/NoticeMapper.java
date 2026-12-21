package com.jobprep.gputask.notice;

import java.time.LocalDateTime;
import java.util.List;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface NoticeMapper {

    record Notice(Long id, Long taskId, Long batchId, Long runId, String text, LocalDateTime createdAt) {
    }

    @Insert("INSERT INTO notification (user_id, task_id, batch_id, text) VALUES (#{userId}, #{taskId}, #{batchId}, #{text})")
    void insert(@Param("userId") long userId, @Param("taskId") long taskId, @Param("batchId") Long batchId,
            @Param("text") String text);

    @Insert("INSERT INTO notification (user_id, task_id, run_id, text) VALUES (#{userId}, #{taskId}, #{runId}, #{text})")
    void insertForRun(@Param("userId") long userId, @Param("taskId") long taskId, @Param("runId") long runId,
            @Param("text") String text);

    /** 上一条还没读，就不再重复提醒。 */
    @Insert("""
            INSERT INTO notification (user_id, text)
            SELECT u.id, #{text} FROM app_user u
            WHERE u.role = 'ADMIN' AND NOT EXISTS (
                SELECT 1 FROM notification n WHERE n.user_id = u.id AND n.is_read = 0 AND n.text = #{text})
            """)
    void insertForAdmins(String text);

    @Select("""
            SELECT id, task_id, batch_id, run_id, text, created_at FROM notification
            WHERE user_id = #{userId} AND is_read = 0 ORDER BY id DESC LIMIT 20
            """)
    List<Notice> unread(long userId);

    @Update("UPDATE notification SET is_read = 1 WHERE user_id = #{userId} AND is_read = 0 AND id <= #{maxId}")
    void markRead(@Param("userId") long userId, @Param("maxId") long maxId);
}
