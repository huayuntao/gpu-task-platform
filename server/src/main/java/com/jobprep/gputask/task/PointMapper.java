package com.jobprep.gputask.task;

import java.util.List;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

/** 训练过程中每一轮的指标。 */
@Mapper
public interface PointMapper {

    record Point(Long taskId, Integer step, String metrics) {
    }

    /** 一次续租攒下的点用一条语句写完。重复的轮次直接覆盖，所以重发没有副作用。 */
    @Insert("""
            <script>
            INSERT INTO task_point (task_id, step, metrics) VALUES
            <foreach collection="points" item="p" separator=",">(#{taskId}, #{p.step}, #{p.metrics})</foreach>
            ON DUPLICATE KEY UPDATE metrics = VALUES(metrics)
            </script>
            """)
    void save(@Param("taskId") long taskId, @Param("points") List<Point> points);

    @Select("SELECT task_id, step, metrics FROM task_point WHERE task_id = #{taskId} AND step <= #{step} ORDER BY step")
    List<Point> upTo(@Param("taskId") long taskId, @Param("step") int step);

    /** 同一批里已经跑完的任务，在同一轮的指标。 */
    @Select("""
            SELECT p.task_id, p.step, p.metrics FROM task t JOIN task_point p ON p.task_id = t.id AND p.step = #{step}
            WHERE t.batch_id = #{batchId} AND t.status = 'SUCCESS'
            """)
    List<Point> finishedPeers(@Param("batchId") long batchId, @Param("step") int step);

    @Select("""
            SELECT p.task_id, p.step, p.metrics FROM task t JOIN task_point p ON p.task_id = t.id
            WHERE t.batch_id = #{batchId} ORDER BY p.task_id, p.step
            """)
    List<Point> ofBatch(long batchId);
}
