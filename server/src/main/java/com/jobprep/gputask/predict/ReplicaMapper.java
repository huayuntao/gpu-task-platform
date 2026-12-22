package com.jobprep.gputask.predict;

import java.util.List;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

@Mapper
public interface ReplicaMapper {

    /**
     * 一个端口最近的一次推理服务任务。
     *
     * @param active 在排队或者在跑，而且没有要求它停
     * @param failed 一分钟内刚失败过
     */
    record Slot(Long taskId, Integer port, String status, Boolean active, Boolean failed) {
    }

    @Select("""
            SELECT t.id, CAST(t.params->>'$.port' AS SIGNED), t.status,
                   t.status IN ('WAITING', 'RUNNING') AND t.cancel_requested = 0,
                   t.status = 'FAILED' AND t.finished_at > NOW(3) - INTERVAL 1 MINUTE
            FROM task t
            WHERE t.id IN (SELECT MAX(id) FROM task WHERE script_id = #{scriptId} GROUP BY params->>'$.port')
            ORDER BY t.id
            """)
    List<Slot> slots(@Param("scriptId") long scriptId);

    /** 有没有人正在标。 */
    @Select("SELECT EXISTS (SELECT 1 FROM label_clip WHERE status = 'LABELING')")
    boolean labeling();

    @Select("SELECT id FROM app_user WHERE name = #{name}")
    Long userId(String name);
}
