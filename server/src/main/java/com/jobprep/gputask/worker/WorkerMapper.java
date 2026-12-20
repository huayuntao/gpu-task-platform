package com.jobprep.gputask.worker;

import java.util.List;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface WorkerMapper {

    /** 在线与否由数据库算，避免两台机器的时钟不一致。running 是正在用卡的人，大家都能看到。 */
    record WorkerView(Long id, String name, Integer gpuTotal, Integer gpuUsed, Boolean enabled, Boolean online,
            String running) {
    }

    @Select("""
            SELECT w.id, w.name, w.gpu_total, COALESCE(SUM(t.gpu_need), 0) AS gpu_used, w.enabled,
                   COALESCE(w.last_seen_at > NOW(3) - INTERVAL 15 SECOND, FALSE) AS online,
                   GROUP_CONCAT(u.name, ' 用 ', t.gpu_need, ' 张' ORDER BY t.id SEPARATOR '，') AS running
            FROM worker w
            LEFT JOIN task t ON t.worker_id = w.id AND t.status = 'RUNNING'
            LEFT JOIN app_user u ON u.id = t.user_id
            GROUP BY w.id ORDER BY w.id
            """)
    List<WorkerView> list();

    @Update("UPDATE worker SET last_seen_at = NOW(3) WHERE id = #{id}")
    void touch(long id);

    @Select("SELECT enabled FROM worker WHERE id = #{id}")
    boolean enabled(long id);
}
