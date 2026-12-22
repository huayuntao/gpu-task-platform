package com.jobprep.gputask.script;

import java.util.List;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface ScriptMapper {

    /** 成员能直接提交的。不用显卡的脚本只在流水线里用，不在这里面。 */
    @Select("SELECT id, name, description, command, params, metrics, estimate, gpu, idle_limit_s, resumable FROM script WHERE enabled = 1 AND gpu = 1 ORDER BY id")
    List<Script> listEnabled();

    /** 流水线的步骤按名字找脚本。 */
    @Select("SELECT id, name, description, command, params, metrics, estimate, gpu, idle_limit_s, resumable FROM script WHERE name = #{name}")
    Script findByName(String name);

    @Select("SELECT id, name, description, command, params, metrics, estimate, gpu, idle_limit_s, resumable FROM script WHERE id = #{id} AND enabled = 1 AND gpu = 1")
    Script findEnabled(long id);

    /** 执行时用：脚本停用后，已经排队的任务仍然能跑完。 */
    @Select("SELECT id, name, description, command, params, metrics, estimate, gpu, idle_limit_s, resumable FROM script WHERE id = #{id}")
    Script findById(long id);

    /** 已经登记过的，命令不覆盖，以页面上改过的为准；其余按文件更新。 */
    @Insert("""
            INSERT INTO script (name, description, command, params, metrics, estimate, gpu, idle_limit_s, resumable)
            VALUES (#{name}, #{description}, #{command}, #{params}, #{metrics}, #{estimate}, #{gpu}, #{idleLimitS}, #{resumable})
            ON DUPLICATE KEY UPDATE description = VALUES(description), params = VALUES(params),
                                    metrics = VALUES(metrics), estimate = VALUES(estimate), gpu = VALUES(gpu),
                                    idle_limit_s = VALUES(idle_limit_s), resumable = VALUES(resumable)
            """)
    void register(@Param("name") String name, @Param("description") String description, @Param("command") String command,
            @Param("params") String params, @Param("metrics") String metrics, @Param("estimate") String estimate,
            @Param("gpu") boolean gpu, @Param("idleLimitS") int idleLimitS, @Param("resumable") boolean resumable);

    /** 不能接着训练的脚本。 */
    default void register(String name, String description, String command, String params, String metrics, String estimate,
            boolean gpu, int idleLimitS) {
        register(name, description, command, params, metrics, estimate, gpu, idleLimitS, false);
    }

    /** 不出现在提交页面上，只由平台自己用。 */
    @Update("UPDATE script SET enabled = 0 WHERE name = #{name}")
    void hide(String name);

    @Update("UPDATE script SET command = #{command} WHERE id = #{id}")
    void updateCommand(@Param("id") long id, @Param("command") String command);
}
