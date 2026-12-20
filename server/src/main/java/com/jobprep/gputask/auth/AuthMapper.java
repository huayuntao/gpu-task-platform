package com.jobprep.gputask.auth;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

@Mapper
public interface AuthMapper {

    @Select("SELECT id, name, role = 'ADMIN' AS admin, max_gpu FROM app_user WHERE token_hash = #{hash}")
    Caller findUser(String hash);

    @Select("SELECT id, name, FALSE AS admin, gpu_total AS max_gpu FROM worker WHERE token_hash = #{hash}")
    Caller findWorker(String hash);

    /** 锁住这个用户直到事务结束，同一个人的限额检查就只能一个一个来。 */
    @Select("SELECT max_gpu FROM app_user WHERE id = #{userId} FOR UPDATE")
    int lockMaxGpu(long userId);

    /** 同上，但这个用户正被别的事务锁着时不等待，直接返回 null。 */
    @Select("SELECT max_gpu FROM app_user WHERE id = #{userId} FOR UPDATE SKIP LOCKED")
    Integer tryLockMaxGpu(long userId);

    /** 已存在时只更新令牌：限额可能已经被管理员在页面上改过，重启不能改回去。 */
    @Insert("""
            INSERT INTO app_user (name, role, token_hash, max_gpu) VALUES (#{name}, #{role}, #{hash}, #{maxGpu})
            ON DUPLICATE KEY UPDATE token_hash = VALUES(token_hash)
            """)
    void saveUser(@Param("name") String name, @Param("role") String role, @Param("hash") String hash,
            @Param("maxGpu") int maxGpu);

    @Insert("""
            INSERT INTO worker (name, token_hash, gpu_total) VALUES (#{name}, #{hash}, #{gpuTotal})
            ON DUPLICATE KEY UPDATE token_hash = VALUES(token_hash), gpu_total = VALUES(gpu_total)
            """)
    void saveWorker(@Param("name") String name, @Param("hash") String hash, @Param("gpuTotal") int gpuTotal);
}
