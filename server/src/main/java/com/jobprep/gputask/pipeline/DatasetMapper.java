package com.jobprep.gputask.pipeline;

import java.time.LocalDateTime;
import java.util.List;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

/** 数据版本，由数据处理发布，或者在另一个版本上标注得到。没有修改和删除的方法：发布以后不能再变。 */
@Mapper
public interface DatasetMapper {

    record Dataset(Long id, String name, Integer version, Long runId, String path, String counts, String digest,
            LocalDateTime createdAt, String userName, Long parentId, Long labelJobId) {
    }

    String COLUMNS = """
            SELECT d.id, d.name, d.version, d.run_id, d.path, d.counts, d.digest, d.created_at, u.name AS user_name,
                   d.parent_id, d.label_job_id
            FROM dataset_version d LEFT JOIN pipeline_run r ON r.id = d.run_id LEFT JOIN label_job j ON j.id = d.label_job_id
            JOIN app_user u ON u.id = COALESCE(r.user_id, j.user_id)
            """;

    /**
     * 版本号是同名数据里最大的加 1。两份同名数据同时发布时，可能算出同一个号，唯一索引会挡住后一个，
     * 抛出的异常让消息稍后重新处理，那时就能算出下一个号。
     */
    @Insert("""
            INSERT INTO dataset_version (name, version, run_id, path, counts, digest)
            SELECT #{name}, COALESCE(MAX(version), 0) + 1, #{runId}, #{path}, #{counts}, #{digest}
            FROM dataset_version WHERE name = #{name}
            """)
    void publish(@Param("name") String name, @Param("runId") long runId, @Param("path") String path,
            @Param("counts") String counts, @Param("digest") String digest);

    /** 标注得到的版本，parentId 是在哪个版本上标的。 */
    @Insert("""
            INSERT INTO dataset_version (name, version, label_job_id, parent_id, path, counts, digest)
            SELECT #{name}, COALESCE(MAX(version), 0) + 1, #{jobId}, #{parentId}, #{path}, #{counts}, #{digest}
            FROM dataset_version WHERE name = #{name}
            """)
    void publishLabels(@Param("name") String name, @Param("jobId") long jobId, @Param("parentId") long parentId,
            @Param("path") String path, @Param("counts") String counts, @Param("digest") String digest);

    @Select(COLUMNS + " WHERE d.id = #{id}")
    Dataset find(long id);

    /** 用“夜间道路 v1”这样的写法找。名字里不能有空格，所以不会有歧义。 */
    @Select(COLUMNS + """
             WHERE d.name = SUBSTRING_INDEX(#{label}, ' v', 1) AND CONCAT(d.name, ' v', d.version) = #{label}
            """)
    Dataset findByLabel(String label);

    @Select(COLUMNS + " WHERE d.name = #{name} AND d.version = #{version}")
    Dataset findVersion(@Param("name") String name, @Param("version") int version);

    @Select(COLUMNS + " WHERE d.run_id = #{runId}")
    Dataset findByRun(long runId);

    @Select(COLUMNS + " ORDER BY d.id DESC LIMIT 50")
    List<Dataset> list();
}
