package com.jobprep.gputask.label;

import java.time.LocalDateTime;
import java.util.List;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

/** 改状态的语句都带着“现在必须是什么状态、在谁手里、第几个版本”，影响 0 行就是已经被别人改过了。 */
@Mapper
public interface LabelMapper {

    record Job(Long id, Long userId, String name, Long datasetId, Integer images, Integer clipSize, Integer total,
            Integer accepted, String status, Integer width, Integer height, String model) {
    }

    /** 列表里的一行。taskId 是最近一个预标注或导出任务，失败了可以去重跑它。 */
    record JobView(Long id, String name, String dataset, Integer images, Integer clipSize, Integer total, Integer accepted,
            String status, String userName, Long taskId, Integer waiting, Integer labeling, Integer submitted,
            Integer reviewing, LocalDateTime createdAt) {
    }

    /** 第 fromNo 到 toNo 张图，不含 toNo。 */
    record Clip(Long id, Long jobId, Integer seq, Integer fromNo, Integer toNo, String status, Long holderId,
            LocalDateTime holdUntil, Integer version, Integer round, Long labelerId, Long reviewerId, String note) {
    }

    record ModelResult(long clipId, String boxes) {
    }

    record TaskRef(Long jobId, Integer step) {
    }

    String JOB = "SELECT id, user_id, name, dataset_id, images, clip_size, total, accepted, status, width, height, model FROM label_job ";

    String CLIP = """
            SELECT id, job_id, seq, from_no, to_no, status, holder_id, hold_until, version, round, labeler_id, reviewer_id, note
            FROM label_clip
            """;

    // ---------- 一次标注 ----------

    @Insert("""
            INSERT INTO label_job (user_id, submit_no, name, dataset_id, images, clip_size, total)
            VALUES (#{userId}, #{submitNo}, #{name}, #{datasetId}, #{images}, #{clipSize}, #{total})
            """)
    void insertJob(@Param("userId") long userId, @Param("submitNo") String submitNo, @Param("name") String name,
            @Param("datasetId") long datasetId, @Param("images") int images, @Param("clipSize") int clipSize, @Param("total") int total);

    @Insert("""
            <script>
            INSERT INTO label_clip (job_id, seq, from_no, to_no) VALUES
            <foreach collection="starts" item="s" index="i" separator=",">
                (#{jobId}, #{i} + 1, #{s}, LEAST(#{s} + #{clipSize}, #{images}))
            </foreach>
            </script>
            """)
    void insertClips(@Param("jobId") long jobId, @Param("starts") List<Integer> starts, @Param("clipSize") int clipSize,
            @Param("images") int images);

    @Select(JOB + "WHERE id = #{id}")
    Job job(long id);

    @Select(JOB + "WHERE user_id = #{userId} AND submit_no = #{submitNo}")
    Job findBySubmitNo(@Param("userId") long userId, @Param("submitNo") String submitNo);

    @Select("""
            SELECT j.id, j.name, CONCAT(d.name, ' v', d.version) AS dataset, j.images, j.clip_size, j.total, j.accepted, j.status,
                   u.name AS user_name, (SELECT MAX(t.id) FROM task t WHERE t.label_job_id = j.id) AS task_id,
                   SUM(c.status = 'WAITING') AS waiting, SUM(c.status = 'LABELING') AS labeling,
                   SUM(c.status = 'SUBMITTED') AS submitted, SUM(c.status = 'REVIEWING') AS reviewing, j.created_at
            FROM (SELECT * FROM label_job ORDER BY id DESC LIMIT 20) j
            JOIN app_user u ON u.id = j.user_id JOIN dataset_version d ON d.id = j.dataset_id
            JOIN label_clip c ON c.job_id = j.id
            GROUP BY j.id ORDER BY j.id DESC
            """)
    List<JobView> jobs();

    /** 预标注做完，可以开始标了。消息重复时第二次影响 0 行。 */
    @Update("""
            UPDATE label_job SET status = 'LABELING', width = #{width}, height = #{height}, model = #{model}
            WHERE id = #{id} AND status = 'PREPARING'
            """)
    int ready(@Param("id") long id, @Param("width") int width, @Param("height") int height, @Param("model") String model);

    /**
     * 又通过了一段。两个人同时通过最后两段时，如果各自去数“还剩几段”，都看不到对方还没提交的修改，谁都不会去发布；
     * 改同一行要排队，后一个一定能看到前一个加过的数。
     */
    @Update("UPDATE label_job SET accepted = accepted + 1 WHERE id = #{id}")
    void countAccepted(long id);

    /** 全部通过了就开始发布，只有一个能改成功。 */
    @Update("UPDATE label_job SET status = 'PUBLISHING' WHERE id = #{id} AND status = 'LABELING' AND accepted = total")
    int publishing(long id);

    @Update("UPDATE label_job SET status = 'DONE' WHERE id = #{id} AND status = 'PUBLISHING'")
    int done(long id);

    @Update("UPDATE label_job SET status = 'CANCELLED' WHERE id = #{id} AND status IN ('PREPARING', 'LABELING')")
    int cancelJob(long id);

    @Update("""
            UPDATE label_clip SET status = 'CANCELLED', holder_id = NULL, hold_until = NULL, version = version + 1
            WHERE job_id = #{jobId} AND status <> 'ACCEPTED'
            """)
    void cancelClips(long jobId);

    // ---------- 领取 ----------

    @Select(CLIP + "WHERE holder_id = #{userId}")
    Clip heldBy(long userId);

    @Select(CLIP + "WHERE id = #{id}")
    Clip clip(long id);

    /** 退回给我改的，先领这些。 */
    @Select("SELECT id FROM label_clip WHERE labeler_id = #{userId} AND status = 'WAITING' AND job_id = #{jobId} ORDER BY id LIMIT 1")
    Long returnedTo(@Param("jobId") long jobId, @Param("userId") long userId);

    String FIRST = """
            SELECT id FROM label_clip
            WHERE job_id = #{jobId} AND status = #{status} AND (prefer_until IS NULL OR prefer_until < NOW(3))
              AND (#{status} = 'WAITING' OR labeler_id <> #{userId})
            ORDER BY id LIMIT 1
            """;

    /**
     * 排最前的一段，锁住它；已经被别人锁住的直接跳过。所有人都来抢同一个队头，不跳过的话，大家选中的是同一段，只有一个能成功。
     * 审核时跳过自己标的。要在“读已提交”下用：默认的隔离级别会把看过但不符合条件的也锁住，别人就以为没有可领的了。
     */
    @Select(FIRST + "FOR UPDATE SKIP LOCKED")
    Long lockFirst(@Param("jobId") long jobId, @Param("status") String status, @Param("userId") long userId);

    /** 不加锁的写法，选中同一段的人里只有一个能领到，其他人重来。只用来对比。 */
    @Select(FIRST)
    Long first(@Param("jobId") long jobId, @Param("status") String status, @Param("userId") long userId);

    /** 一个人已经拿着别的一段时，唯一索引会报 DuplicateKeyException。 */
    @Update("""
            UPDATE label_clip SET status = #{to}, holder_id = #{userId}, hold_until = NOW(3) + INTERVAL #{minutes} MINUTE, version = version + 1
            WHERE id = #{id} AND status = #{from}
            """)
    int hold(@Param("id") long id, @Param("from") String from, @Param("to") String to, @Param("userId") long userId,
            @Param("minutes") int minutes);

    // ---------- 标注和审核 ----------

    /** 保存草稿，顺便续时间。 */
    @Update("""
            UPDATE label_clip SET version = version + 1, hold_until = NOW(3) + INTERVAL #{minutes} MINUTE
            WHERE id = #{id} AND holder_id = #{userId} AND status = 'LABELING' AND version = #{version}
            """)
    int save(@Param("id") long id, @Param("userId") long userId, @Param("version") int version, @Param("minutes") int minutes);

    @Update("""
            UPDATE label_clip SET version = version + 1, status = 'SUBMITTED', labeler_id = holder_id, holder_id = NULL, hold_until = NULL,
                                  prefer_until = NULL
            WHERE id = #{id} AND holder_id = #{userId} AND status = 'LABELING' AND version = #{version}
            """)
    int submit(@Param("id") long id, @Param("userId") long userId, @Param("version") int version);

    @Update("""
            UPDATE label_clip SET version = version + 1, status = 'ACCEPTED', reviewer_id = holder_id, holder_id = NULL, hold_until = NULL,
                                  note = NULL
            WHERE id = #{id} AND holder_id = #{userId} AND status = 'REVIEWING' AND version = #{version}
            """)
    int accept(@Param("id") long id, @Param("userId") long userId, @Param("version") int version);

    @Update("""
            UPDATE label_clip SET version = version + 1, status = 'WAITING', round = round + 1, holder_id = NULL, hold_until = NULL,
                                  note = #{note}, prefer_until = NOW(3) + INTERVAL #{hours} HOUR
            WHERE id = #{id} AND holder_id = #{userId} AND status = 'REVIEWING' AND version = #{version}
            """)
    int reject(@Param("id") long id, @Param("userId") long userId, @Param("version") int version, @Param("note") String note,
            @Param("hours") int hours);

    @Select("SELECT id FROM label_clip WHERE hold_until < NOW(3) ORDER BY hold_until LIMIT 100")
    List<Long> expired();

    /** 再检查一次时间：查出来以后，他可能刚好保存过。草稿留着，下一个人接着改。 */
    @Update("""
            UPDATE label_clip SET status = IF(status = 'LABELING', 'WAITING', 'SUBMITTED'), holder_id = NULL, hold_until = NULL, version = version + 1
            WHERE id = #{id} AND status IN ('LABELING', 'REVIEWING') AND hold_until < NOW(3)
            """)
    int release(long id);

    // ---------- 框 ----------

    @Insert("""
            INSERT INTO label_result (clip_id, round, source, user_id, boxes)
            SELECT c.id, c.round, 'HUMAN', #{userId}, #{boxes} FROM label_clip c WHERE c.id = #{clipId}
            ON DUPLICATE KEY UPDATE user_id = VALUES(user_id), boxes = VALUES(boxes)
            """)
    void saveBoxes(@Param("clipId") long clipId, @Param("userId") long userId, @Param("boxes") String boxes);

    @Insert("""
            <script>
            INSERT INTO label_result (clip_id, round, source, boxes) VALUES
            <foreach collection="results" item="r" separator=",">(#{r.clipId}, 1, 'MODEL', #{r.boxes})</foreach>
            </script>
            """)
    void saveModelBoxes(@Param("results") List<ModelResult> results);

    /** 人最近改过的；还没有人改过，就是模型画的。 */
    @Select("SELECT boxes FROM label_result WHERE clip_id = #{clipId} ORDER BY source = 'HUMAN' DESC, round DESC LIMIT 1")
    String latestBoxes(long clipId);

    @Select("SELECT boxes FROM label_result WHERE clip_id = #{clipId} AND source = 'MODEL'")
    String modelBoxes(long clipId);

    @Select(CLIP + "WHERE job_id = #{jobId} ORDER BY seq")
    List<Clip> clips(long jobId);

    @Select("""
            SELECT r.boxes FROM label_clip c JOIN label_result r ON r.clip_id = c.id AND r.round = c.round AND r.source = 'HUMAN'
            WHERE c.job_id = #{jobId} AND c.status = 'ACCEPTED' ORDER BY c.seq
            """)
    List<String> acceptedBoxes(long jobId);

    // ---------- 预标注和导出的任务 ----------

    @Insert("""
            INSERT INTO task (user_id, submit_no, script_id, params, gpu_need, status, input, label_job_id, label_step)
            VALUES (#{job.userId}, CONCAT('label-', #{job.id}, '-', #{step}), #{scriptId}, '{}', 0, 'WAITING', #{input}, #{job.id}, #{step})
            """)
    void addTask(@Param("job") Job job, @Param("step") int step, @Param("scriptId") long scriptId, @Param("input") String input);

    @Select("SELECT label_job_id AS job_id, label_step AS step FROM task WHERE id = #{taskId} AND label_job_id IS NOT NULL")
    TaskRef taskRef(long taskId);

    @Select("SELECT report FROM task_attempt WHERE task_id = #{taskId} AND attempt = #{attempt}")
    String report(@Param("taskId") long taskId, @Param("attempt") int attempt);

    @Update("""
            UPDATE task SET cancel_requested = IF(status = 'RUNNING', 1, cancel_requested),
                            finished_at = IF(status = 'WAITING', NOW(3), finished_at),
                            status = IF(status = 'WAITING', 'CANCELLED', status)
            WHERE label_job_id = #{jobId} AND status IN ('WAITING', 'RUNNING')
            """)
    void cancelTasks(long jobId);
}
