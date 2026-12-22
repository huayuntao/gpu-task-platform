package com.jobprep.gputask;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Callable;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.auth.Tokens;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.event.TaskEvent;
import com.jobprep.gputask.label.LabelMapper;
import com.jobprep.gputask.label.LabelService;
import com.jobprep.gputask.label.LabelService.ClipDetail;
import com.jobprep.gputask.label.LabelService.JobRequest;
import com.jobprep.gputask.label.LabelService.ReviewRequest;
import com.jobprep.gputask.label.LabelService.SaveRequest;
import com.jobprep.gputask.pipeline.DatasetMapper;
import com.jobprep.gputask.pipeline.DatasetMapper.Dataset;
import com.jobprep.gputask.pipeline.PipelineMapper;
import com.jobprep.gputask.predict.FakeModel;
import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.worker.WorkerService.ClaimedTask;
import com.jobprep.gputask.worker.WorkerService.FinishRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.result.MockMvcResultMatchers;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

/** 标注：领取、保存、审核、发布，重点是很多人同时操作。图里有 100×80 个像素，每段 2 张。 */
class LabelTest extends DbTest {

    @Autowired LabelService service;
    @Autowired LabelMapper labels;
    @Autowired DatasetMapper datasets;
    @Autowired PipelineMapper pipelines;
    @Autowired ObjectMapper om;
    @Autowired WebApplicationContext web;

    static final FakeModel model = new FakeModel();

    @DynamicPropertySource
    static void predict(DynamicPropertyRegistry p) {
        p.add("gputask.predict.urls", model::url);
        p.add("gputask.predict.ahead", () -> 1);
    }

    Dataset source;

    @BeforeEach
    void dataset() {
        scripts.register("预标注", "", "[\"prelabel\"]", "{}", "{}", null, false, 1800);
        scripts.register("导出标注", "", "[\"export\"]", "{}", "{}", null, false, 1800);
        pipelines.insert(admin.id(), "run", "夜间道路", "demo", "[{\"name\": \"发布\", \"params\": {}}]");
        long run = pipelines.findBySubmitNo(admin.id(), "run").id();
        publish(run, 7);
    }

    void publish(long run, int images) {
        datasets.publish("夜间道路", run, "runs/1/6", "{\"total\": " + images + "}", "d".repeat(64));
        source = datasets.findByRun(run);
    }

    JsonNode json(String text) {
        try {
            return om.readTree(text);
        }
        catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** n 张图，每张的框都是 [x, 10, x+20, 30]。 */
    JsonNode boxes(int n, int x) {
        return json("[" + String.join(", ", java.util.Collections.nCopies(n, "[%d, 10, %d, 30]".formatted(x, x + 20))) + "]");
    }

    ClaimedTask runTask(String report) {
        ClaimedTask t = workers.claim(w1, 0, 1);
        workers.finish(w1.id(), new FinishRequest(t.taskId(), t.attempt(), 0, "", null, null, json(report), null));
        return t;
    }

    void waitFor(long job, String status) {
        await().atMost(Duration.ofSeconds(10)).until(() -> labels.job(job).status().equals(status));
    }

    /** 建一次标注，images 张图、每段 2 张，做完预标注。 */
    long ready(int images) {
        jdbc.update("UPDATE dataset_version SET counts = JSON_OBJECT('total', ?)", images);
        long job = service.create(admin, new JobRequest("job-" + images, "夜间道路标注", "夜间道路 v1", 2)).id();
        runTask("{\"width\": 100, \"height\": 80, \"model\": \"亮点检测\", \"boxes\": " + boxes(images, 5) + "}");
        waitFor(job, "LABELING");
        return job;
    }

    List<Caller> people(int n) {
        List<Caller> out = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            auth.saveUser("p" + i, "MEMBER", Tokens.sha256("p" + i), 1);
            out.add(auth.findUser(Tokens.sha256("p" + i)));
        }
        return out;
    }

    /** who 标完一段并提交，返回段的编号。 */
    long label(Caller who, long job) {
        ClipDetail c = service.claim(who, job, false);
        service.save(who, c.clip().id(), new SaveRequest(c.clip().version(), c.boxes()), true);
        return c.clip().id();
    }

    String clipStatus(long id) {
        return labels.clip(id).status();
    }

    @Test
    void walksFromPrelabelToAPublishedVersion() {
        JobRequest req = new JobRequest("j1", "夜间道路标注", "夜间道路 v1", 3);
        long job = service.create(alice, req).id();
        assertThat(service.create(alice, req).id()).isEqualTo(job);              // 重复点击只建一次
        assertThat(labels.clips(job)).extracting(LabelMapper.Clip::fromNo, LabelMapper.Clip::toNo)
                .containsExactly(org.assertj.core.groups.Tuple.tuple(0, 3), org.assertj.core.groups.Tuple.tuple(3, 6), org.assertj.core.groups.Tuple.tuple(6, 7));
        assertThatThrownBy(() -> service.claim(bob, job, false)).hasMessageContaining("预标注还没做完");
        ClaimedTask pre = runTask("{\"width\": 100, \"height\": 80, \"model\": \"亮点检测\", \"boxes\": [[1,1,9,9],[2,1,9,9],null,[4,1,9,9],[5,1,9,9],[6,1,9,9],[7,1,9,9]]}");
        assertThat(json(pre.input())).isEqualTo(json("{\"job\": " + job + ", \"dataset\": \"runs/1/6\", \"digest\": \"" + "d".repeat(64) + "\"}"));
        waitFor(job, "LABELING");

        ClipDetail c = service.claim(alice, job, false);
        assertThat(c.boxes()).isEqualTo(json("[[1,1,9,9],[2,1,9,9],null]"));      // 从模型画的框开始改
        JsonNode mine = json("[[1,1,9,9],[3,2,50,40],[10,10,20,20]]");
        service.save(alice, c.clip().id(), new SaveRequest(c.clip().version(), mine), true);
        assertThat(service.claim(alice, job, true)).isNull();                    // 不能审核自己标的
        ClipDetail review = service.claim(bob, job, true);
        assertThat(review.boxes()).isEqualTo(mine);
        assertThat(review.modelBoxes()).isEqualTo(json("[[1,1,9,9],[2,1,9,9],null]"));
        service.accept(bob, review.clip().id(), review.clip().version());
        service.accept(bob, review.clip().id(), review.clip().version());        // 重发不会多算一段
        for (int i = 0; i < 2; i++) {
            long id = label(alice, job);
            ClipDetail r = service.claim(bob, job, true);
            assertThat(r.clip().id()).isEqualTo(id);
            service.accept(bob, id, r.clip().version());
        }
        assertThat(labels.job(job)).extracting(LabelMapper.Job::status, LabelMapper.Job::accepted).containsExactly("PUBLISHING", 3);

        ClaimedTask export = runTask("{\"counts\": {\"total\": 7, \"有目标\": 7}, \"digest\": \"" + "e".repeat(64) + "\"}");
        assertThat(json(export.input()).get("boxes")).isEqualTo(json("[[1,1,9,9],[3,2,50,40],[10,10,20,20],[4,1,9,9],[5,1,9,9],[6,1,9,9],[7,1,9,9]]"));
        waitFor(job, "DONE");
        Dataset d = datasets.findByLabel("夜间道路标注 v1");
        assertThat(d).extracting(Dataset::parentId, Dataset::labelJobId, Dataset::path, Dataset::digest, Dataset::userName)
                .containsExactly(source.id(), job, "labels/" + job + "/data", "e".repeat(64), "alice");
        service.onSuccess(new TaskEvent(export.taskId(), export.attempt()));     // 消息重复送达
        service.onSuccess(new TaskEvent(pre.taskId(), pre.attempt()));
        assertThat(count("dataset_version WHERE label_job_id = ?", job)).isEqualTo(1);
        assertThat(labels.job(job).status()).isEqualTo("DONE");
    }

    @Test
    void manyPeopleClaimingAtOnceNeverGetTheSameClip() throws Exception {
        LabelService other = new LabelService(labels, datasets, scripts, om, "update");      // 不加锁、选中再抢的写法，也不能出错
        for (LabelService s : List.of(service, other)) {
            jdbc.update("DELETE FROM label_job");
            jdbc.update("DELETE FROM label_clip");
            long job = ready(20);                                                // 10 段，16 个人抢
            List<Callable<ClipDetail>> all = new ArrayList<>();
            people(16).forEach(p -> all.add(() -> s.claim(p, job, false)));
            List<Long> got = together(all).stream().filter(Objects::nonNull).map(c -> c.clip().id()).toList();
            assertThat(got).hasSize(10).doesNotHaveDuplicates();                 // 一段不多、一段不少
            assertThat(count("label_clip WHERE status = 'LABELING' AND holder_id IS NOT NULL")).isEqualTo(10);
            assertThat(s.claim(alice, job, false)).isNull();
        }
    }

    @Test
    void clickingTwiceGivesTheSameClip() throws Exception {
        long job = ready(20);
        for (int round = 0; round < 5; round++) {
            List<ClipDetail> got = together(6, () -> service.claim(alice, job, false));
            assertThat(got).extracting(c -> c.clip().id()).containsOnly(got.get(0).clip().id());
            assertThat(count("label_clip WHERE holder_id = ?", alice.id())).isEqualTo(1);
            assertThat(count("label_clip WHERE status = 'LABELING'")).isEqualTo(1);     // 没有多占一段
            service.save(alice, got.get(0).clip().id(), new SaveRequest(got.get(0).clip().version(), got.get(0).boxes()), true);
        }
    }

    @Test
    void savingFromAnOldPageDoesNotOverwriteNewerWork() {
        long job = ready(4);
        ClipDetail c = service.claim(alice, job, false);
        long id = c.clip().id();
        int v = c.clip().version();
        assertThat(service.save(alice, id, new SaveRequest(v, boxes(2, 30)), false)).isEqualTo(v + 1);
        assertThat(service.save(alice, id, new SaveRequest(v, boxes(2, 30)), false)).isEqualTo(v + 1);     // 没收到回答，原样重发
        assertThatThrownBy(() -> service.save(alice, id, new SaveRequest(v, boxes(2, 40)), false)).isInstanceOf(ApiException.class).hasMessageContaining("别的页面");
        assertThat(service.mine(alice).boxes()).isEqualTo(boxes(2, 30));
        assertThatThrownBy(() -> service.save(bob, id, new SaveRequest(v + 1, boxes(2, 40)), true)).hasMessageContaining("不在你手里");
        service.save(alice, id, new SaveRequest(v + 1, boxes(2, 50)), true);
        service.save(alice, id, new SaveRequest(v + 1, boxes(2, 50)), true);     // 提交也一样
        assertThat(clipStatus(id)).isEqualTo("SUBMITTED");
        assertThatThrownBy(() -> service.save(alice, id, new SaveRequest(v + 2, boxes(2, 60)), false)).hasMessageContaining("不在你手里");
    }

    @Test
    void clipsHeldTooLongGoBackAndKeepTheDraft() {
        long job = ready(2);
        ClipDetail c = service.claim(alice, job, false);
        long id = c.clip().id();
        int v = service.save(alice, id, new SaveRequest(c.clip().version(), boxes(2, 30)), false);
        service.releaseExpired();
        assertThat(clipStatus(id)).isEqualTo("LABELING");                        // 还没到时间
        jdbc.update("UPDATE label_clip SET hold_until = NOW(3) - INTERVAL 1 SECOND WHERE id = ?", id);
        service.releaseExpired();
        ClipDetail next = service.claim(bob, job, false);
        assertThat(next.clip().id()).isEqualTo(id);
        assertThat(next.boxes()).isEqualTo(boxes(2, 30));                        // 接着上一个人的草稿改
        assertThatThrownBy(() -> service.save(alice, id, new SaveRequest(v, boxes(2, 40)), true)).hasMessageContaining("不在你手里");
        service.save(bob, id, new SaveRequest(next.clip().version(), next.boxes()), true);
        ClipDetail review = service.claim(alice, job, true);
        jdbc.update("UPDATE label_clip SET hold_until = NOW(3) - INTERVAL 1 SECOND WHERE id = ?", id);
        service.releaseExpired();
        assertThat(clipStatus(id)).isEqualTo("SUBMITTED");                       // 审核超时，回到待审核
        assertThatThrownBy(() -> service.accept(alice, id, review.clip().version())).hasMessageContaining("不在你手里");
    }

    @Test
    void rejectedClipsGoBackToTheSamePersonFirst() {
        long job = ready(4);
        long id = label(alice, job);
        ClipDetail r = service.claim(bob, job, true);
        assertThatThrownBy(() -> service.reject(bob, id, new ReviewRequest(r.clip().version(), " "))).hasMessageContaining("写清楚");
        service.reject(bob, id, new ReviewRequest(r.clip().version(), "第 2 张框偏了"));
        ClipDetail other = service.claim(bob, job, false);
        assertThat(other.clip().id()).isNotEqualTo(id);                          // 24 小时内不给别人
        assertThat(service.claim(admin, job, false)).isNull();
        ClipDetail again = service.claim(alice, job, false);
        assertThat(again.clip()).extracting(LabelMapper.Clip::id, LabelMapper.Clip::round, LabelMapper.Clip::note).containsExactly(id, 2, "第 2 张框偏了");
        service.save(alice, id, new SaveRequest(again.clip().version(), boxes(2, 50)), true);
        assertThat(count("label_result WHERE clip_id = ? AND source = 'HUMAN'", id)).isEqualTo(2);      // 上一轮的还在
        service.save(bob, other.clip().id(), new SaveRequest(other.clip().version(), other.boxes()), true);

        ClipDetail second = service.claim(bob, job, true);
        service.reject(bob, id, new ReviewRequest(second.clip().version(), "还是偏"));
        jdbc.update("UPDATE label_clip SET prefer_until = NOW(3) - INTERVAL 1 SECOND WHERE id = ?", id);
        assertThat(service.claim(admin, job, false).clip().id()).isEqualTo(id);  // 他一直没来改，谁都能领
    }

    @Test
    void acceptingTheLastClipsAtTheSameTimePublishesExactlyOnce() throws Exception {
        for (int images = 8; images <= 12; images += 2) {                        // 4、5、6 段，每段一个人审核，同时点通过
            long job = ready(images);
            int clips = images / 2;
            for (int i = 0; i < clips; i++) {
                label(alice, job);
            }
            List<Callable<Boolean>> all = new ArrayList<>();
            for (Caller p : people(clips)) {
                ClipDetail c = service.claim(p, job, true);
                all.add(() -> {
                    service.accept(p, c.clip().id(), c.clip().version());
                    return true;
                });
            }
            together(all);
            assertThat(labels.job(job)).extracting(LabelMapper.Job::status, LabelMapper.Job::accepted).containsExactly("PUBLISHING", clips);
            assertThat(count("task WHERE label_job_id = ? AND label_step = 2", job)).isEqualTo(1);
            jdbc.update("UPDATE task SET status = 'CANCELLED' WHERE label_job_id = ?", job);
        }
    }

    @Test
    void cancellingWhileOthersAreWorkingNeitherDeadlocksNorPublishes() throws Exception {
        for (int round = 0; round < 5; round++) {
            jdbc.update("DELETE FROM label_job");
            jdbc.update("DELETE FROM label_clip");
            long job = ready(12);
            for (int i = 0; i < 6; i++) {
                label(alice, job);
            }
            List<Callable<String>> all = new ArrayList<>();
            for (Caller p : people(6)) {
                ClipDetail c = service.claim(p, job, true);
                all.add(() -> {
                    try {
                        service.accept(p, c.clip().id(), c.clip().version());
                        return "通过";
                    }
                    catch (ApiException e) {
                        return "已取消";
                    }
                });
            }
            all.add(() -> {
                try {
                    service.cancel(admin, job);
                    return "取消";
                }
                catch (ApiException e) {
                    return "来不及取消";
                }
            });
            List<String> results = together(all);                                // 死锁会抛出 DataAccessException，测试就失败
            boolean cancelled = results.contains("取消");
            assertThat(labels.job(job).status()).isEqualTo(cancelled ? "CANCELLED" : "PUBLISHING");
            assertThat(count("task WHERE label_job_id = ? AND label_step = 2", job)).isEqualTo(cancelled ? 0 : 1);
            assertThat(count("label_clip WHERE holder_id IS NOT NULL")).isZero();       // 不会有人被占着，领不了别的
            jdbc.update("UPDATE task SET status = 'CANCELLED' WHERE label_job_id = ?", job);
        }
    }

    @Test
    void badBoxesAreRefusedAndOneResultPerPersonIsEnforcedByTheDatabase() {
        long job = ready(4);
        ClipDetail c = service.claim(alice, job, false);
        for (String bad : List.of("[[1,1,9,9]]", "[[1,1,9,9],[9,1,1,9]]", "[[1,1,9,9],[1,1,101,9]]", "[[1,1,9,9],[1,1,9]]", "[[1,1,9,9],\"x\"]", "[[1.5,1,9,9],null]", "{}")) {
            assertThatThrownBy(() -> service.save(alice, c.clip().id(), new SaveRequest(c.clip().version(), json(bad)), false))
                    .as(bad).isInstanceOf(ApiException.class);
        }
        assertThatThrownBy(() -> jdbc.update("UPDATE label_clip SET holder_id = ? WHERE seq = 2", alice.id())).isInstanceOf(DataAccessException.class);
        assertThatThrownBy(() -> service.cancel(bob, job)).hasMessageContaining("只有创建的人");
    }

    @Test
    void clickingAnObjectReturnsItsBoxOverHttp() throws Exception {
        long job = ready(4);
        MockMvc mvc = MockMvcBuilders.webAppContextSetup(web).build();
        String claimed = mvc.perform(post("/api/label/jobs/" + job + "/claim").header("Authorization", "Bearer a"))
                .andExpect(MockMvcResultMatchers.status().isOk()).andReturn().getResponse().getContentAsString();
        long id = json(claimed).at("/clip/id").asLong();
        await().atMost(Duration.ofSeconds(5)).until(() -> model.encoded.contains(job + "/0"));      // 一打开就先算第一张
        MvcResult waiting = click(mvc, "a", id, "{\"no\": 0, \"x\": 30, \"y\": 20}").andExpect(MockMvcResultMatchers.request().asyncStarted()).andReturn();
        mvc.perform(asyncDispatch(waiting)).andExpect(MockMvcResultMatchers.status().isOk()).andExpect(content().json("{\"box\": [30, 20, 31, 21]}"));
        await().atMost(Duration.ofSeconds(5)).until(() -> model.encoded.contains(job + "/1"));      // 顺便算好下一张
        waiting = click(mvc, "a", id, "{\"no\": 1, \"x\": 0, \"y\": 20}").andReturn();
        mvc.perform(asyncDispatch(waiting)).andExpect(MockMvcResultMatchers.status().isOk()).andExpect(content().string("{\"box\":null}"));
        click(mvc, "a", id, "{\"no\": 2, \"x\": 30, \"y\": 20}").andExpect(MockMvcResultMatchers.status().isBadRequest());     // 不在这一段里
        click(mvc, "b", id, "{\"no\": 0, \"x\": 30, \"y\": 20}").andExpect(MockMvcResultMatchers.status().isConflict());       // 不在他手里
        assertThat(model.encoded.stream().filter(k -> k.startsWith(job + "/"))).containsExactly(job + "/0", job + "/1");
    }

    ResultActions click(MockMvc mvc, String token, long clip, String body) throws Exception {
        return mvc.perform(post("/api/label/clips/" + clip + "/predict").header("Authorization", "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).content(body));
    }

    @Test
    void failedPrelabelCanBeRunAgain() {
        long job = service.create(alice, new JobRequest("j1", "夜间道路标注", "夜间道路 v1", 10)).id();
        ClaimedTask t = workers.claim(w1, 0, 1);
        finish(w1, t.taskId(), t.attempt(), 1, "ValueError: 图的大小不一样");
        messagesHandled();
        assertThat(labels.job(job).status()).isEqualTo("PREPARING");
        assertThat(status(t.taskId())).isEqualTo(Task.FAILED);
        tasks.retry(alice, t.taskId());
        runTask("{\"width\": 100, \"height\": 80, \"model\": \"亮点检测\", \"boxes\": " + boxes(7, 5) + "}");
        waitFor(job, "LABELING");
    }
}
