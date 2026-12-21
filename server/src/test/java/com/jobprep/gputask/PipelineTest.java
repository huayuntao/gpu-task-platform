package com.jobprep.gputask;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.auth.Caller;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.event.TaskEvent;
import com.jobprep.gputask.pipeline.DatasetMapper;
import com.jobprep.gputask.pipeline.DatasetMapper.Dataset;
import com.jobprep.gputask.pipeline.PipelineMapper;
import com.jobprep.gputask.pipeline.PipelineMapper.Run;
import com.jobprep.gputask.pipeline.PipelineService;
import com.jobprep.gputask.pipeline.PipelineService.ConfirmRequest;
import com.jobprep.gputask.pipeline.PipelineService.StartRequest;
import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.worker.WorkerService.ClaimedTask;
import com.jobprep.gputask.worker.WorkerService.FinishRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** 数据处理流水线：自动接下一步、等人确认、失败重跑、取消、发布版本。各步脚本自己的测试在 pipeline/tests。 */
class PipelineTest extends DbTest {

    static final String CHECKED = """
            {"items": [{"id": "a/1.npy", "text": "打不开", "required": true}, {"id": "b/2.npy", "text": "像是在动"}]}""";
    static final String PUBLISHED = "{\"counts\": {\"total\": 2, \"030m\": 2}, \"digest\": \"" + "d".repeat(64) + "\"}";

    @Autowired PipelineService service;
    @Autowired PipelineMapper pipelines;
    @Autowired DatasetMapper datasets;
    @Autowired ObjectMapper om;

    long pipeline;

    /** 三步：检查（要确认）→ 裁剪 → 发布。 */
    @BeforeEach
    void register() {
        scripts.register("检查", "", "[\"check\", \"{plan}\"]", "{\"plan\": {\"type\": \"int\", \"min\": 1, \"max\": 99, \"default\": 10}}", "{}", null, false, 1800);
        scripts.register("裁剪", "", "[\"crop\", \"{size}\"]", "{\"size\": {\"type\": \"int\", \"min\": 2, \"max\": 999, \"default\": 128}}", "{}", null, false, 1800);
        scripts.register("发布", "", "[\"publish\"]", "{}", "{}", null, false, 1800);
        pipelines.register("红外", "[{\"script\": \"检查\", \"confirm\": true}, {\"script\": \"裁剪\"}, {\"script\": \"发布\"}]");
        pipeline = pipelines.pipelines().get(0).id();
    }

    Run start(Caller user, String no) {
        return service.start(user, new StartRequest(no, pipeline, "夜间道路", "demo-a", Map.of("裁剪", Map.of("size", 64))));
    }

    ClaimedTask claim() {
        return workers.claim(w1, 0, 1);
    }

    void done(ClaimedTask t, String report) {
        workers.finish(w1.id(), new FinishRequest(t.taskId(), t.attempt(), 0, "", null, null, json(report), null));
    }

    JsonNode json(String text) {
        try {
            return text == null ? null : om.readTree(text);
        }
        catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    void waitFor(long run, int step, String status) {
        await().atMost(Duration.ofSeconds(10)).until(() -> count("pipeline_run WHERE id = ? AND step = ? AND status = ?", run, step, status) == 1);
    }

    /** 走到第 1 步等确认的地方。 */
    long toConfirming(String no) {
        long id = start(alice, no).id();
        done(claim(), CHECKED);
        waitFor(id, 1, "CONFIRMING");
        return id;
    }

    @Test
    void walksThroughAllStepsAndPublishes() {
        long id = start(alice, "r1").id();
        ClaimedTask check = claim();
        assertThat(check.command()).containsExactly("check", "10");
        assertThat(check.gpuNeed()).isZero();
        assertThat(json(check.input())).isEqualTo(json("{\"source\": \"demo-a\", \"run\": " + id + ", \"step\": 1, \"remove\": []}"));
        done(check, CHECKED);
        waitFor(id, 1, "CONFIRMING");
        assertThat(claim()).isNull();                                           // 没有人确认，就一直等着
        assertThat(service.report(alice, id, 1).get("items")).hasSize(2);

        service.confirm(alice, id, new ConfirmRequest(1, List.of("a/1.npy", "b/2.npy")));
        ClaimedTask crop = claim();
        assertThat(crop.command()).containsExactly("crop", "64");
        assertThat(json(crop.input()).get("remove")).extracting(JsonNode::asText).containsExactly("a/1.npy", "b/2.npy");
        done(crop, null);
        waitFor(id, 3, "RUNNING");                                              // 不用确认的自动往下走
        ClaimedTask publish = claim();
        assertThat(json(publish.input()).get("remove")).isEmpty();              // 上一步没有要去掉的
        done(publish, PUBLISHED);
        waitFor(id, 3, "DONE");

        Dataset d = datasets.findByRun(id);
        assertThat(List.of(d.name(), d.version(), d.path())).containsExactly("夜间道路", 1, "runs/" + id + "/3");
        assertThat(json(d.counts()).get("030m").asInt()).isEqualTo(2);
        JsonNode decision = json(service.detail(alice, id).run().decisions()).get("1");
        assertThat(decision.get("by").asText()).isEqualTo("alice");             // 谁确认的、去掉了什么，以后能查
        assertThat(decision.get("remove")).hasSize(2);
        messagesHandled();
        assertThat(jdbc.queryForList("SELECT text FROM notification WHERE run_id = ? ORDER BY id", String.class, id))
                .hasSize(2).first().asString().contains("等你确认");
        assertThat(count("notification")).isEqualTo(2);                         // 每做完一步不单独通知
    }

    /** 消息重复送达、两份平台同时处理同一条，下一步也只能有一个。 */
    @Test
    void repeatedMessagesStartTheNextStepOnce() throws Exception {
        long id = toConfirming("r1");
        service.confirm(alice, id, new ConfirmRequest(1, List.of("a/1.npy")));
        ClaimedTask crop = claim();
        List<Callable<Object>> messages = new ArrayList<>();
        done(crop, null);
        for (int i = 0; i < 8; i++) {
            messages.add(() -> {
                service.onSuccess(new TaskEvent(crop.taskId(), 1));
                return null;
            });
        }
        together(messages);
        waitFor(id, 3, "RUNNING");
        assertThat(count("task WHERE run_id = ?", id)).isEqualTo(3);
        ClaimedTask publish = claim();
        done(publish, PUBLISHED);
        waitFor(id, 3, "DONE");
        service.onSuccess(new TaskEvent(crop.taskId(), 1));                     // 很久以后又来一次旧消息
        service.onSuccess(new TaskEvent(publish.taskId(), 1));
        assertThat(count("dataset_version")).isEqualTo(1);
        assertThat(count("task WHERE run_id = ?", id)).isEqualTo(3);
    }

    @Test
    void onlyOneConfirmationCounts() throws Exception {
        long id = toConfirming("r1");
        ConfirmRequest ok = new ConfirmRequest(1, List.of("a/1.npy"));
        assertThatThrownBy(() -> service.confirm(alice, id, new ConfirmRequest(1, List.of("b/2.npy")))).hasMessageContaining("必须去掉");
        assertThatThrownBy(() -> service.confirm(alice, id, new ConfirmRequest(1, List.of("a/1.npy", "c"))))
                .hasMessageContaining("清单里没有");
        assertThatThrownBy(() -> service.confirm(bob, id, ok)).hasMessageContaining("没有这次");
        List<String> results = together(6, () -> {
            try {
                service.confirm(alice, id, ok);
                return "ok";
            }
            catch (ApiException e) {
                return e.getMessage();
            }
        });
        assertThat(results).filteredOn("ok"::equals).hasSize(1);
        assertThat(count("task WHERE run_id = ?", id)).isEqualTo(2);
        assertThatThrownBy(() -> service.confirm(alice, id, new ConfirmRequest(2, null))).hasMessageContaining("还没轮到");
    }

    /** 中间一步失败：停在那里，前面的不用重做；重跑成功后接着往下走。 */
    @Test
    void onlyTheFailedStepIsRunAgain() {
        long id = toConfirming("r1");
        service.confirm(alice, id, new ConfirmRequest(1, List.of("a/1.npy")));
        ClaimedTask crop = claim();
        finish(w1, crop.taskId(), 1, 1, "KeyError: 'x'");
        await().atMost(Duration.ofSeconds(10)).until(() -> count("notification WHERE task_id = ? AND text LIKE '%失败%'", crop.taskId()) == 1);
        assertThat(service.detail(alice, id).run().step()).isEqualTo(2);
        tasks.retry(alice, crop.taskId());
        ClaimedTask again = claim();
        assertThat(again.attempt()).isEqualTo(2);
        assertThat(again.input()).isEqualTo(crop.input());                      // 重跑时拿到的内容和第一次一样
        done(again, null);
        waitFor(id, 3, "RUNNING");
        assertThat(service.detail(alice, id).tasks()).extracting(PipelineMapper.StepTask::attempt).containsExactly(1, 2, 0);
    }

    @Test
    void cancelWhileMovingOnLeavesNothingBehind() throws Exception {
        for (int round = 0; round < 10; round++) {
            long id = toConfirming("r" + round);
            service.confirm(alice, id, new ConfirmRequest(1, List.of("a/1.npy")));
            ClaimedTask crop = claim();
            int delay = round;
            together(List.of(() -> {
                done(crop, null);
                return null;
            }, () -> {
                Thread.sleep(delay * 60L);                                      // 有时在消息之前取消，有时在之后
                service.cancel(alice, id);
                return null;
            }));
            messagesHandled();
            await().during(Duration.ofMillis(300)).atMost(Duration.ofSeconds(3))
                    .until(() -> count("task WHERE run_id = ? AND status = 'WAITING'", id) == 0);
            assertThat(service.detail(alice, id).run().status()).isEqualTo("CANCELLED");
        }
        assertThat(count("dataset_version")).isZero();
    }

    @Test
    void sameNamePublishesNewVersionsEvenAtTheSameTime() throws Exception {
        List<Callable<Object>> publishing = new ArrayList<>();
        List<Long> ids = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            long id = toConfirming("r" + i);
            ids.add(id);
            service.confirm(alice, id, new ConfirmRequest(1, List.of("a/1.npy")));
            done(claim(), null);
            waitFor(id, 3, "RUNNING");
            ClaimedTask publish = claim();
            publishing.add(() -> {
                done(publish, PUBLISHED);
                return null;
            });
        }
        together(publishing);
        for (long id : ids) {
            await().atMost(Duration.ofSeconds(20)).until(() -> count("dataset_version WHERE run_id = ?", id) == 1);
        }
        assertThat(datasets.list()).extracting(Dataset::version).containsExactlyInAnyOrder(1, 2, 3, 4);
    }

    @Test
    void sameSubmitNoStartsOnceAndBadInputIsRejected() throws Exception {
        List<Run> all = together(8, () -> start(alice, "r1"));
        assertThat(all).extracting(Run::id).containsOnly(all.get(0).id());
        assertThat(count("pipeline_run")).isEqualTo(1);
        assertThat(count("task")).isEqualTo(1);
        for (String source : List.of("../secret", "a/b", ".", "", "a b")) {
            assertThatThrownBy(() -> service.start(alice, new StartRequest("x", pipeline, "数据", source, null)))
                    .hasMessageContaining("目录名");
        }
        assertThatThrownBy(() -> service.start(alice, new StartRequest("r1", pipeline, "别的", "demo-a", null)))
                .hasMessageContaining("已经用过");
        assertThatThrownBy(() -> service.start(alice, new StartRequest("x", pipeline, "数据", "a", Map.of("裁剪", Map.of("size", 0)))))
                .hasMessageContaining("size");
    }

    // ---------- 不用显卡的任务 ----------

    @Test
    void cpuTasksDoNotTakeGpuPlaces() {
        submit("g1");
        submit("g2");
        start(alice, "r1");
        assertThat(workers.claim(w1, 0, 0)).isNull();                           // 没有空位
        assertThat(workers.claim(w1, 1, 0).gpuNeed()).isEqualTo(1);
        assertThat(workers.claim(w1, 1, 0).gpuNeed()).isEqualTo(1);
        assertThat(workers.claim(w1, 0, 1).gpuNeed()).isZero();                 // 显卡和限额都用满了，不用显卡的照样能跑
        assertThat(workers.claim(w1, 0, 1)).isNull();
        long cpuScript = scripts.findByName("裁剪").id();
        assertThatThrownBy(() -> tasks.submit(alice, new com.jobprep.gputask.task.TaskService.SubmitRequest("x", cpuScript, Map.of(), 1, 0)))
                .hasMessageContaining("脚本不存在");                              // 步骤脚本不能单独提交
        assertThat(jdbc.queryForList("SELECT status FROM task WHERE gpu_need = 1", String.class)).containsOnly(Task.RUNNING);
    }
}
