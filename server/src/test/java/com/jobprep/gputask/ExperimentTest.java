package com.jobprep.gputask;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.batch.BatchService;
import com.jobprep.gputask.experiment.CodeStore;
import com.jobprep.gputask.experiment.ExperimentService;
import com.jobprep.gputask.experiment.ExperimentService.Change;
import com.jobprep.gputask.experiment.ExperimentService.Comparison;
import com.jobprep.gputask.experiment.ExperimentService.DataChange;
import com.jobprep.gputask.pipeline.DatasetMapper;
import com.jobprep.gputask.pipeline.DatasetMapper.Dataset;
import com.jobprep.gputask.pipeline.PipelineMapper;
import com.jobprep.gputask.pipeline.PipelineService;
import com.jobprep.gputask.pipeline.PipelineService.ConfirmRequest;
import com.jobprep.gputask.pipeline.PipelineService.StartRequest;
import com.jobprep.gputask.task.Attempt;
import com.jobprep.gputask.task.TaskService.SubmitRequest;
import com.jobprep.gputask.worker.WorkerService.ClaimedTask;
import com.jobprep.gputask.worker.WorkerService.FinishRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** 实验记录：用数据版本训练、对比两次实验、从结果倒着查到数据的哪一步改过。 */
class ExperimentTest extends DbTest {

    @Autowired ExperimentService experiments;
    @Autowired CodeStore codes;
    @Autowired PipelineService service;
    @Autowired PipelineMapper pipelines;
    @Autowired DatasetMapper datasets;
    @Autowired BatchService batches;
    @Autowired ObjectMapper om;

    long train;

    @BeforeEach
    void register() {
        scripts.register("降噪", "", "[\"denoise\", \"{strength}\"]",
                "{\"strength\": {\"type\": \"float\", \"min\": 0, \"max\": 5, \"default\": 0.4}}", "{}", null, false, 1800);
        scripts.register("发布", "", "[\"publish\"]", "{}", "{}", null, false, 1800);
        pipelines.register("红外", "[{\"script\": \"降噪\", \"confirm\": true}, {\"script\": \"发布\"}]");
        scripts.register("超分", "", "[\"python\", \"ir.py\", \"--data\", \"{data}\", \"--digest\", \"{data.digest}\", \"--lr\", \"{lr}\"]", """
                {"data": {"type": "dataset"}, "lr": {"type": "float", "min": 0, "max": 1, "default": 0.01}}""", "{\"psnr\": \"max\"}", null, true, 1800);
        train = scripts.findByName("超分").id();
    }

    /** 走完两步，发布一个版本。 */
    Dataset publish(String no, double strength, List<String> remove, int total) throws Exception {
        long id = service.start(bob, new StartRequest(no, pipelines.pipelines().get(0).id(), "夜间道路", "demo-a",
                Map.of("降噪", Map.of("strength", strength)))).id();
        finishCpu("{\"items\": [{\"id\": \"a.npy\"}, {\"id\": \"b.npy\"}]}", "v1");
        await().atMost(Duration.ofSeconds(10)).until(() -> service.detail(bob, id).run().status().equals("CONFIRMING"));
        service.confirm(bob, id, new ConfirmRequest(1, remove));
        finishCpu("{\"counts\": {\"total\": " + total + "}, \"digest\": \"" + ("" + total % 10).repeat(64) + "\"}", "v1");
        await().atMost(Duration.ofSeconds(10)).until(() -> datasets.findByRun(id) != null);
        return datasets.findByRun(id);
    }

    void finishCpu(String report, String code) throws Exception {
        ClaimedTask t = workers.claim(w1, 0, 1);
        workers.finish(w1.id(), new FinishRequest(t.taskId(), t.attempt(), 0, "", null, null, om.readTree(report), Map.of("step.py", code)));
    }

    long train(String no, String data, double lr, String code, String metrics) throws Exception {
        long id = tasks.submit(alice, new SubmitRequest(no, train, Map.of("data", data, "lr", lr), 1, 0)).id();
        ClaimedTask t = workers.claim(w1, 1, 0);
        workers.finish(w1.id(), new FinishRequest(id, t.attempt(), 0, "", om.readTree(metrics), null, null, Map.of("ir.py", code, "net.py", "same")));
        return id;
    }

    @Test
    void tracesABlurryModelBackToTheChangedStep() throws Exception {
        Dataset v1 = publish("r1", 0.4, List.of("a.npy"), 41);
        Dataset v2 = publish("r2", 2.0, List.of("a.npy", "b.npy"), 40);
        assertThat(List.of(v1.version(), v2.version())).containsExactly(1, 2);
        long good = train("t1", "夜间道路 v1", 0.01, "x = 1", "{\"psnr@150m\": 30}");
        long bad = train("t2", "夜间道路 v2", 0.01, "x = 1", "{\"psnr@150m\": 25}");

        DataChange change = experiments.trace(alice, bad).dataChanges().get(0);             // 数据是 bob 做的，alice 也查得到
        assertThat(change.previous().id()).isEqualTo(v1.id());
        assertThat(change.diff().changes()).containsExactly(
                new Change("数据 夜间道路：降噪", "strength", "0.4", "2"),
                new Change("数据 夜间道路：降噪", "确认时去掉的文件", "1 个", "2 个，其中 1 个另一边没有：b.npy"),
                new Change("数据 夜间道路：数量", "total", "41", "40"));
        assertThat(change.diff().code()).isEmpty();
        assertThat(experiments.trace(alice, good).dataChanges().get(0).previous()).isNull();

        Comparison c = experiments.compare(alice, good, bad);
        assertThat(c.diff().changes()).hasSize(4).first().isEqualTo(new Change("参数", "data", "夜间道路 v1", "夜间道路 v2"));
        assertThat(c.diff().code()).isEmpty();
        assertThat(c.a().data().get(0).steps()).extracting(ExperimentService.Step::name).containsExactly("降噪", "发布");
        assertThat(c.a().data().get(0).steps().get(0).decision().get("by").asText()).isEqualTo("bob");
        assertThatThrownBy(() -> experiments.compare(bob, good, bad)).hasMessageContaining("不存在");     // 别人的训练看不到
    }

    @Test
    void comparesParamsAndCode() throws Exception {
        publish("r1", 0.4, List.of(), 41);
        long a = train("t1", "夜间道路 v1", 0.01, "x = 1\ny = 2", "{\"psnr\": 30}");
        long b = train("t2", "夜间道路 v1", 0.02, "x = 1\ny = 3", "{\"psnr\": 31}");
        ExperimentService.Diff diff = experiments.compare(alice, a, b).diff();
        assertThat(diff.changes()).containsExactly(new Change("参数", "lr", "0.01", "0.02"));
        assertThat(diff.code()).containsExactly(new ExperimentService.CodeChange("训练", "ir.py", List.of("1   x = 1", "2 - y = 2", "2 + y = 3")));
        long same = train("t3", "夜间道路 v1", 0.02, "x = 1\ny = 3", "{\"psnr\": 31}");
        assertThat(experiments.compare(alice, b, same).diff()).isEqualTo(new ExperimentService.Diff(List.of(), List.of()));
        assertThat(count("code_version")).isEqualTo(3);                         // 流水线的一份，训练的两份，同样的只存一次
    }

    /** 命令里换成数据的位置和哈希；后来改了脚本命令，记录的仍然是当时执行的。 */
    @Test
    void recordsWhatWasReallyRun() throws Exception {
        Dataset d = publish("r1", 0.4, List.of(), 41);
        long id = train("t1", "夜间道路 v1", 0.01, "x", "{}");
        scripts.updateCommand(train, "[\"new\"]");
        Attempt run = tasks.detail(alice, id).attempts().get(0);
        assertThat(om.readValue(run.command(), List.class)).isEqualTo(
                List.of("python", "ir.py", "--data", d.path(), "--digest", d.digest(), "--lr", "0.01"));
        assertThat(codes.read(run.codeHash())).containsOnlyKeys("ir.py", "net.py");
        for (Object bad : List.of("夜间道路 v9", "夜间道路", "夜间道路 v1x", 1, "")) {
            assertThatThrownBy(() -> tasks.submit(alice, new SubmitRequest("x", train, Map.of("data", bad), 1, 0)))
                    .hasMessageContaining("没有这个数据版本");
        }
        assertThatThrownBy(() -> tasks.submit(alice, new SubmitRequest("x", train, Map.of(), 1, 0))).hasMessageContaining("必填");
    }

    /** 代码存不进去，任务结果照样要收下。 */
    @Test
    void resultIsKeptEvenIfTheCodeCannotBeSaved() {
        long id = submit("t1").id();
        workers.claim(w1, 1, 0);
        workers.finish(w1.id(), new FinishRequest(id, 1, 0, "", null, null, null, Map.of("a.py", "x".repeat(1_000_001))));
        assertThat(status(id)).isEqualTo("SUCCESS");
        assertThat(tasks.detail(alice, id).attempts().get(0).codeHash()).isNull();
        assertThat(count("code_version")).isZero();
    }
}
