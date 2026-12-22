package com.jobprep.gputask;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.common.JobLock;
import com.jobprep.gputask.label.LabelMapper;
import com.jobprep.gputask.predict.Autoscaler;
import com.jobprep.gputask.predict.FakeModel;
import com.jobprep.gputask.predict.PredictMetrics;
import com.jobprep.gputask.predict.PredictSettings;
import com.jobprep.gputask.predict.Predictor;
import com.jobprep.gputask.predict.ReplicaMapper;
import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.task.TaskMapper;
import com.jobprep.gputask.worker.WorkerService.ClaimedTask;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;

/** 推理服务当成平台上的任务：有人标就开，忙了加，闲了退。最多 2 份，第一份的端口上真有一个假模型在听。 */
class ReplicaTest extends DbTest {

    @Autowired ReplicaMapper replicas;
    @Autowired TaskMapper taskMapper;
    @Autowired LabelMapper labels;
    @Autowired StringRedisTemplate redis;
    @Autowired JobLock lock;
    @Autowired ObjectMapper om;

    final FakeModel model = new FakeModel();

    final PredictMetrics metrics = new PredictMetrics(new SimpleMeterRegistry());

    Predictor predictor;

    Autoscaler scaler;

    @BeforeEach
    void start() {
        redis.delete(List.of("gputask:replicas:1", "gputask:replicas:2"));
        scripts.register("推理服务", "", "[\"serve\", \"{port}\"]", "{\"port\": {\"type\": \"int\", \"min\": 1024, \"max\": 65535}}", "{}", null, true, 180);
        scripts.hide("推理服务");
        PredictSettings settings = new PredictSettings(List.of(), 3000, 4, 3, 6, 2, 100, 0, 2, model.port());
        predictor = new Predictor(settings, om, metrics);
        scaler = new Autoscaler(settings, predictor, metrics, replicas, taskMapper, scripts, auth, redis, lock);
    }

    @AfterEach
    void stop() {
        predictor.use(List.of());
        model.close();
    }

    /** 有一段正在标，或者都标完了。 */
    void labeling(boolean yes) {
        jdbc.update("DELETE FROM label_clip");
        jdbc.update("INSERT INTO label_clip (job_id, seq, from_no, to_no, status) VALUES (1, 1, 0, 10, ?)", yes ? "LABELING" : "SUBMITTED");
    }

    List<Map<String, Object>> active() {
        return jdbc.queryForList("""
                SELECT t.id, t.params->>'$.port' AS port, t.priority FROM task t JOIN script s ON s.id = t.script_id
                WHERE s.name = '推理服务' AND t.status IN ('WAITING', 'RUNNING') AND t.cancel_requested = 0 ORDER BY t.id""");
    }

    void fiveMinutesLater(int n) {
        redis.delete("gputask:replicas:" + n);
    }

    @Test
    void opensWhenSomeoneLabelsAddsWhenBusyAndGivesTheCardsBack() {
        scaler.tick();
        assertThat(active()).isEmpty();                                     // 没人标，卡都给训练
        labeling(true);
        scaler.tick();
        scaler.tick();
        assertThat(active()).hasSize(1);
        assertThat(active().get(0)).containsEntry("port", String.valueOf(model.port())).containsEntry("priority", 9);
        assertThat(scripts.listEnabled()).noneMatch(s -> s.name().equals("推理服务"));       // 成员看不到，也不能自己提交

        long trainings = submit("先来的训练").id();
        ClaimedTask first = workers.claim(w1, 1, 0);
        assertThat(first.command()).contains(String.valueOf(model.port()));                // 后来的，但先跑
        assertThat(first.taskId()).isNotEqualTo(trainings);
        assertThat(predictor.using()).isEmpty();
        scaler.refresh();
        assertThat(predictor.using()).containsExactly(model.url());

        metrics.waited(800_000_000);
        scaler.tick();
        assertThat(active()).hasSize(2);
        metrics.waited(800_000_000);
        scaler.tick();
        assertThat(active()).hasSize(2);                                    // 最多两份
        ClaimedTask second = workers.claim(w1, 1, 0);
        scaler.refresh();
        assertThat(predictor.using()).containsExactly(model.url());         // 第二份还没加载完，先不用

        scaler.tick();
        assertThat(active()).hasSize(2);                                    // 刚闲下来，先不减
        fiveMinutesLater(2);
        scaler.tick();
        assertThat(active()).hasSize(1);
        assertThat(count("task WHERE id = ? AND cancel_requested = 1", second.taskId())).isEqualTo(1);     // 退的是后开的那份
        labeling(false);
        scaler.tick();
        assertThat(active()).hasSize(1);
        fiveMinutesLater(1);
        scaler.tick();
        assertThat(active()).isEmpty();
        scaler.refresh();
        assertThat(predictor.using()).isEmpty();                            // 已经要求停的，马上不再用
    }

    @Test
    void crashedReplicaIsOpenedAgainButNotOverAndOver() {
        labeling(true);
        scaler.tick();
        ClaimedTask t = workers.claim(w1, 1, 0);
        scaler.refresh();
        finish(w1, t.taskId(), t.attempt(), 1, "ImportError: 环境坏了");
        messagesHandled();
        assertThat(status(t.taskId())).isEqualTo(Task.FAILED);
        scaler.refresh();
        assertThat(predictor.using()).isEmpty();
        scaler.tick();
        assertThat(active()).allMatch(a -> !a.get("port").equals(String.valueOf(model.port())));      // 一分钟内不在这个端口上再试
        jdbc.update("UPDATE task SET finished_at = NOW(3) - INTERVAL 2 MINUTE WHERE id = ?", t.taskId());
        jdbc.update("UPDATE task SET status = 'CANCELLED' WHERE status = 'WAITING'");
        scaler.tick();
        assertThat(active()).hasSize(1).allMatch(a -> a.get("port").equals(String.valueOf(model.port())));
    }

    @Test
    void twoPlatformsAddingAtTheSameTimeAddOnlyOne() throws Exception {
        long script = scripts.findByName("推理服务").id();
        scaler.scale(script, 1);                                            // 先建好账号
        for (int round = 0; round < 5; round++) {
            jdbc.update("UPDATE task SET status = 'CANCELLED'");
            together(6, () -> {
                scaler.scale(script, 1);
                return true;
            });
            assertThat(active()).hasSize(1);
        }
    }
}
