package com.jobprep.gputask;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.stream.IntStream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.batch.Batch;
import com.jobprep.gputask.batch.BatchService;
import com.jobprep.gputask.batch.BatchService.Result;
import com.jobprep.gputask.batch.BatchService.SubmitRequest;
import com.jobprep.gputask.batch.Ranking;
import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.worker.WorkerService.ClaimedTask;
import com.jobprep.gputask.worker.WorkerService.FinishRequest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** 一批任务：展开参数、整批提交、排名、取消、重跑失败的、整批通知。 */
class BatchTest extends DbTest {

    @Autowired BatchService batches;
    @Autowired ObjectMapper om;

    Batch submitBatch(String no, Object epochs, Object mode) {
        return batches.submit(alice, new SubmitRequest(no, script, Map.of("epochs", epochs, "mode", mode), 1));
    }

    /** 领一个任务并交结果，返回任务编号。 */
    long runOne(int exitCode, String log, String metrics) throws Exception {
        ClaimedTask t = workers.claim(w1, 4, 0);
        JsonNode m = metrics == null ? null : om.readTree(metrics);
        workers.finish(w1.id(), new FinishRequest(t.taskId(), t.attempt(), exitCode, log, m, null, null, null));
        return t.taskId();
    }

    List<String> batchNotices(long id) {
        return jdbc.queryForList("SELECT text FROM notification WHERE batch_id = ? ORDER BY id", String.class, id);
    }

    @Test
    void arraysExpandIntoEveryCombination() {
        Batch b = submitBatch("b1", List.of(1, 2, 3, 3), List.of("normal", "oom"));
        assertThat(b.total()).isEqualTo(6);                             // 重复的 3 只算一次
        assertThat(batches.detail(alice, b.id()).results()).extracting(Result::params)
                .doesNotHaveDuplicates().anyMatch(p -> p.contains("3") && p.contains("oom"));
        assertThat(count("task WHERE batch_id = ? AND status = 'WAITING' AND user_id = ?", b.id(), alice.id())).isEqualTo(6);
    }

    @Test
    void oneBadValueRejectsTheWholeBatch() {
        assertThatThrownBy(() -> submitBatch("b1", List.of(1, 99), "normal")).isInstanceOf(ApiException.class);
        assertThatThrownBy(() -> submitBatch("b2", List.of(), "normal")).hasMessageContaining("至少要有一个值");
        List<Integer> many = IntStream.rangeClosed(1, 50).boxed().toList();
        assertThatThrownBy(() -> submitBatch("b3", many, List.of("normal", "oom", "normal"))).hasMessageContaining("最多");
        assertThat(count("task")).isZero();
        assertThat(count("task_batch")).isZero();
    }

    @Test
    void sameSubmitNoCreatesOneBatch() throws Exception {
        List<Batch> all = together(8, () -> submitBatch("b1", List.of(1, 2, 3), "normal"));
        assertThat(all).extracting(Batch::id).containsOnly(all.get(0).id());
        assertThat(count("task")).isEqualTo(3);
        assertThatThrownBy(() -> submitBatch("b1", List.of(1, 2), "normal")).hasMessageContaining("已经用过");
    }

    @Test
    void othersCannotSeeOrTouchIt() {
        long id = submitBatch("b1", List.of(1, 2), "normal").id();
        assertThatThrownBy(() -> batches.detail(bob, id)).hasMessageContaining("不存在");
        assertThatThrownBy(() -> batches.cancel(bob, id)).hasMessageContaining("不存在");
        assertThatThrownBy(() -> batches.retryFailed(bob, id)).hasMessageContaining("不存在");
        assertThat(batches.list(bob)).isEmpty();
        assertThat(batches.list(admin)).extracting(Batch::id).containsExactly(id);
    }

    /** 一批里有的失败了，成功的照样有结果和名次；只重跑失败的；两轮各通知一次。 */
    @Test
    void oneFailureDoesNotHideTheOthers() throws Exception {
        quota(alice, 4);
        long id = submitBatch("b1", List.of(1, 2, 3), "normal").id();
        long good = runOne(0, "", "{\"psnr\": 31.5, \"ms\": 2, \"note\": \"x\"}");
        long bad = runOne(1, "torch.OutOfMemoryError: CUDA out of memory", "{\"psnr\": 99, \"ms\": 1}");
        List<Result> early = batches.detail(alice, id).results();       // 第 3 个还没跑，已经能看到结果
        assertThat(early).filteredOn(r -> r.taskId() == good).singleElement()
                .satisfies(r -> assertThat(r.metrics()).isEqualTo(Map.of("psnr", 31.5, "ms", 2.0)))
                .satisfies(r -> assertThat(r.ranks().sum()).isEqualTo(2));
        assertThat(early).filteredOn(r -> r.taskId() == bad).singleElement()
                .satisfies(r -> assertThat(r.ranks()).isNull());        // 失败的任务不参加排名
        long last = runOne(0, "", "{\"psnr\": 30.0, \"ms\": 1}");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(batchNotices(id)).singleElement().asString()
                .contains("共 3 个，成功 2，失败 1"));
        assertThat(batches.detail(alice, id).results()).filteredOn(r -> r.taskId() == bad).singleElement()
                .satisfies(r -> assertThat(r.failReason()).isEqualTo("GPU_OOM"));

        batches.retryFailed(alice, id);
        assertThat(List.of(status(good), status(bad), status(last))).containsExactly(Task.SUCCESS, Task.WAITING, Task.SUCCESS);
        assertThat(runOne(0, "", "{\"psnr\": 29.0, \"ms\": 3}")).isEqualTo(bad);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(batchNotices(id)).hasSize(2)
                .last().asString().contains("共 3 个，成功 3，失败 0"));
        assertThatThrownBy(() -> batches.retryFailed(alice, id)).hasMessageContaining("没有失败的任务");
        assertThat(count("notification")).isEqualTo(2);                 // 没有逐个任务的通知
    }

    @Test
    void finishingTogetherNotifiesOnce() throws Exception {
        quota(alice, 100);
        long id = submitBatch("b1", IntStream.rangeClosed(1, 16).boxed().toList(), "normal").id();
        List<Callable<Object>> finishes = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            ClaimedTask t = workers.claim(w1, 4, 0);
            finishes.add(() -> {
                finish(w1, t.taskId(), 1, 0, "");
                return null;
            });
        }
        together(finishes);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(batchNotices(id)).hasSize(1));
        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(3)).until(() -> batchNotices(id).size() == 1);
    }

    /** 网络错误会自动重试，这时整批还没结束，不能提前通知。 */
    @Test
    void waitsForAutomaticRetries() throws Exception {
        quota(alice, 4);
        long id = submitBatch("b1", List.of(1, 2), "normal").id();
        long flaky = runOne(1, "requests.exceptions.ConnectionError: Connection reset by peer", null);
        runOne(0, "", null);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(status(flaky)).isEqualTo(Task.WAITING));
        messagesHandled();
        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(3)).until(() -> batchNotices(id).isEmpty());
        jdbc.update("UPDATE task SET next_run_at = NOW(3) WHERE id = ?", flaky);
        runOne(0, "", null);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(batchNotices(id)).singleElement().asString()
                .contains("成功 2，失败 0"));
    }

    /** 一边领取一边取消整批：不能死锁，也不能有漏掉的。 */
    @Test
    void cancelWhileWorkersAreClaiming() throws Exception {
        quota(alice, 1000);
        for (int round = 0; round < 10; round++) {
            long id = submitBatch("b" + round, IntStream.rangeClosed(1, 50).boxed().toList(), "normal").id();
            List<Callable<Object>> actions = new ArrayList<>();
            for (int i = 0; i < 7; i++) {
                actions.add(() -> {
                    for (int n = 0; n < 5; n++) {
                        workers.claim(w1, 4, 0);
                    }
                    return null;
                });
            }
            actions.add(() -> {
                batches.cancel(alice, id);
                return null;
            });
            together(actions);
            assertThat(count("task WHERE batch_id = ? AND status = 'WAITING'", id)).isZero();
            assertThat(count("task WHERE batch_id = ? AND status = 'RUNNING' AND cancel_requested = 0", id)).isZero();
            jdbc.update("UPDATE task SET status = 'CANCELLED'");
        }
    }

    @Test
    void rankingAddsUpPlacesAndSkipsIncompleteOnes() {
        Map<Long, Map<String, Double>> metrics = Map.of(
                1L, Map.of("psnr", 31.0, "ms", 5.0),
                2L, Map.of("psnr", 30.0, "ms", 1.0),
                3L, Map.of("psnr", 31.0, "ms", 3.0),
                4L, Map.of("psnr", 40.0));                              // 没有耗时，参加排名的话名次和反而最小
        Map<Long, Ranking.Ranks> r = Ranking.of(metrics, Map.of("psnr", "max", "ms", "min"));
        assertThat(r).containsOnlyKeys(1L, 2L, 3L);
        assertThat(r.get(1L)).isEqualTo(new Ranking.Ranks(Map.of("psnr", 1, "ms", 3), 4));
        assertThat(r.get(2L)).isEqualTo(new Ranking.Ranks(Map.of("psnr", 3, "ms", 1), 4));
        assertThat(r.get(3L)).isEqualTo(new Ranking.Ranks(Map.of("psnr", 1, "ms", 2), 3));
        assertThat(Ranking.of(metrics, Map.of())).isEmpty();
    }
}
