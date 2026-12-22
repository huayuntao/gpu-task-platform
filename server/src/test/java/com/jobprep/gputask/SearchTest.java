package com.jobprep.gputask;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.batch.Batch;
import com.jobprep.gputask.batch.BatchService;
import com.jobprep.gputask.batch.BatchService.Result;
import com.jobprep.gputask.common.TaskSettings;
import com.jobprep.gputask.search.SearchFiller;
import com.jobprep.gputask.search.SearchService;
import com.jobprep.gputask.search.SearchService.SubmitRequest;
import com.jobprep.gputask.search.Suggester;
import com.jobprep.gputask.search.Suggester.Group;
import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.task.TaskMapper.Expired;
import com.jobprep.gputask.worker.LeaseReaper;
import com.jobprep.gputask.worker.WorkerService.Action;
import com.jobprep.gputask.worker.WorkerService.ClaimedTask;
import com.jobprep.gputask.worker.WorkerService.FinishRequest;
import com.jobprep.gputask.worker.WorkerService.RenewResult;
import com.jobprep.gputask.worker.WorkerService.RunningTask;
import com.jobprep.gputask.worker.WorkerService.Step;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

/** 自动搜索：边跑边加任务、提前停止、取消。推荐参数的脚本用假的代替，它自己的测试在 search/tests。 */
class SearchTest extends DbTest {

    @Autowired SearchService searches;
    @Autowired BatchService batches;
    @Autowired SearchFiller filler;
    @Autowired LeaseReaper reaper;
    @Autowired ObjectMapper om;
    @Autowired TaskSettings settings;

    @MockitoBean Suggester suggester;

    final AtomicInteger next = new AtomicInteger(10);

    @BeforeEach
    void fakeSuggester() {
        quota(alice, 4);
        alice = new com.jobprep.gputask.auth.Caller(alice.id(), alice.name(), false, 4);
        doAnswer(call -> {
            List<Group> out = new ArrayList<>();
            for (int i = 0; i < call.<JsonNode>getArgument(0).get("count").asInt(); i++) {
                out.add(group(null));
            }
            return out;
        }).when(suggester).suggest(any());
    }

    Group group(String skipped) {
        return new Group(om.createObjectNode().put("epochs", next.getAndIncrement()), skipped);
    }

    SubmitRequest request(String no, int trials, int parallel, Integer pruneTrials, Integer pruneSteps) {
        return new SubmitRequest(no, script, Map.of("epochs", 5), 1, Map.of("epochs", Map.of("min", 1, "max", 50)), "psnr",
                trials, parallel, 0.5, 1.2, pruneTrials, pruneSteps);
    }

    long start(int trials, int parallel, Integer pruneTrials, Integer pruneSteps) throws Exception {
        return searches.submit(alice, request("s1", trials, parallel, pruneTrials, pruneSteps)).id();
    }

    ClaimedTask claim() {
        return workers.claim(w1, 4, 0);
    }

    void done(ClaimedTask t, double psnr) throws Exception {
        workers.finish(w1.id(), new FinishRequest(t.taskId(), t.attempt(), 0, "", om.readTree("{\"psnr\": " + psnr + "}"), null, null, null));
    }

    void fail(ClaimedTask t) {
        finish(w1, t.taskId(), t.attempt(), 1, "ZeroDivisionError: division by zero");
        await().atMost(Duration.ofSeconds(10)).until(() -> count("task_attempt WHERE task_id = ? AND fail_reason IS NOT NULL", t.taskId()) == 1);
    }

    /** 上报第 1 轮到第 values.length 轮。 */
    RenewResult report(ClaimedTask t, double... values) {
        List<Step> steps = new ArrayList<>();
        for (int i = 0; i < values.length; i++) {
            steps.add(new Step(i + 1, om.createObjectNode().put("psnr", values[i])));
        }
        return workers.renew(w1.id(), new RunningTask(t.taskId(), t.attempt(), "", steps));
    }

    int active(long id) {
        return count("task WHERE batch_id = ? AND status IN ('WAITING', 'RUNNING')", id);
    }

    String search(long id, String column) {
        return jdbc.queryForObject("SELECT " + column + " FROM search WHERE batch_id = ?", String.class, id);
    }

    List<String> notices(long id) {
        return jdbc.queryForList("SELECT text FROM notification WHERE batch_id = ?", String.class, id);
    }

    // ---------- 加新任务 ----------

    @Test
    void addsTasksAsOthersFinishAndNotifiesOnceAtTheEnd() throws Exception {
        long id = start(5, 2, null, null);
        assertThat(count("task WHERE batch_id = ?", id)).isEqualTo(1);          // 第一组是基准，提交时就有
        for (int finished = 0; finished < 5; finished++) {
            filler.tick();
            filler.tick();
            assertThat(active(id)).isEqualTo(Math.min(2, 5 - finished));        // 有空位就补，补满为止，也不超过总数
            done(claim(), 30 + finished % 3);
            messagesHandled();
            assertThat(notices(id)).isEmpty();                                  // 中途任务都结束了也不算整批结束
        }
        filler.tick();
        filler.tick();
        assertThat(search(id, "status")).isEqualTo("DONE");
        assertThat(notices(id)).singleElement().asString().contains("跑完 5 组").contains("psnr = 32.0");
        assertThat(count("task WHERE batch_id = ?", id)).isEqualTo(5);

        ArgumentCaptor<JsonNode> sent = ArgumentCaptor.forClass(JsonNode.class);
        verify(suggester, atLeastOnce()).suggest(sent.capture());
        JsonNode last = sent.getValue();                                        // 已有的结果要告诉 Optuna
        assertThat(last.get("goal").asText()).isEqualTo("max");
        assertThat(last.get("estimate").get(0).asText()).isEqualTo("cost");
        assertThat(last.get("history").get(0).get("status").asText()).isEqualTo("SUCCESS");
        assertThat(last.get("history").get(0).get("value").asDouble()).isEqualTo(30.0);
        assertThat(last.get("history").get(0).get("params").get("epochs").asInt()).isEqualTo(5);
    }

    /** 两份平台同时算好了下一组，也只能加还缺的那几组。 */
    @Test
    void neverAddsMoreThanTheLimit() throws Exception {
        doAnswer(call -> {
            Thread.sleep(200);                                                  // 让大家都在加任务之前算好
            return List.of(group(null), group(null), group(null));
        }).when(suggester).suggest(any());
        long id = start(20, 3, null, null);
        together(8, () -> {
            filler.advance(id);
            return null;
        });
        assertThat(active(id)).isEqualTo(3);
        // 刚失败、还没判断原因的可能会自动重试，它的位置不能让给别人
        ClaimedTask t = claim();
        jdbc.update("UPDATE task SET status = 'FAILED' WHERE id = ?", t.taskId());
        filler.advance(id);
        assertThat(active(id)).isEqualTo(2);
        jdbc.update("UPDATE task_attempt SET fail_reason = 'CODE_ERROR' WHERE task_id = ?", t.taskId());
        filler.advance(id);
        assertThat(active(id)).isEqualTo(3);
    }

    @Test
    void cancelWhileAddingLeavesNothingBehind() throws Exception {
        for (int round = 0; round < 10; round++) {
            int delay = round * 5;
            doAnswer(call -> {
                Thread.sleep(20);
                return List.of(group(null), group(null), group(null));
            }).when(suggester).suggest(any());
            long id = searches.submit(alice, request("s" + round, 20, 4, null, null)).id();
            together(List.of(() -> {
                filler.advance(id);
                return null;
            }, () -> {
                Thread.sleep(delay);
                batches.cancel(alice, id);
                return null;
            }));
            filler.tick();
            assertThat(active(id)).isZero();
            assertThat(search(id, "status")).isEqualTo("CANCELLED");
        }
    }

    @Test
    void skippedOnesAreRecordedButDoNotCount() throws Exception {
        doAnswer(call -> List.of(group("params_k 是基准的 3.00 倍，超出范围"), group(null))).when(suggester).suggest(any());
        long id = start(3, 2, null, null);
        filler.tick();
        assertThat(active(id)).isEqualTo(2);
        assertThat(count("task WHERE batch_id = ? AND status = 'SKIPPED' AND note LIKE '%3.00 倍%'", id)).isEqualTo(1);
        done(claim(), 30);
        filler.tick();
        done(claim(), 31);
        done(claim(), 29);
        filler.tick();
        Batch b = batches.detail(alice, id).batch();
        assertThat(List.of(b.success(), b.skipped(), b.searchStatus())).containsExactly(3, 2, "DONE");
    }

    @Test
    void endsEarlyWhenNothingNewIsLeft() throws Exception {
        doAnswer(call -> List.of(group("params_k 是基准的 3.00 倍，超出范围"))).when(suggester).suggest(any());
        long id = start(20, 2, null, null);
        filler.tick();
        assertThat(search(id, "status")).isEqualTo("RUNNING");                  // 基准还在跑，等它结束
        done(claim(), 30);
        filler.tick();
        assertThat(search(id, "status")).isEqualTo("DONE");
        assertThat(search(id, "note")).contains("找不到新的组合");
    }

    @Test
    void oneFailureGoesOnButAllFailuresStop() throws Exception {
        long id = start(20, 1, null, null);
        for (int i = 0; i < 5; i++) {
            assertThat(active(id)).isEqualTo(1);
            fail(claim());
            filler.tick();
        }
        assertThat(active(id)).isZero();
        filler.tick();
        assertThat(search(id, "note")).contains("前 5 组全部失败");
        assertThat(notices(id)).singleElement().asString().contains("没有一组成功");
    }

    @Test
    void suggesterErrorIsShownAndRetried() throws Exception {
        long id = start(5, 2, null, null);
        doThrow(new IllegalStateException("没装 Optuna")).doAnswer(call -> List.of(group(null))).when(suggester).suggest(any());
        filler.tick();
        assertThat(search(id, "note")).contains("平台会自动再试");
        filler.tick();                                                          // 30 秒内不会反复去试
        assertThat(active(id)).isEqualTo(1);
        jdbc.update("UPDATE search SET busy_until = NOW(3)");
        filler.tick();
        assertThat(active(id)).isEqualTo(2);
        assertThat(search(id, "note")).isNull();
    }

    // ---------- 提前停止 ----------

    /** 跑完三组：第 3 轮分别是 28、29、30，中位数 29。 */
    long threeFinished(int pruneSteps) throws Exception {
        long id = start(10, 4, 3, pruneSteps);
        filler.tick();
        for (double v : new double[] {28, 30, 29}) {
            ClaimedTask t = claim();
            report(t, v - 2, v - 1, v);
            done(t, v);
        }
        filler.tick();
        return id;
    }

    @Test
    void laggingTaskIsStoppedEarly() throws Exception {
        long id = threeFinished(3);
        ClaimedTask slow = claim();
        ClaimedTask good = claim();
        assertThat(report(slow, 20, 21).action()).isEqualTo(Action.CONTINUE);   // 还没跑满 3 轮，先不判断
        assertThat(report(slow, 20, 21, 28.9).action()).isEqualTo(Action.CANCEL);
        assertThat(report(good, 20, 29.1, 22).action()).isEqualTo(Action.CONTINUE);     // 看的是到现在为止的最好成绩
        finish(w1, slow.taskId(), 1, -15, "");
        assertThat(status(slow.taskId())).isEqualTo(Task.PRUNED);
        Result r = batches.detail(alice, id).results().stream().filter(x -> x.taskId() == slow.taskId()).findFirst().get();
        assertThat(r.note()).contains("第 3 轮").contains("28.9").contains("29");
        assertThat(r.curve()).hasSize(3);
        assertThat(r.curve().get(2)).containsExactly(3, 28.9);
        filler.tick();
        ArgumentCaptor<JsonNode> sent = ArgumentCaptor.forClass(JsonNode.class);
        verify(suggester, atLeastOnce()).suggest(sent.capture());
        assertThat(sent.getValue().get("history")).anySatisfy(h -> {            // 停在哪一轮、当时多少，也告诉 Optuna
            assertThat(h.get("status").asText()).isEqualTo("PRUNED");
            assertThat(h.get("step").asInt()).isEqualTo(3);
            assertThat(h.get("stepValue").asDouble()).isEqualTo(28.9);
        });
    }

    @Test
    void finishedResultWinsOverEarlyStop() throws Exception {
        threeFinished(3);
        ClaimedTask a = claim();
        ClaimedTask b = claim();
        ClaimedTask c = claim();
        for (ClaimedTask t : List.of(a, b, c)) {
            assertThat(report(t, 20, 21, 22).action()).isEqualTo(Action.CANCEL);
        }
        done(a, 22);                                                            // 停止的要求还没送到，它已经跑完了
        assertThat(status(a.taskId())).isEqualTo(Task.SUCCESS);
        assertThat(count("task WHERE id = ? AND note IS NOT NULL", a.taskId())).isZero();
        tasks.cancel(alice, b.taskId());                                        // 用户也点了取消，以用户为准
        finish(w1, b.taskId(), 1, -15, "");
        assertThat(status(b.taskId())).isEqualTo(Task.CANCELLED);
        jdbc.update("UPDATE task SET lease_until = NOW(3) - INTERVAL 1 SECOND WHERE id = ?", c.taskId());
        reaper.reclaim(new Expired(c.taskId(), 1));                             // 执行机失联，本来就要停的不用再排队
        assertThat(status(c.taskId())).isEqualTo(Task.PRUNED);
    }

    @Test
    void stepsCanBeSentAgainAndNeverBreakTheLease() throws Exception {
        long id = start(5, 2, null, null);
        ClaimedTask t = claim();
        assertThat(report(t, 20, 21).savedStep()).isEqualTo(2);
        assertThat(report(t, 20, 21, 22).savedStep()).isEqualTo(3);             // 网络超时后整份重发
        assertThat(count("task_point WHERE task_id = ?", t.taskId())).isEqualTo(3);
        RenewResult bad = workers.renew(w1.id(), new RunningTask(t.taskId(), 1, "", Arrays.asList((Step) null)));
        assertThat(bad).isEqualTo(new RenewResult(t.taskId(), 1, Action.CONTINUE, null, null));   // 存不进去也照样续租
        jdbc.update("UPDATE task SET attempt = 2 WHERE id = ?", t.taskId());    // 任务已经换人执行，旧的不收
        assertThat(report(t, 99)).isEqualTo(new RenewResult(t.taskId(), 1, Action.STOP, null, null));
        assertThat(batches.detail(alice, id).results().get(0).curve().get(0)).containsExactly(1, 20);
    }

    // ---------- 提交 ----------

    @Test
    void badSettingsAreRejected() throws Exception {
        Map<String, Object> ok = Map.of("epochs", Map.of("min", 1, "max", 50));
        record Bad(Map<String, Object> space, String metric, int trials, int parallel, Double max, Integer pruneSteps, String why) {
        }
        for (Bad b : List.of(new Bad(Map.of(), "psnr", 5, 1, 1.2, 3, "至少选一个"),
                new Bad(Map.of("nope", Map.of("min", 1, "max", 2)), "psnr", 5, 1, 1.2, 3, "没有参数"),
                new Bad(Map.of("epochs", Map.of("min", 1, "max", 51)), "psnr", 5, 1, 1.2, 3, "搜索范围"),
                new Bad(Map.of("epochs", Map.of("min", 9)), "psnr", 5, 1, 1.2, 3, "搜索范围"),
                new Bad(Map.of("epochs", "x"), "psnr", 5, 1, 1.2, 3, "搜索范围"),
                new Bad(Map.of("epochs", Map.of("min", 6, "max", 9)), "psnr", 5, 1, 1.2, 3, "基准值"),
                new Bad(Map.of("mode", Map.of("values", List.of("normal"))), "psnr", 5, 1, 1.2, 3, "至少要选两个"),
                new Bad(ok, "nope", 5, 1, 1.2, 3, "指标"), new Bad(ok, "psnr", 1, 1, 1.2, 3, "2 到 100"),
                new Bad(ok, "psnr", 5, 5, 1.2, 3, "最多能用"), new Bad(ok, "psnr", 5, 1, 0.9, 3, "基准本身"),
                new Bad(ok, "psnr", 5, 1, 1.2, null, "提前停止"))) {
            assertThatThrownBy(() -> searches.submit(alice, new SubmitRequest("x", script, Map.of("epochs", 5), 1, b.space(),
                    b.metric(), b.trials(), b.parallel(), null, b.max(), 3, b.pruneSteps()))).hasMessageContaining(b.why());
        }
        assertThat(count("task")).isZero();
    }

    @Test
    void sameSubmitNoStartsOneSearch() throws Exception {
        List<Batch> all = together(8, () -> searches.submit(alice, request("s1", 5, 2, 3, 3)));
        assertThat(all).extracting(Batch::id).containsOnly(all.get(0).id());
        assertThat(count("search")).isEqualTo(1);
        assertThat(count("task")).isEqualTo(1);
        assertThatThrownBy(() -> searches.submit(alice, request("s1", 6, 2, 3, 3))).hasMessageContaining("已经用过");
    }

    /** 真的起一次子进程：scripts/serve.sh test 会把 SUGGEST_COMMAND 指向装了 Optuna 的 Python。 */
    @Test
    void realSuggesterProcess() throws Exception {
        JsonNode request = om.readTree("""
                {"baseline": {"epochs": 5}, "space": {"epochs": {"min": 1, "max": 50, "int": true, "log": false}}, "goal": "max",
                 "count": 2, "seed": 1, "estimate": null, "minRatio": null, "maxRatio": null, "history": []}""");
        List<Group> groups = new Suggester(om, settings).suggest(request);
        assertThat(groups).hasSize(2).allSatisfy(g -> assertThat(g.params().get("epochs").asInt()).isBetween(1, 50));
        TaskSettings broken = new TaskSettings(30, 3, 0, 30, "fair", List.of("python3", "-c", "raise SystemExit(3)"), true, 60, 60, 300);
        assertThatThrownBy(() -> new Suggester(om, broken).suggest(request)).hasMessageContaining("推荐参数失败");
    }
}
