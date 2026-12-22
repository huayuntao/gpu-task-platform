package com.jobprep.gputask;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.task.TaskMapper.Expired;
import com.jobprep.gputask.task.TaskService.SubmitRequest;
import com.jobprep.gputask.worker.LeaseReaper;
import com.jobprep.gputask.worker.Preemptor;
import com.jobprep.gputask.worker.WorkerService.Action;
import com.jobprep.gputask.worker.WorkerService.ClaimedTask;
import com.jobprep.gputask.worker.WorkerService.RenewResult;
import com.jobprep.gputask.worker.WorkerService.RunningTask;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** 借空卡：超出限额的人先用空着的卡，限额内的人要用时收回，被收回的任务回到原来的机器接着训练。 */
class BorrowTest extends DbTest {

    @Autowired Preemptor preemptor;
    @Autowired LeaseReaper reaper;

    long resumable;

    @BeforeEach
    void resumableScript() {
        scripts.register("ckpt", "", "[\"python\", \"sr_demo.py\"]", "{}", "{}", null, true, 1800, true);
        resumable = scripts.findByName("ckpt").id();
        jdbc.update("UPDATE worker SET enabled = 0 WHERE id = ?", w2.id());      // 只有 w1 一台，4 张卡
        jdbc.update("UPDATE worker SET last_seen_at = NOW(3)");
    }

    long submitResumable(String no, int gpu) {
        return tasks.submit(bob, new SubmitRequest(no, resumable, Map.of(), gpu, 0)).id();
    }

    /** bob 限额 1 张：先领 1 个限额内的，再借 3 张，把 w1 占满。返回按开始时间排好的任务编号。 */
    List<Long> bobFillsW1() {
        List<Long> ids = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            long id = submitResumable("b" + i, 1);
            assertThat(workers.claim(w1, 4 - i, 0).taskId()).isEqualTo(id);
            jdbc.update("UPDATE task SET started_at = NOW(3) - INTERVAL ? MINUTE WHERE id = ?", 10 - i, id);
            ids.add(id);
        }
        return ids;
    }

    long aliceWaitsForTwo() {
        long id = submit(alice, "a", 2).id();
        assertThat(workers.claim(w1, 0, 0)).isNull();
        jdbc.update("UPDATE task SET queued_at = NOW(3) - INTERVAL 2 MINUTE WHERE id = ?", id);
        return id;
    }

    RenewResult renew(long id, int attempt) {
        return workers.renew(w1.id(), new RunningTask(id, attempt, "", null));
    }

    List<Long> preempting() {
        return jdbc.queryForList("SELECT id FROM task WHERE preempt_at IS NOT NULL ORDER BY id", Long.class);
    }

    @Test
    void onlyResumableTasksBorrowAndOnlyWhenNobodyWithinTheLimitCanUseTheCard() {
        long inLimit = submitResumable("b0", 1);
        long plain = submit(bob, "plain", 1).id();                            // 不能接着训练的脚本
        long borrower = submitResumable("b1", 1);
        assertThat(workers.claim(w1, 4, 0).taskId()).isEqualTo(inLimit);
        long alices = submit(alice, "a", 1).id();
        assertThat(workers.claim(w1, 3, 0).taskId()).isEqualTo(alices);       // 限额内的先领，哪怕提交得晚
        assertThat(workers.claim(w1, 2, 0).taskId()).isEqualTo(borrower);     // 没人要了，才借给 bob
        assertThat(workers.claim(w1, 1, 0)).isNull();                         // 不能接着训练的不借
        assertThat(status(plain)).isEqualTo(Task.WAITING);
    }

    @Test
    void onlyResumableScriptsMaySubmitMoreThanTheLimit() {
        assertThat(submitResumable("two", 2)).isPositive();                  // 限额 1，超出的 1 张只能借
        assertThatThrownBy(() -> submitResumable("five", 5)).hasMessageContaining("最多 4 张卡");          // 最大的机器只有 4 张
        assertThatThrownBy(() -> submit(bob, "plain", 2)).hasMessageContaining("你最多能用 1 张卡");     // 不能接着训练的不能借
    }

    @Test
    void borrowedCardsComeBackAndTheTaskResumesOnTheSameMachine() {
        List<Long> bobs = bobFillsW1();
        long alices = aliceWaitsForTwo();
        preemptor.tick();
        assertThat(preempting()).containsExactly(bobs.get(2), bobs.get(3));    // 最晚开始的两个；限额内的那个不动
        preemptor.tick();
        assertThat(preempting()).hasSize(2);                                  // 上一轮没收完，不再收

        assertThat(renew(bobs.get(3), 1)).extracting(RenewResult::action, RenewResult::graceSeconds).containsExactly(Action.PREEMPT, 60);
        assertThat(renew(bobs.get(0), 1).action()).isEqualTo(Action.CONTINUE);
        finish(w1, bobs.get(2), 1, -15, "收到 SIGTERM");
        finish(w1, bobs.get(3), 1, -15, "收到 SIGTERM");
        finish(w1, bobs.get(3), 1, -15, "收到 SIGTERM");                       // 重发也没关系
        assertThat(status(bobs.get(3))).isEqualTo(Task.WAITING);
        assertThat(jdbc.queryForMap("SELECT preempted, resume_worker_id, worker_id, auto_retries FROM task WHERE id = ?", bobs.get(3)))
                .containsEntry("preempted", 1).containsEntry("resume_worker_id", w1.id()).containsEntry("worker_id", null)
                .containsEntry("auto_retries", 0);
        assertThat(jdbc.queryForObject("SELECT fail_reason FROM task_attempt WHERE task_id = ?", String.class, bobs.get(3))).isEqualTo("PREEMPTED");
        assertThat(count("outbox")).isZero();                                 // 任务没结束，不发通知

        assertThat(workers.claim(w1, 2, 0).taskId()).isEqualTo(alices);       // 腾出来的卡给 alice
        jdbc.update("UPDATE worker SET enabled = 1, last_seen_at = NOW(3) WHERE id = ?", w2.id());
        assertThat(workers.claim(w2, 4, 0)).isNull();                         // 检查点在 w1，别的机器先不领
        finish(w1, alices, 1, 0, "done");
        ClaimedTask back = workers.claim(w1, 2, 0);
        assertThat(back.taskId()).isEqualTo(bobs.get(2));
        assertThat(back.attempt()).isEqualTo(2);
        jdbc.update("UPDATE task SET resume_until = NOW(3) - INTERVAL 1 SECOND WHERE id = ?", bobs.get(3));
        assertThat(workers.claim(w2, 4, 0).taskId()).isEqualTo(bobs.get(3));  // 等太久了，换机器从头跑也比一直等好
    }

    @Test
    void theHighestPriorityTakesTheCardBackWithoutWaiting() {
        List<Long> bobs = bobFillsW1();
        tasks.submit(admin, request("8", Map.of(), 1, 8));
        preemptor.tick();
        assertThat(preempting()).isEmpty();                                   // 刚提交，别的都要先等一分钟
        long urgent = tasks.submit(admin, request("9", Map.of(), 1, 9)).id();
        preemptor.tick();
        assertThat(preempting()).containsExactly(bobs.get(3));
        finish(w1, bobs.get(3), 1, -15, "收到 SIGTERM");
        assertThat(workers.claim(w1, 1, 0).taskId()).isEqualTo(urgent);
    }

    @Test
    void finishingOrCancellingWhileBeingPreemptedKeepsWhatHappened() {
        List<Long> bobs = bobFillsW1();
        aliceWaitsForTwo();
        preemptor.tick();
        finish(w1, bobs.get(3), 1, 0, "刚好跑完");
        tasks.cancel(bob, bobs.get(2));
        finish(w1, bobs.get(2), 1, -15, "");
        assertThat(status(bobs.get(3))).isEqualTo(Task.SUCCESS);
        assertThat(status(bobs.get(2))).isEqualTo(Task.CANCELLED);
    }

    @Test
    void workerThatDoesNotStopInTimeLosesItsLease() {
        List<Long> bobs = bobFillsW1();
        aliceWaitsForTwo();
        preemptor.tick();
        jdbc.update("UPDATE task SET preempt_at = NOW(3) - INTERVAL 71 SECOND WHERE id = ?", bobs.get(3));   // 宽限 60 秒 + 10 秒
        assertThat(renew(bobs.get(2), 1).action()).isEqualTo(Action.PREEMPT);
        assertThat(renew(bobs.get(3), 1).action()).isEqualTo(Action.STOP);
        jdbc.update("UPDATE task SET lease_until = NOW(3) - INTERVAL 1 SECOND WHERE id = ?", bobs.get(3));
        reaper.reclaim(new Expired(bobs.get(3), 1));
        assertThat(jdbc.queryForMap("SELECT status, preempted, auto_retries, resume_worker_id FROM task WHERE id = ?", bobs.get(3)))
                .containsEntry("status", Task.WAITING).containsEntry("preempted", 1).containsEntry("auto_retries", 0)
                .containsEntry("resume_worker_id", w1.id());
        assertThat(jdbc.queryForObject("SELECT fail_reason FROM task_attempt WHERE task_id = ?", String.class, bobs.get(3))).isEqualTo("PREEMPTED");
    }

    @Test
    void nothingIsTakenBackWhenItWouldNotHelpOrIsNotNeeded() {
        bobFillsW1();
        long big = submit(admin, "big", 4).id();                              // admin 限额 4，但 w1 上只有 3 张是借的
        jdbc.update("UPDATE task SET queued_at = NOW(3) - INTERVAL 2 MINUTE WHERE id = ?", big);
        preemptor.tick();
        assertThat(preempting()).isEmpty();
        jdbc.update("UPDATE task SET status = 'CANCELLED' WHERE id = ?", big);
        long alices = submit(alice, "a", 2).id();                             // 刚提交，还没等够
        preemptor.tick();
        assertThat(preempting()).isEmpty();
        assertThat(status(alices)).isEqualTo(Task.WAITING);
    }

    @Test
    void aTaskThatCannotGetEnoughCardsDoesNotBlockTheOnesBehindIt() throws Exception {
        List<Long> bobs = bobFillsW1();
        for (int i = 0; i < 3; i++) {
            submit(admin, "big" + i, 4);                                      // 限额内，但 w1 上只有 3 张是借的，怎么收都不够 4 张
        }
        jdbc.update("UPDATE task SET queued_at = NOW(3) - INTERVAL 5 MINUTE WHERE status = 'WAITING'");
        long alices = aliceWaitsForTwo();                                     // 排在它们后面，收 2 张就能跑
        together(4, () -> {                                                   // 几份平台同时收，也只收一次
            preemptor.tick();
            return null;
        });
        assertThat(preempting()).containsExactly(bobs.get(2), bobs.get(3));
        finish(w1, bobs.get(2), 1, -15, "收到 SIGTERM");
        finish(w1, bobs.get(3), 1, -15, "收到 SIGTERM");
        assertThat(workers.claim(w1, 2, 0).taskId()).isEqualTo(alices);
    }

    @Test
    void twoPlatformCopiesTakeBackOnlyOnce() throws Exception {
        List<Long> bobs = bobFillsW1();
        aliceWaitsForTwo();
        together(4, () -> {
            preemptor.tick();
            return null;
        });
        assertThat(preempting()).containsExactly(bobs.get(2), bobs.get(3));
    }
}
