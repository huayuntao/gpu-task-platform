package com.jobprep.gputask;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.locks.LockSupport;

import com.jobprep.gputask.common.ApiException;
import com.jobprep.gputask.task.Attempt;
import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.task.TaskMapper;
import com.jobprep.gputask.worker.WorkerService.Action;
import com.jobprep.gputask.worker.WorkerService.ClaimedTask;
import com.jobprep.gputask.worker.WorkerService.RunningTask;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;

/** 提交、排队、领取、交结果。 */
class TaskFlowTest extends DbTest {

    @Autowired TaskMapper taskMapper;
    @Autowired TransactionTemplate tx;

    @Test
    void sameSubmitNoCreatesOneTask() throws Exception {
        List<Task> all = together(8, () -> submit("n1"));
        assertThat(all).extracting(Task::id).containsOnly(all.get(0).id());
        assertThat(count("task")).isEqualTo(1);
        // 编号相同、内容不同，是调用方用错了，不能悄悄返回旧任务
        assertThatThrownBy(() -> tasks.submit(alice, request("n1", Map.of("epochs", 9), 1, 0)))
                .isInstanceOf(ApiException.class).hasMessageContaining("已经用过");
        // 别人用相同编号，互不影响
        assertThat(submit(bob, "n1", 1).id()).isNotEqualTo(all.get(0).id());
    }

    @Test
    void concurrentClaimsNeverShareATask() throws Exception {
        quota(alice, 1000);
        for (int i = 0; i < 200; i++) {
            submit("n" + i);
        }
        ConcurrentLinkedQueue<Long> claimed = new ConcurrentLinkedQueue<>();
        together(8, () -> {
            while (count("task WHERE status = 'WAITING'") > 0) {
                ClaimedTask t = workers.claim(w1, 4, 0);
                if (t != null) {
                    claimed.add(t.taskId());
                }
            }
            return null;
        });
        assertThat(claimed).hasSize(200).doesNotHaveDuplicates();
        assertThat(count("task_attempt")).isEqualTo(200);
    }

    @Test
    void userLimitHoldsUnderConcurrency() throws Exception {
        for (int round = 0; round < 20; round++) {
            for (int i = 0; i < 8; i++) {
                submit("r" + round + "-" + i);
            }
            List<ClaimedTask> got = together(8, () -> workers.claim(w1, 4, 0));
            assertThat(got.stream().filter(Objects::nonNull)).hasSizeLessThanOrEqualTo(2);
            assertThat(count("task WHERE status = 'RUNNING'")).isLessThanOrEqualTo(2);
            while (workers.claim(w1, 4, 0) != null) {
                // 没抢到锁的线程可能空手而归，这里补齐，确认正好能用满限额
            }
            assertThat(count("task WHERE status = 'RUNNING'")).isEqualTo(2);
            jdbc.update("UPDATE task SET status = 'SUCCESS'");
        }
    }

    /**
     * 上一个测试里大家抢的是同一个任务，光靠状态条件就挡住了，测不出锁有没有用。
     * 危险的是两台执行机领同一个人的两个不同任务（比如空卡数不同，看到的候选就不同），这里固定成这种顺序。
     */
    @Test
    void limitCountsATaskThatAnotherWorkerIsClaiming() throws Exception {
        quota(alice, 1);
        submit("n1");
        long other = submit("n2").id();
        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<ClaimedTask> claim = tx.execute(s -> {
                auth.lockMaxGpu(alice.id());
                assertThat(taskMapper.claim(other, w2.id(), 30)).isEqualTo(1);      // w2 正在领 n2，还没提交
                Future<ClaimedTask> f = pool.submit(() -> workers.claim(w1, 4, 0));    // 这时 w1 来领，看到的候选是 n1
                LockSupport.parkNanos(Duration.ofMillis(500).toNanos());            // 等它走到锁这里
                return f;
            });
            assertThat(claim.get()).isNull();
        }
        assertThat(count("task WHERE status = 'RUNNING'")).isEqualTo(1);
    }

    @Test
    void usersWithFewerGpusGoFirst() {
        quota(alice, 4);
        for (int i = 0; i < 5; i++) {
            submit("n" + i);
        }
        long bobs = submit(bob, "b1", 1).id();
        assertThat(workers.claim(w1, 4, 0).taskId()).isNotEqualTo(bobs);   // 都没占卡，先提交的先来
        assertThat(workers.claim(w1, 3, 0).taskId()).isEqualTo(bobs);      // alice 已占 1 张，轮到 bob
        assertThat(workers.claim(w1, 2, 0)).isNotNull();                   // bob 到限额了，alice 继续
    }

    @Test
    void claimFollowsPriorityThenSubmitOrderAndFreeGpu() {
        quota(alice, 4);
        long first = submit("n1").id();
        long big = submit(alice, "n2", 2).id();
        long urgent = tasks.submit(admin, request("n3", Map.of(), 1, 5)).id();
        assertThat(workers.claim(w1, 1, 0).taskId()).isEqualTo(urgent);
        assertThat(workers.claim(w1, 1, 0).taskId()).isEqualTo(first);
        assertThat(workers.claim(w1, 1, 0)).isNull();
        assertThat(workers.claim(w1, 2, 0).taskId()).isEqualTo(big);
    }

    @Test
    void gpusAreReservedForABigTaskThatWaitedTooLong() {
        long big = submit(alice, "big", 2).id();
        long small = submit(bob, "small", 1).id();
        long later = submit(admin, "later", 1).id();
        jdbc.update("UPDATE task SET queued_at = NOW(3) - INTERVAL 31 MINUTE WHERE id = ?", big);
        jdbc.update("UPDATE worker SET last_seen_at = NOW(3)");
        assertThat(workers.claim(w1, 1, 0)).isNull();                      // 由 w1 攒卡，不接小任务
        assertThat(workers.claim(w2, 1, 0).taskId()).isEqualTo(small);     // 其他机器照常接
        assertThat(workers.claim(w1, 2, 0).taskId()).isEqualTo(big);       // 攒够 2 张，先给大任务
        assertThat(workers.claim(w1, 1, 0).taskId()).isEqualTo(later);     // 之后恢复正常
    }

    @Test
    void noReservationWhenTheOwnerIsAtTheLimit() {
        submit("running");
        workers.claim(w1, 4, 0);
        long big = submit(alice, "big", 2).id();
        long small = submit(bob, "small", 1).id();
        jdbc.update("UPDATE task SET queued_at = NOW(3) - INTERVAL 31 MINUTE WHERE id = ?", big);
        assertThat(workers.claim(w1, 1, 0).taskId()).isEqualTo(small);     // alice 自己的限额不够，留卡也没用
    }

    @Test
    void cancelAndClaimNeverLoseTheCancel() throws Exception {
        quota(alice, 100);
        for (int i = 0; i < 30; i++) {
            long id = submit("n" + i).id();
            List<Object> r = together(List.of(() -> {
                tasks.cancel(alice, id);
                return "ok";
            }, () -> {
                ClaimedTask t = workers.claim(w1, 4, 0);
                return t == null ? "none" : t;
            }));
            if (r.get(1).equals("none")) {
                assertThat(status(id)).isEqualTo(Task.CANCELLED);
            }
            else {
                // 已经开始跑：续租时会被要求停下，非正常退出后记为已取消
                assertThat(workers.renew(w1.id(), new RunningTask(id, 1, "", null)).action()).isEqualTo(Action.CANCEL);
                finish(w1, id, 1, -15, "");
                assertThat(status(id)).isEqualTo(Task.CANCELLED);
            }
        }
    }

    @Test
    void cancelArrivingAfterSuccessKeepsTheResult() {
        long id = submit("n1").id();
        workers.claim(w1, 1, 0);
        tasks.cancel(alice, id);
        finish(w1, id, 1, 0, "done");
        assertThat(status(id)).isEqualTo(Task.SUCCESS);
        assertThatThrownBy(() -> tasks.cancel(alice, id)).hasMessageContaining("已经结束");
    }

    @Test
    void finishSavesResultAndResendIsHarmless() {
        long id = submit("n1").id();
        ClaimedTask t = workers.claim(w1, 1, 0);
        assertThat(t.command()).containsExactly("python", "train.py", "--epochs", "5", "--mode", "normal");
        finish(w1, id, 1, 0, "done");
        finish(w1, id, 1, 0, "done");
        assertThat(status(id)).isEqualTo(Task.SUCCESS);
        List<Attempt> attempts = tasks.detail(alice, id).attempts();
        assertThat(attempts).hasSize(1);
        assertThat(attempts.get(0).logTail()).isEqualTo("done");
        assertThat(count("outbox")).isEqualTo(1);                       // 重发不会多出一条消息
    }

    @Test
    void staleOrForeignResultIsRejected() {
        long id = submit("n1").id();
        workers.claim(w1, 1, 0);
        assertThatThrownBy(() -> finish(w2, id, 1, 0, "")).isInstanceOf(ApiException.class);
        finish(w1, id, 1, 1, "第一次失败");
        tasks.retry(alice, id);
        assertThat(workers.claim(w2, 1, 0).attempt()).isEqualTo(2);
        // w1 迟到的“成功”不能盖掉正在跑的第 2 次
        assertThatThrownBy(() -> finish(w1, id, 1, 0, "")).isInstanceOf(ApiException.class);
        assertThat(status(id)).isEqualTo(Task.RUNNING);
        finish(w2, id, 2, 0, "");
        assertThat(status(id)).isEqualTo(Task.SUCCESS);
        assertThat(tasks.detail(alice, id).attempts()).extracting(Attempt::exitCode).containsExactly(0, 1);
    }

    @Test
    void staleResultFromSameWorkerIsRejected() {
        long id = submit("n1").id();
        workers.claim(w1, 1, 0);
        finish(w1, id, 1, 1, "");
        tasks.retry(alice, id);
        workers.claim(w1, 1, 0);
        // 同一台机器在跑第 2 次，只能靠执行次数认出这是第 1 次的结果
        assertThatThrownBy(() -> finish(w1, id, 1, 0, "")).isInstanceOf(ApiException.class);
        assertThat(status(id)).isEqualTo(Task.RUNNING);
    }

    @Test
    void membersSeeOnlyTheirOwnTasks() {
        long id = submit("n1").id();
        assertThat(tasks.list(bob, null, null)).isEmpty();
        assertThat(tasks.list(admin, null, null)).hasSize(1);
        assertThatThrownBy(() -> tasks.detail(bob, id)).hasMessageContaining("不存在");
        assertThatThrownBy(() -> tasks.cancel(bob, id)).hasMessageContaining("不存在");
        assertThat(status(id)).isEqualTo(Task.WAITING);
    }

    @Test
    void badInputIsRejected() {
        assertThatThrownBy(() -> tasks.submit(alice, request("a", Map.of("epochs", 51), 1, 0))).hasMessageContaining("范围");
        assertThatThrownBy(() -> tasks.submit(alice, request("a", Map.of("epochs", "5; rm"), 1, 0))).hasMessageContaining("整数");
        assertThatThrownBy(() -> tasks.submit(alice, request("a", Map.of("mode", "x"), 1, 0))).hasMessageContaining("只能选");
        assertThatThrownBy(() -> tasks.submit(alice, request("a", Map.of("cmd", "x"), 1, 0))).hasMessageContaining("没有参数");
        assertThatThrownBy(() -> tasks.submit(alice, request("a", Map.of(), 3, 0))).hasMessageContaining("最多");
        assertThatThrownBy(() -> tasks.submit(alice, request("a", Map.of(), 1, 1))).hasMessageContaining("管理员");
        assertThatThrownBy(() -> tasks.submit(alice, request(" ", Map.of(), 1, 0))).hasMessageContaining("提交编号");
    }

    @Test
    void listPagesByIdWithoutGapsOrRepeats() {
        for (int i = 0; i < 25; i++) {
            submit("n" + i);
        }
        List<Task> page1 = tasks.list(alice, Task.WAITING, null);
        List<Task> page2 = tasks.list(alice, Task.WAITING, page1.get(19).id());
        assertThat(page1).hasSize(20);
        assertThat(page2).hasSize(5);
        assertThat(page2.get(0).id()).isLessThan(page1.get(19).id());
    }
}
