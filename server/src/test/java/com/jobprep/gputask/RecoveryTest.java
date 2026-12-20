package com.jobprep.gputask;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;

import com.jobprep.gputask.analysis.FailureAnalyzer;
import com.jobprep.gputask.event.TaskEvent;
import com.jobprep.gputask.notice.Notifier;
import com.jobprep.gputask.task.Attempt;
import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.task.TaskMapper.Expired;
import com.jobprep.gputask.worker.LeaseReaper;
import com.jobprep.gputask.worker.WorkerService.Action;
import com.jobprep.gputask.worker.WorkerService.RunningTask;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** 执行机失联、失败分析、自动重试、通知。消息真的经过 RabbitMQ。 */
class RecoveryTest extends DbTest {

    @Autowired LeaseReaper reaper;
    @Autowired Notifier notifier;
    @Autowired FailureAnalyzer analyzer;

    void loseWorker(long id, int attempt) {
        jdbc.update("UPDATE task SET lease_until = NOW(3) - INTERVAL 1 SECOND WHERE id = ?", id);
        reaper.reclaim(new Expired(id, attempt));
    }

    List<String> notices(long id) {
        return jdbc.queryForList("SELECT text FROM notification WHERE task_id = ?", String.class, id);
    }

    @Test
    void lostWorkerGivesTheTaskBack() {
        long id = submit("n1").id();
        workers.claim(w1, 1, 0);
        assertThat(workers.renew(w1.id(), new RunningTask(id, 1, "epoch 1", null)).action()).isEqualTo(Action.CONTINUE);
        assertThat(tasks.detail(alice, id).liveLog()).isEqualTo("epoch 1");
        loseWorker(id, 1);
        assertThat(status(id)).isEqualTo(Task.WAITING);
        assertThat(workers.claim(w2, 1, 0).attempt()).isEqualTo(2);
        // w1 其实只是断网，恢复后被告知停下，结果也不收
        assertThat(workers.renew(w1.id(), new RunningTask(id, 1, "", null)).action()).isEqualTo(Action.STOP);
        assertThatThrownBy(() -> finish(w1, id, 1, 0, "")).hasMessageContaining("作废");
        assertThat(status(id)).isEqualTo(Task.RUNNING);
        assertThat(tasks.detail(alice, id).attempts()).extracting(Attempt::failReason).containsExactly(null, "WORKER_LOST");
    }

    @Test
    void renewedLeaseIsNotReclaimed() {
        long id = submit("n1").id();
        workers.claim(w1, 1, 0);
        jdbc.update("UPDATE task SET lease_until = NOW(3) - INTERVAL 1 SECOND WHERE id = ?", id);
        workers.renew(w1.id(), new RunningTask(id, 1, "", null));             // 平台查出过期任务之后，执行机刚好续上
        reaper.reclaim(new Expired(id, 1));
        assertThat(status(id)).isEqualTo(Task.RUNNING);
    }

    @Test
    void twoPlatformsReclaimOnlyOnce() throws Exception {
        long id = submit("n1").id();
        workers.claim(w1, 1, 0);
        jdbc.update("UPDATE task SET lease_until = NOW(3) - INTERVAL 1 SECOND WHERE id = ?", id);
        together(8, () -> {
            reaper.reclaim(new Expired(id, 1));
            return null;
        });
        assertThat(jdbc.queryForObject("SELECT auto_retries FROM task WHERE id = ?", Integer.class, id)).isEqualTo(1);
    }

    @Test
    void givesUpAfterThreeRetriesAndTellsTheUser() {
        long id = submit("n1").id();
        for (int attempt = 1; attempt <= 4; attempt++) {
            assertThat(workers.claim(w1, 1, 0).attempt()).isEqualTo(attempt);
            loseWorker(id, attempt);
        }
        assertThat(status(id)).isEqualTo(Task.FAILED);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(
                () -> assertThat(notices(id)).singleElement().asString().contains("失去联系"));
        tasks.retry(alice, id);                                         // 用户手动重跑，重新给 3 次机会
        workers.claim(w1, 1, 0);
        loseWorker(id, 5);
        assertThat(status(id)).isEqualTo(Task.WAITING);
    }

    @Test
    void cancelledTaskIsNotRetriedWhenWorkerIsLost() {
        long id = submit("n1").id();
        workers.claim(w1, 1, 0);
        tasks.cancel(alice, id);
        loseWorker(id, 1);
        assertThat(status(id)).isEqualTo(Task.CANCELLED);
    }

    @Test
    void outOfMemoryIsExplainedAndNotRetried() {
        long id = submit("n1").id();
        workers.claim(w1, 1, 0);
        finish(w1, id, 1, 1, "torch.OutOfMemoryError: CUDA out of memory. Tried to allocate 4.00 GiB");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(
                () -> assertThat(notices(id)).singleElement().asString().contains("显存不够"));
        assertThat(status(id)).isEqualTo(Task.FAILED);
        assertThat(tasks.detail(alice, id).attempts().get(0).failReason()).isEqualTo("GPU_OOM");
    }

    @Test
    void networkErrorIsRetriedLaterWithoutBotheringTheUser() {
        long id = submit("n1").id();
        workers.claim(w1, 1, 0);
        finish(w1, id, 1, 1, "requests.exceptions.ConnectionError: Connection reset by peer");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(status(id)).isEqualTo(Task.WAITING));
        assertThat(workers.claim(w1, 1, 0)).isNull();                      // 还没到重试时间
        int seconds = jdbc.queryForObject("SELECT TIMESTAMPDIFF(SECOND, NOW(3), next_run_at) FROM task WHERE id = ?", Integer.class, id);
        assertThat(seconds).isBetween(5, 10);
        jdbc.update("UPDATE task SET next_run_at = NOW(3) WHERE id = ?", id);
        assertThat(workers.claim(w1, 1, 0).attempt()).isEqualTo(2);
        assertThat(notices(id)).isEmpty();
    }

    /** 任务删掉以后才轮到它的消息：跳过，不能报错，否则会反复重试，堵住别人的通知。 */
    @Test
    void messageOfADeletedTaskIsSkipped() {
        TaskEvent gone = new TaskEvent(Long.MAX_VALUE, 1);
        assertThatCode(() -> notifier.onFinished(gone, String.valueOf(System.nanoTime()))).doesNotThrowAnyException();
        assertThatCode(() -> analyzer.onFailed(gone, String.valueOf(System.nanoTime()))).doesNotThrowAnyException();
    }

    /** 模拟“消息发出去了，确认却丢了”：平台会再发一次。 */
    void resendMessages() {
        messagesHandled();
        jdbc.update("UPDATE outbox SET sent_at = NULL, next_try_at = NOW(3)");
        messagesHandled();
    }

    @Test
    void duplicateMessageIsHandledOnce() {
        long id = submit("n1").id();
        workers.claim(w1, 1, 0);
        finish(w1, id, 1, 0, "");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(notices(id)).hasSize(1));
        resendMessages();
        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(3)).until(() -> notices(id).size() == 1);
    }

    /** 不去重的话，第二条消息会发现“已经在重试了”，误以为不能重试，给用户发一条假的失败通知。 */
    @Test
    void duplicateFailureMessageSendsNoFalseNotice() {
        long id = submit("n1").id();
        workers.claim(w1, 1, 0);
        finish(w1, id, 1, 1, "requests.exceptions.ConnectionError: Connection reset by peer");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(status(id)).isEqualTo(Task.WAITING));
        resendMessages();
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(4)).until(() -> notices(id).isEmpty());
    }

    @Test
    void resultAndMessageAreSavedTogetherOrNotAtAll() {
        long id = submit("n1").id();
        workers.claim(w1, 1, 0);
        jdbc.execute("RENAME TABLE outbox TO outbox_away");
        try {
            assertThatThrownBy(() -> finish(w1, id, 1, 0, "")).isInstanceOf(RuntimeException.class);
            assertThat(status(id)).isEqualTo(Task.RUNNING);             // 消息写不进去，结果也一起回滚
        }
        finally {
            jdbc.execute("RENAME TABLE outbox_away TO outbox");
        }
        finish(w1, id, 1, 0, "");
        assertThat(status(id)).isEqualTo(Task.SUCCESS);
    }
}
