package com.jobprep.gputask.notice;

import com.jobprep.gputask.batch.BatchMapper;
import com.jobprep.gputask.batch.BatchMapper.Progress;
import com.jobprep.gputask.event.ConsumedMapper;
import com.jobprep.gputask.event.MqConfig;
import com.jobprep.gputask.event.TaskEvent;
import com.jobprep.gputask.task.Attempt;
import com.jobprep.gputask.task.AttemptMapper;
import com.jobprep.gputask.task.Task;
import com.jobprep.gputask.task.TaskMapper;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/** 任务成功、或失败原因分析完之后，通知提交人。现在是站内通知，以后接邮件或企业微信也加在这里。 */
@Component
public class Notifier {

    private final TaskMapper tasks;

    private final AttemptMapper attempts;

    private final NoticeMapper notices;

    private final ConsumedMapper consumed;

    private final BatchMapper batches;

    public Notifier(TaskMapper tasks, AttemptMapper attempts, NoticeMapper notices, ConsumedMapper consumed,
            BatchMapper batches) {
        this.tasks = tasks;
        this.attempts = attempts;
        this.notices = notices;
        this.consumed = consumed;
        this.batches = batches;
    }

    @Transactional
    @RabbitListener(queues = MqConfig.NOTIFY)
    public void onFinished(TaskEvent e, @Header(AmqpHeaders.MESSAGE_ID) String messageId) {
        if (consumed.firstTime("notify", Long.parseLong(messageId)) == 0) {
            return;
        }
        Task t = tasks.findById(e.taskId());
        if (t == null) {
            return;         // 任务已经删掉了。报错只会反复重试，把后面的通知堵住
        }
        if (t.batchId() != null) {
            batchFinished(t);
            return;
        }
        Attempt a = attempts.find(e.taskId(), e.attempt());
        if (t.runId() != null && a.failReason() == null) {
            return;         // 数据处理每做完一步都通知太吵，由流水线在要人确认、或全部做完时通知
        }
        String text = a.failReason() == null ? "任务 " + t.id() + "（" + t.scriptName() + "）已完成"
                : "任务 " + t.id() + "（" + t.scriptName() + "）失败：" + a.advice();
        notices.insert(t.userId(), t.id(), null, text);
    }

    /** 一批可能有几十个任务，逐个通知太吵，整批结束时只通知一次。 */
    private void batchFinished(Task t) {
        Progress p = batches.progress(t.batchId());
        if (p.unfinished() == 0 && batches.markNotified(t.batchId(), p.round()) == 1) {
            notices.insert(t.userId(), t.id(), t.batchId(), "第 " + t.batchId() + " 批（" + t.scriptName() + "）跑完了：共 "
                    + p.total() + " 个，成功 " + p.success() + "，失败 " + p.failed());
        }
    }
}
