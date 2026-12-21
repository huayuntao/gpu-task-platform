package com.jobprep.gputask.analysis;

import java.util.Map;

import com.jobprep.gputask.common.TaskSettings;
import com.jobprep.gputask.event.ConsumedMapper;
import com.jobprep.gputask.event.MqConfig;
import com.jobprep.gputask.event.Outbox;
import com.jobprep.gputask.event.TaskEvent;
import com.jobprep.gputask.task.Attempt;
import com.jobprep.gputask.task.AttemptMapper;
import com.jobprep.gputask.task.TaskMapper;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** 任务失败后判断原因：先用规则，认不出来再问大模型；只有网络这类暂时性的问题才自动重试。 */
@Component
public class FailureAnalyzer {

    private static final String CONSUMER = "analysis";

    private final AttemptMapper attempts;

    private final TaskMapper tasks;

    private final ConsumedMapper consumed;

    private final Outbox outbox;

    private final LlmAdvisor llm;

    private final TaskSettings settings;

    private final TransactionTemplate tx;

    public FailureAnalyzer(AttemptMapper attempts, TaskMapper tasks, ConsumedMapper consumed, Outbox outbox,
            LlmAdvisor llm, TaskSettings settings, TransactionTemplate tx) {
        this.attempts = attempts;
        this.tasks = tasks;
        this.consumed = consumed;
        this.outbox = outbox;
        this.llm = llm;
        this.settings = settings;
        this.tx = tx;
    }

    @RabbitListener(queues = MqConfig.ANALYSIS)
    public void onFailed(TaskEvent e, @Header(AmqpHeaders.MESSAGE_ID) String messageId) {
        Attempt a = attempts.find(e.taskId(), e.attempt());
        if (a == null) {
            return;         // 任务已经删掉了
        }
        Diagnosis rule = FailureRules.match(a.exitCode(), a.logTail());
        // 大模型可能要等几十秒，放在事务外面，不占着数据库连接和锁
        Diagnosis d = rule != null ? rule : llm.ask(a.exitCode(), a.logTail());
        tx.executeWithoutResult(s -> {
            if (consumed.firstTime(CONSUMER, Long.parseLong(messageId)) == 0) {
                return;
            }
            attempts.saveReason(e.taskId(), e.attempt(), d.reason(), d.advice(), d.by());
            // 卡住只自动重跑一次：偶尔卡住的能救回来；每次都卡住的，不能反复占着显卡干等
            int maxRetries = d.reason().equals(FailureRules.STUCK) ? 1 : settings.maxAutoRetries();
            boolean retrying = d.retryable() && tasks.autoRetry(e.taskId(), e.attempt(), maxRetries) == 1;
            if (!retrying) {
                outbox.add("task.analyzed", Map.of("taskId", e.taskId(), "attempt", e.attempt()));
            }
        });
    }
}
