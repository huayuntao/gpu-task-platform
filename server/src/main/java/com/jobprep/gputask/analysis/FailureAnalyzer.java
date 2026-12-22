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
import org.slf4j.MDC;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * 任务失败后判断原因：先用规则，认不出来再问大模型；只有网络这类暂时性的问题才自动重试。
 *
 * 大模型一次可能要等几十秒。原来直接在这个队列的消费线程里问：两个消费线程都在等大模型时，后面规则一下就能认出的失败也得排队。
 * 现在规则认不出的转到单独的队列（task.analysis.llm），慢的调用只占那个队列的消费者（舱壁隔离）。
 * 消费线程是复用的，日志里的任务编号放在 MDC（每个线程一份），处理完一定要清掉，否则下一条消息的日志会带着上一条的编号。
 */
@Component
public class FailureAnalyzer {

    private static final String CONSUMER = "analysis";

    private static final String LLM_CONSUMER = "llm";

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
        try (var ignored = MDC.putCloseable("task", "任务" + e.taskId() + "-" + e.attempt())) {
            Attempt a = attempts.find(e.taskId(), e.attempt());
            if (a == null) {
                return;         // 任务已经删掉了
            }
            Diagnosis rule = FailureRules.match(a.exitCode(), a.logTail());
            if (rule == null && llm.enabled()) {
                tx.executeWithoutResult(s -> {
                    if (consumed.firstTime(CONSUMER, Long.parseLong(messageId)) == 1) {
                        outbox.add("task.llm", Map.of("taskId", e.taskId(), "attempt", e.attempt()));
                    }
                });
                return;
            }
            save(e, messageId, CONSUMER, rule != null ? rule : llm.ask(a.exitCode(), a.logTail()));
        }
    }

    /** 每份平台一个消费者，一次一条，见 MqConfig.slowListeners。 */
    @RabbitListener(queues = MqConfig.LLM, containerFactory = "slowListeners")
    public void onUnknown(TaskEvent e, @Header(AmqpHeaders.MESSAGE_ID) String messageId) {
        try (var ignored = MDC.putCloseable("task", "任务" + e.taskId() + "-" + e.attempt())) {
            Attempt a = attempts.find(e.taskId(), e.attempt());
            if (a != null) {
                // 大模型要等，放在事务外面，不占着数据库连接和锁
                save(e, messageId, LLM_CONSUMER, llm.ask(a.exitCode(), a.logTail()));
            }
        }
    }

    private void save(TaskEvent e, String messageId, String consumer, Diagnosis d) {
        tx.executeWithoutResult(s -> {
            if (consumed.firstTime(consumer, Long.parseLong(messageId)) == 0) {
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
