package com.jobprep.gputask.event;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.jobprep.gputask.event.Outbox.Message;
import com.jobprep.gputask.event.Outbox.OutboxMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 把待发消息发给 RabbitMQ，收到“已确认”才标记为已发送。
 * 发出去了、确认却丢了，会再发一次，所以接收方要能处理重复（见 {@link ConsumedMapper}）。
 */
@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private static final int BATCH = 200;

    private final OutboxMapper outbox;

    private final RabbitTemplate rabbit;

    public OutboxRelay(OutboxMapper outbox, RabbitTemplate rabbit) {
        this.outbox = outbox;
        this.rabbit = rabbit;
    }

    @Scheduled(fixedDelayString = "${gputask.relay-interval-ms}")
    public void tick() {
        while (sendBatch() == BATCH) {
            // 积压时连续发，直到发完
        }
    }

    /** 返回这一批成功发出的条数。 */
    private int sendBatch() {
        List<Message> due = outbox.due(BATCH);
        Map<Long, CorrelationData> sent = new LinkedHashMap<>();
        try {
            for (Message m : due) {
                if (outbox.occupy(m.id(), m.tries()) == 1) {
                    sent.put(m.id(), send(m));
                }
            }
        }
        catch (AmqpException e) {
            log.warn("RabbitMQ 连不上，{} 条消息留在数据库里，稍后重发：{}", due.size() - sent.size(), e.getMessage());
        }
        int ok = 0;
        for (Map.Entry<Long, CorrelationData> e : sent.entrySet()) {
            if (confirmed(e.getValue())) {
                outbox.markSent(e.getKey());
                ok++;
            }
        }
        return ok;
    }

    private CorrelationData send(Message m) {
        CorrelationData confirm = new CorrelationData(String.valueOf(m.id()));
        rabbit.send(MqConfig.EXCHANGE, m.topic(), MessageBuilder.withBody(m.payload().getBytes(StandardCharsets.UTF_8))
                .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
                .setMessageId(String.valueOf(m.id())).build(), confirm);
        return confirm;
    }

    /** 收到“已确认”只说明消息到了 RabbitMQ。没有队列要它时，也会确认，然后直接丢掉；这种会先退回来，不能当成发出去了。 */
    private static boolean confirmed(CorrelationData confirm) {
        try {
            boolean ack = confirm.getFuture().get(5, TimeUnit.SECONDS).isAck();
            if (confirm.getReturned() != null) {
                log.warn("没有队列接收消息 {}（{}），留在数据库里，稍后重发", confirm.getId(), confirm.getReturned().getRoutingKey());
                return false;
            }
            return ack;
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
        catch (Exception e) {
            return false;
        }
    }
}
