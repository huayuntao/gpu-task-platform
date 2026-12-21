package com.jobprep.gputask.event;

import com.jobprep.gputask.notice.NoticeMapper;
import com.rabbitmq.client.GetResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 处理 3 次仍失败的消息。平台不自动重发：原因没解决，重发还是失败。只负责告诉管理员，等修好以后再发回去。
 * 消息一直留在 RabbitMQ，不转存到数据库：处理失败往往正是因为数据库出了问题，这时转存也会失败，消息就丢了。
 */
@Component
public class DeadLetters {

    private static final Logger log = LoggerFactory.getLogger(DeadLetters.class);

    private static final long CONFIRM_MS = 5000;

    private final AmqpAdmin admin;

    private final RabbitTemplate rabbit;

    private final NoticeMapper notices;

    public DeadLetters(AmqpAdmin admin, RabbitTemplate rabbit, NoticeMapper notices) {
        this.admin = admin;
        this.rabbit = rabbit;
        this.notices = notices;
    }

    @Scheduled(fixedDelay = 60_000)
    public void tellAdmins() {
        try {
            if (count() > 0) {
                notices.insertForAdmins("有消息处理失败，受影响的任务可能没有通知或失败原因。查平台日志，修好以后在管理页面重新投递");
            }
        }
        catch (AmqpException e) {
            log.warn("查不到死信队列：{}", e.getMessage());
        }
    }

    public int count() {
        QueueInformation q = admin.getQueueInfo(MqConfig.DEAD);
        return q == null ? 0 : q.getMessageCount();
    }

    /** 返回重新投递了几条。只发开始时就有的那些：又失败的会回到死信队列，不这样会一直循环。 */
    public int resend() {
        int sent = 0;
        for (int left = count(); left > 0 && resendOne(); left--) {
            sent++;
        }
        return sent;
    }

    /**
     * 只发回原来失败的那个队列，其他队列早就处理过了，不用再收一遍。
     * 确认 RabbitMQ 收到以后，才从死信队列里删掉；中间断开最多是重复一条，消息编号没变，接收方会去重。
     */
    private boolean resendOne() {
        return Boolean.TRUE.equals(rabbit.execute(channel -> {
            GetResponse m = channel.basicGet(MqConfig.DEAD, false);
            if (m == null) {
                return false;
            }
            long tag = m.getEnvelope().getDeliveryTag();
            try {
                String queue = m.getProps().getHeaders().get("x-first-death-queue").toString();
                channel.confirmSelect();
                channel.basicPublish("", queue, m.getProps(), m.getBody());
                channel.waitForConfirmsOrDie(CONFIRM_MS);
            }
            catch (Exception e) {
                channel.basicNack(tag, false, true);
                throw e;
            }
            channel.basicAck(tag, false);
            return true;
        }));
    }
}
