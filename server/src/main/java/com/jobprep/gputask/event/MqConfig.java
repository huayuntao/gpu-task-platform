package com.jobprep.gputask.event;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 任务结束 → task.success / task.failed / task.cancelled
 * task.failed → [task.analysis] 判断失败原因 → task.analyzed
 * task.success、task.analyzed → [task.notify] 通知提交人
 * task.success → [task.pipeline] 数据处理流水线开始下一步
 * 处理 3 次仍失败的消息 → [task.dead]，通知管理员，修好以后重新投递（见 {@link DeadLetters}）
 */
@Configuration
public class MqConfig {

    public static final String EXCHANGE = "task.events";

    public static final String DEAD_EXCHANGE = "task.dlx";

    public static final String ANALYSIS = "task.analysis";

    public static final String NOTIFY = "task.notify";

    public static final String PIPELINE = "task.pipeline";

    public static final String DEAD = "task.dead";

    /** 消息内容是 JSON，按消费方法的参数类型解析。 */
    @Bean
    MessageConverter jsonMessages(ObjectMapper om) {
        return new Jackson2JsonMessageConverter(om);
    }

    @Bean
    Declarables topology() {
        TopicExchange events = new TopicExchange(EXCHANGE);
        FanoutExchange dead = new FanoutExchange(DEAD_EXCHANGE);
        Queue analysis = QueueBuilder.durable(ANALYSIS).deadLetterExchange(DEAD_EXCHANGE).build();
        Queue notify = QueueBuilder.durable(NOTIFY).deadLetterExchange(DEAD_EXCHANGE).build();
        Queue pipeline = QueueBuilder.durable(PIPELINE).deadLetterExchange(DEAD_EXCHANGE).build();
        Queue deadQueue = QueueBuilder.durable(DEAD).build();
        Binding failed = BindingBuilder.bind(analysis).to(events).with("task.failed");
        Binding success = BindingBuilder.bind(notify).to(events).with("task.success");
        Binding analyzed = BindingBuilder.bind(notify).to(events).with("task.analyzed");
        Binding next = BindingBuilder.bind(pipeline).to(events).with("task.success");
        Binding toDead = BindingBuilder.bind(deadQueue).to(dead);
        return new Declarables(events, dead, analysis, notify, pipeline, deadQueue, failed, success, analyzed, next, toDead);
    }
}
