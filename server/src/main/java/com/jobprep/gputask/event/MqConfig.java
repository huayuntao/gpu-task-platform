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
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.boot.autoconfigure.amqp.SimpleRabbitListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 任务结束 → task.success / task.failed。取消和提前停止的不发
 * task.failed → [task.analysis] 判断失败原因 → task.analyzed
 *   规则认不出、要问大模型的 → task.llm → [task.analysis.llm] 单独的队列，慢的调用不挡着规则能认出的 → task.analyzed
 * task.success、task.analyzed → [task.notify] 通知提交人
 * task.success → [task.pipeline] 数据处理流水线开始下一步；[task.label] 标注的预标注做完、导出做完
 * 处理 3 次仍失败的消息 → [task.dead]，通知管理员，修好以后重新投递（见 {@link DeadLetters}）
 */
@Configuration
public class MqConfig {

    public static final String EXCHANGE = "task.events";

    public static final String DEAD_EXCHANGE = "task.dlx";

    public static final String ANALYSIS = "task.analysis";

    public static final String LLM = "task.analysis.llm";

    public static final String NOTIFY = "task.notify";

    public static final String PIPELINE = "task.pipeline";

    public static final String LABEL = "task.label";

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
        Queue llm = QueueBuilder.durable(LLM).deadLetterExchange(DEAD_EXCHANGE).build();
        Queue label = QueueBuilder.durable(LABEL).deadLetterExchange(DEAD_EXCHANGE).build();
        Queue deadQueue = QueueBuilder.durable(DEAD).build();
        Binding failed = BindingBuilder.bind(analysis).to(events).with("task.failed");
        Binding success = BindingBuilder.bind(notify).to(events).with("task.success");
        Binding analyzed = BindingBuilder.bind(notify).to(events).with("task.analyzed");
        Binding next = BindingBuilder.bind(pipeline).to(events).with("task.success");
        Binding labeled = BindingBuilder.bind(label).to(events).with("task.success");
        Binding ask = BindingBuilder.bind(llm).to(events).with("task.llm");
        Binding toDead = BindingBuilder.bind(deadQueue).to(dead);
        return new Declarables(events, dead, analysis, notify, pipeline, llm, label, deadQueue,
                failed, success, analyzed, next, labeled, ask, toDead);
    }

    /**
     * 问大模型的队列用：每份平台只开一个消费者，一次只取一条（prefetch 1）。
     * 默认一次取 10 条，大模型慢的时候，这 10 条都压在一份平台上排队，另一份闲着也拿不到。重试、死信的设置和其他队列一样。
     */
    @Bean
    SimpleRabbitListenerContainerFactory slowListeners(SimpleRabbitListenerContainerFactoryConfigurer configurer, ConnectionFactory cf) {
        SimpleRabbitListenerContainerFactory f = new SimpleRabbitListenerContainerFactory();
        configurer.configure(f, cf);
        f.setPrefetchCount(1);
        f.setConcurrentConsumers(1);
        f.setMaxConcurrentConsumers(1);
        return f;
    }
}
