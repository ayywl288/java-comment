package com.hmdp.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.TransactionListener;
import org.apache.rocketmq.client.producer.TransactionMQProducer;
import org.apache.rocketmq.spring.autoconfigure.RocketMQProperties;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.converter.MessageConverter;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * RocketMQ 配置类
 * <p>
 * 核心职责：
 * 1. 将自动配置的普通 Producer 替换为支持事务消息的 TransactionMQProducer
 * 2. 为事务回查（checkLocalTransaction）提供专用线程池，隔离生产者的 IO 线程
 *
 * @author architecture-refactor
 */
@Slf4j
@Configuration
public class RocketMQConfig {

    /**
     * 秒杀订单 Topic
     */
    public static final String SECKILL_ORDER_TOPIC = "seckill-order-topic";

    /**
     * 事务消息 Producer Group（需与 yaml 中 rocketmq.producer.group 一致）
     */
    public static final String SECKILL_PRODUCER_GROUP = "seckill-order-producer-group";

    /**
     * 重写 RocketMQTemplate 使用的 Producer 为 TransactionMQProducer
     * <p>
     * 为什么要手动覆盖？
     * rocketmq-spring-boot-starter 默认创建的是普通 DefaultMQProducer，
     * 不支持 sendMessageInTransaction。我们需要将其替换为 TransactionMQProducer。
     *
     * @param properties 读取 yaml 中的 rocketmq 配置
     */
    @Bean
    public RocketMQTemplate rocketMQTemplate(RocketMQProperties properties,
                                             TransactionListener seckillOrderTransactionListener,
                                             ObjectProvider<MessageConverter> messageConverterProvider) {
        RocketMQTemplate template = new RocketMQTemplate();

        TransactionMQProducer producer = new TransactionMQProducer();
        producer.setNamesrvAddr(properties.getNameServer());
        producer.setProducerGroup(properties.getProducer().getGroup());
        producer.setSendMsgTimeout(properties.getProducer().getSendMessageTimeout());

        // 注入自定义事务监听器 → Producer 知道"本地事务怎么执行"和"怎么反查"
        producer.setTransactionListener(seckillOrderTransactionListener);

        // 事务回查专用线程池 — 与发送 IO 线程隔离，防止回查阻塞正常发送
        producer.setExecutorService(new ThreadPoolExecutor(
                2,                          // 核心线程数（回查是低频操作）
                5,                          // 最大线程数
                60, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(32),
                r -> {
                    Thread t = new Thread(r, "tx-check-thread");
                    t.setDaemon(true);      // 守护线程，不阻止 JVM 退出
                    return t;
                }
        ));

        template.setProducer(producer);

        // 修复：自定义 Template 绕过了自动配置，而自动配置原本会注入 RocketMQMessageConverter
        //（Jackson 组合转换器）。缺了它，任何非 String 载荷（如 CacheEvictionMessage）发送时
        // 会在 RocketMQUtil.convertToRocketMessage 中被强转 String 抛 ClassCastException，
        // 导致缓存失效广播从未发出过（L1 失效一直只能靠 Caffeine 8s TTL 兜底）。
        MessageConverter converter = messageConverterProvider.getIfAvailable();
        if (converter != null) {
            template.setMessageConverter(converter);
        }

        // 注意：不要手动调用 producer.start()！
        // RocketMQTemplate 实现了 InitializingBean，Spring 会在 Bean 初始化完成后
        // 自动调用 afterPropertiesSet() → 内部会 producer.start()
        // 如果这里手动 start()，afterPropertiesSet() 二次 start 会抛：
        // MQClientException: The producer service state not OK, maybe started once
        log.info("RocketMQ TransactionMQProducer 已配置（由 RocketMQTemplate 统一管理生命周期）, nameServer={}, group={}",
                properties.getNameServer(), properties.getProducer().getGroup());

        return template;
    }
}
