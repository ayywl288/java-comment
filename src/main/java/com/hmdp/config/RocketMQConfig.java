package com.hmdp.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.TransactionListener;
import org.apache.rocketmq.client.producer.TransactionMQProducer;
import org.apache.rocketmq.spring.autoconfigure.RocketMQProperties;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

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
    public RocketMQTemplate rocketMQTemplate(RocketMQProperties properties, TransactionListener seckillOrderTransactionListener) {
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

        try {
            producer.start();
            log.info("RocketMQ TransactionMQProducer 启动成功, nameServer={}, group={}",
                    properties.getNameServer(), properties.getProducer().getGroup());
        } catch (MQClientException e) {
            log.error("RocketMQ TransactionMQProducer 启动失败", e);
            throw new RuntimeException("RocketMQ Producer 初始化异常", e);
        }

        return template;
    }
}
