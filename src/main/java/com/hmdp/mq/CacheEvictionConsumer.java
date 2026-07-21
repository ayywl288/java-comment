package com.hmdp.mq;

import cn.hutool.json.JSONUtil;
import com.hmdp.dto.CacheEvictionMessage;
import com.hmdp.service.IMultiLevelCacheService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.MessageModel;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

import static com.hmdp.utils.RedisConstants.CACHE_EVICTION_CONSUMER_GROUP;
import static com.hmdp.utils.RedisConstants.CACHE_EVICTION_TOPIC;

/**
 * 缓存淘汰广播消费者
 * <p>
 * 核心职责：
 * 接收 RocketMQ 广播消息（BROADCASTING 模式），清除本 JVM 节点的 Caffeine 本地缓存（L1）。
 * <p>
 * 关键设计：
 * 1. 消息模型 = BROADCASTING（广播）：
 *    - 同 Topic + ConsumerGroup 下的每个消费者实例都会收到全量消息
 *    - 保证集群中每一台 JVM 节点的 Caffeine 缓存都被清除
 * 2. 消费者逻辑极简：
 *    - 仅做消息解析 + 调用 evictLocalCache，不访问网络/DB
 *    - 避免消费端耗时过久导致 RocketMQ 消费超时
 * 3. 容错：
 *    - 消息解析失败 → 记录日志 + ACK（跳过脏消息）
 *    - cacheType 不存在 → 记录日志 + 忽略（防止恶意消息）
 *    - 无论成功与否均不抛异常，确保消息被 ACK 不堆积
 *
 * @author architecture-refactor
 */
@Slf4j
@Component
@RequiredArgsConstructor
@RocketMQMessageListener(
        topic = CACHE_EVICTION_TOPIC,
        consumerGroup = CACHE_EVICTION_CONSUMER_GROUP,
        messageModel = MessageModel.BROADCASTING   // ← 关键：广播模式，每节点全量接收
)
public class CacheEvictionConsumer implements RocketMQListener<String> {

    private final IMultiLevelCacheService multiLevelCacheService;

    @Override
    public void onMessage(String messageBody) {
        CacheEvictionMessage message;

        // 1. 解析消息
        try {
            message = JSONUtil.toBean(messageBody, CacheEvictionMessage.class);
        } catch (Exception e) {
            log.error("缓存淘汰消息解析失败，跳过, body={}", messageBody, e);
            return;  // ACK — 脏消息不重试
        }

        String key = message.getKey();
        String type = message.getType();

        if (key == null || type == null) {
            log.warn("缓存淘汰消息字段缺失, key={}, type={}", key, type);
            return;
        }

        // 2. 清除本地 Caffeine 缓存
        try {
            multiLevelCacheService.evictLocalCache(type, key);
            log.debug("广播缓存淘汰处理完成, type={}, key={}", type, key);
        } catch (Exception e) {
            // 即使清除失败也不抛异常 → RocketMQ ACK
            // 因为 Caffeine 的 8s TTL 会兜底自动过期
            log.error("本地缓存淘汰失败（TTL 兜底）, type={}, key={}", type, key, e);
        }
    }
}
