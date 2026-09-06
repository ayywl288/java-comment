package com.hmdp.mq;

import cn.hutool.json.JSONUtil;
import com.hmdp.dto.CacheEvictionMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.stereotype.Component;

import static com.hmdp.utils.RedisConstants.CACHE_EVICTION_TOPIC;

/**
 * 缓存淘汰消息生产者（广播模式）
 * <p>
 * 核心职责：
 * 当后台数据发生变更（商家修改信息、优惠券上/下架）时，发送广播消息通知
 * 集群中所有 JVM 节点清除各自的 Caffeine 本地缓存（L1）。
 * <p>
 * 注意：
 * - 调用方负责"先删 Redis(L2) + 更新 DB"，本组件只负责发送广播清除 L1
 * - 消息体极小（key + type），降低网络开销和序列化开销
 *
 * @author architecture-refactor
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class CacheEvictionProducer {

    private final RocketMQTemplate rocketMQTemplate;

    /**
     * 发送缓存淘汰广播消息
     * <p>
     * 使用 RocketMQ 同步发送，确保消息成功写入 Broker 后才返回。
     * 如果发送失败，仅记录日志（Caffeine 8s TTL 会自动兜底），不阻塞主流程。
     *
     * @param cacheType 缓存类型（"shop" / "voucher"）
     * @param key       缓存 key（完整 key，如 "cache:shop:1"）
     */
    public void sendCacheEvictionMessage(String cacheType, String key) {
        CacheEvictionMessage message = new CacheEvictionMessage(key, cacheType);

        try {
            // 显式序列化为 JSON 字符串再发送：消费端契约是 RocketMQListener<String> + 手动反序列化，
            // 与秒杀链路的 String 载荷风格一致，不依赖 Template 上消息转换器的装配情况
            SendResult sendResult = rocketMQTemplate.syncSend(CACHE_EVICTION_TOPIC, JSONUtil.toJsonStr(message));

            if (SendStatus.SEND_OK.equals(sendResult.getSendStatus())) {
                log.info("缓存淘汰广播发送成功, topic={}, key={}, msgId={}",
                        CACHE_EVICTION_TOPIC, key, sendResult.getMsgId());
            } else {
                log.warn("缓存淘汰广播发送状态异常, topic={}, key={}, status={}",
                        CACHE_EVICTION_TOPIC, key, sendResult.getSendStatus());
            }
        } catch (Exception e) {
            // 发送失败不阻塞主流程 —— Caffeine 8s TTL 会兜底自动过期
            log.error("缓存淘汰广播发送失败（Caffeine TTL 将兜底）, topic={}, key={}",
                    CACHE_EVICTION_TOPIC, key, e);
        }
    }
}
