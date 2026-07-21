package com.hmdp.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * RocketMQ 缓存淘汰广播消息体
 * <p>
 * 极简化设计：只携带最小必要信息（缓存 key + 类型标记），
 * 减小消息体尺寸，提高广播吞吐。
 *
 * @author architecture-refactor
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class CacheEvictionMessage {

    /** 缓存 key（完整 key，如 "cache:shop:1"） */
    private String key;

    /** 缓存类型标识（"shop" / "voucher"），用于消费者路由到对应的 Caffeine Cache 实例 */
    private String type;
}
