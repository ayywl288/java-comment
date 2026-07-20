package com.hmdp.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * RocketMQ 秒杀事务消息体
 * <p>
 * 携带从 Controller → TransactionListener → Consumer 全链路所需的订单核心信息
 *
 * @author architecture-refactor
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class SeckillMessageDTO {

    /**
     * 秒杀优惠券 ID
     */
    private Long voucherId;

    /**
     * 下单用户 ID
     */
    private Long userId;

    /**
     * 全局唯一订单 ID（雪花算法预生成）
     */
    private Long orderId;
}
