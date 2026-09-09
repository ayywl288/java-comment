package com.hmdp.mq;

import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * {@link CacheEvictionProducer#sendCacheEvictionMessage} 返回值契约测试
 * <p>
 * 发送结果必须明确可感知（cache-fix-02-r1）：
 * - 仅 Broker 确认 SEND_OK 才返回 true；
 * - 全部非 SEND_OK 状态（FLUSH_DISK_TIMEOUT / FLUSH_SLAVE_TIMEOUT / SLAVE_NOT_AVAILABLE）
 *   均返回 false，不得被误判成功；
 * - 发送异常返回 false，不得把异常吞成成功。
 * <p>
 * 纯 Mockito 单元测试，不依赖真实 RocketMQ。
 */
class CacheEvictionProducerTest {

    private RocketMQTemplate rocketMQTemplate;
    private CacheEvictionProducer producer;

    @BeforeEach
    void setUp() {
        rocketMQTemplate = mock(RocketMQTemplate.class);
        producer = new CacheEvictionProducer(rocketMQTemplate);
    }

    private static SendResult sendResult(SendStatus status) {
        SendResult result = new SendResult();
        result.setSendStatus(status);
        result.setMsgId("producer-test-msg-id");
        return result;
    }

    /** SEND_OK：返回 true */
    @Test
    void sendOk_returnsTrue() {
        when(rocketMQTemplate.syncSend(anyString(), anyString()))
                .thenReturn(sendResult(SendStatus.SEND_OK));

        assertTrue(producer.sendCacheEvictionMessage("shop", "cache:shop:1"));
    }

    /** 全部非 SEND_OK 状态：返回 false，不得误判成功 */
    @Test
    void allNonSendOkStates_returnFalse() {
        SendStatus[] notOk = {
                SendStatus.FLUSH_DISK_TIMEOUT,
                SendStatus.FLUSH_SLAVE_TIMEOUT,
                SendStatus.SLAVE_NOT_AVAILABLE};

        for (SendStatus status : notOk) {
            when(rocketMQTemplate.syncSend(anyString(), anyString()))
                    .thenReturn(sendResult(status));

            assertFalse(producer.sendCacheEvictionMessage("shop", "cache:shop:1"),
                    "状态 " + status + " 不应被判定为发送成功");
        }
    }

    /** 发送异常：返回 false，不抛出 */
    @Test
    void sendThrows_returnsFalse() {
        when(rocketMQTemplate.syncSend(anyString(), anyString()))
                .thenThrow(new RuntimeException("broker unreachable"));

        assertFalse(producer.sendCacheEvictionMessage("voucher_shop", "cache:voucher:shop:5"));
    }
}
