package com.hmdp.cache;

import com.hmdp.event.CacheEvictionEvent;
import com.hmdp.event.CacheEvictionListener;
import com.hmdp.mq.CacheEvictionProducer;
import com.hmdp.service.IMultiLevelCacheService;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.junit.jupiter.SpringExtension;
import org.junit.jupiter.api.extension.ExtendWith;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 无事务环境下缓存失效事件的 fallback 行为测试
 * <p>
 * {@code @TransactionalEventListener(fallbackExecution = true)}：
 * 若复用的失效入口在无事务上下文发布事件，监听器必须照常执行，
 * 而不是被 Spring 静默丢弃（默认 fallbackExecution=false 时会丢弃）。
 * <p>
 * 本测试上下文没有事务管理器、也没有事务方法——发布事件时处于无事务状态。
 */
@ExtendWith(SpringExtension.class)
@ContextConfiguration(classes = CacheEvictionFallbackExecutionTest.TestConfig.class)
class CacheEvictionFallbackExecutionTest {

    static final IMultiLevelCacheService multiLevelCacheService = mock(IMultiLevelCacheService.class);
    static final RocketMQTemplate rocketMQTemplate = mock(RocketMQTemplate.class);

    @Autowired
    private ApplicationEventPublisher publisher;

    @Configuration
    static class TestConfig {

        @Bean
        public IMultiLevelCacheService multiLevelCacheService() {
            return multiLevelCacheService;
        }

        @Bean
        public RocketMQTemplate rocketMQTemplate() {
            return rocketMQTemplate;
        }

        @Bean
        public CacheEvictionProducer cacheEvictionProducer() {
            return new CacheEvictionProducer(rocketMQTemplate());
        }

        @Bean
        public CacheEvictionListener cacheEvictionListener() {
            return new CacheEvictionListener(multiLevelCacheService(), cacheEvictionProducer());
        }
    }

    @BeforeEach
    void setUp() {
        reset(multiLevelCacheService, rocketMQTemplate);
        doAnswer(inv -> sendOk()).when(rocketMQTemplate).syncSend(anyString(), anyString());
    }

    private static SendResult sendOk() {
        SendResult result = new SendResult();
        result.setSendStatus(SendStatus.SEND_OK);
        result.setMsgId("fallback-msg-id");
        return result;
    }

    /**
     * 无事务上下文发布失效事件：不应被静默丢弃，删 Redis 与广播照常执行。
     */
    @Test
    void eventOutsideTransaction_stillExecutes_notSilentlyDropped() {
        publisher.publishEvent(new CacheEvictionEvent("shop", "cache:shop:1"));

        verify(multiLevelCacheService).evictRedisCache("cache:shop:1");
        verify(rocketMQTemplate).syncSend(
                org.mockito.ArgumentMatchers.eq("cache-eviction-topic"),
                org.mockito.ArgumentMatchers.contains("\"type\":\"shop\""));
    }
}
