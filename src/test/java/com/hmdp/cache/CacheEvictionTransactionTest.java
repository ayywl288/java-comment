package com.hmdp.cache;

import cn.hutool.json.JSONUtil;
import com.hmdp.dto.CacheEvictionMessage;
import com.hmdp.event.CacheEvictionListener;
import com.hmdp.dto.Result;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.Shop;
import com.hmdp.entity.Voucher;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.mapper.VoucherMapper;
import com.hmdp.mq.CacheEvictionProducer;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IMultiLevelCacheService;
import com.hmdp.service.IShopService;
import com.hmdp.service.IVoucherService;
import com.hmdp.service.impl.ShopServiceImpl;
import com.hmdp.service.impl.VoucherServiceImpl;
import com.hmdp.utils.CacheClientUtils;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.junit.jupiter.SpringExtension;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 缓存失效与数据库事务的时序集成测试
 * <p>
 * 验证真实 Spring 事务生命周期（非手动调用监听器）：
 * - {@link DataSourceTransactionManager} + mock {@link Connection} 驱动真实的
 *   事务拦截器 begin / commit / rollback 路径；
 * - mock Connection 的 commit()/rollback() 向 timeline 写入标记，
 *   与"删 Redis""发广播"的 mock 交互统一排序，断言执行顺序；
 * - 业务方法由 {@code @EnableTransactionManagement} 代理，{@code @Transactional}
 *   生效于真实代理调用，不以"加了注解"作为证据。
 * <p>
 * 不依赖真实 MySQL / Redis / RocketMQ。测试类不使用 @Transactional（避免默认
 * 回滚导致提交分支从未运行），每个用例调用业务方法自身开启完整事务。
 */
@ContextConfiguration(classes = CacheEvictionTransactionTest.TestConfig.class)
@org.junit.jupiter.api.extension.ExtendWith(SpringExtension.class)
class CacheEvictionTransactionTest {

    /** 全局执行时序记录：commit / rollback / evictRedis:* / send:* / seckillStock:* */
    static final List<String> timeline = new ArrayList<>();

    static final Connection connection = mock(Connection.class);
    static final DataSource dataSource = mock(DataSource.class);
    static final ShopMapper shopMapper = mock(ShopMapper.class);
    static final VoucherMapper voucherMapper = mock(VoucherMapper.class);
    static final ISeckillVoucherService seckillVoucherService = mock(ISeckillVoucherService.class);
    static final StringRedisTemplate stringRedisTemplate = mock(StringRedisTemplate.class);
    static final ValueOperations<String, String> valueOps = mock(ValueOperations.class);
    static final IMultiLevelCacheService multiLevelCacheService = mock(IMultiLevelCacheService.class);
    static final CacheClientUtils cacheClientUtils = mock(CacheClientUtils.class);
    static final RocketMQTemplate rocketMQTemplate = mock(RocketMQTemplate.class);

    static {
        try {
            when(dataSource.getConnection()).thenReturn(connection);
        } catch (SQLException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @Autowired
    private IShopService shopService;
    @Autowired
    private IVoucherService voucherService;
    @Autowired
    private TransactionTemplate transactionTemplate;

    /**
     * 轻量测试上下文：真实业务 Service + 真实事务管理器 + mock 外围依赖。
     * MyBatis-Plus ServiceImpl 的 baseMapper 由 Spring 注入 mock Mapper。
     */
    @Configuration
    @EnableTransactionManagement
    static class TestConfig {

        @Bean
        public DataSource dataSource() {
            return CacheEvictionTransactionTest.dataSource;
        }

        @Bean
        public PlatformTransactionManager transactionManager() {
            return new DataSourceTransactionManager(dataSource());
        }

        @Bean
        public TransactionTemplate transactionTemplate() {
            return new TransactionTemplate(transactionManager());
        }

        @Bean
        public ShopMapper shopMapper() {
            return shopMapper;
        }

        @Bean
        public VoucherMapper voucherMapper() {
            return voucherMapper;
        }

        @Bean
        public ISeckillVoucherService seckillVoucherService() {
            return seckillVoucherService;
        }

        @Bean
        public StringRedisTemplate stringRedisTemplate() {
            return stringRedisTemplate;
        }

        @Bean
        public IMultiLevelCacheService multiLevelCacheService() {
            return multiLevelCacheService;
        }

        @Bean
        public CacheClientUtils cacheClientUtils() {
            return cacheClientUtils;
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

        @Bean
        public ShopServiceImpl shopServiceImpl(ApplicationEventPublisher publisher) {
            return new ShopServiceImpl(stringRedisTemplate(), cacheClientUtils(),
                    multiLevelCacheService(), publisher);
        }

        @Bean
        public VoucherServiceImpl voucherServiceImpl(ApplicationEventPublisher publisher) {
            return new VoucherServiceImpl(seckillVoucherService(), stringRedisTemplate(),
                    multiLevelCacheService(), publisher,
                    new com.fasterxml.jackson.databind.ObjectMapper());
        }
    }

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws SQLException {
        timeline.clear();
        reset(dataSource, connection, shopMapper, voucherMapper, seckillVoucherService,
                stringRedisTemplate, valueOps, multiLevelCacheService, cacheClientUtils,
                rocketMQTemplate);

        when(dataSource.getConnection()).thenReturn(connection);
        // 事务管理器对 Connection 的真实调用点 → 时序标记
        doAnswer(inv -> {
            timeline.add("commit");
            return null;
        }).when(connection).commit();
        doAnswer(inv -> {
            timeline.add("rollback");
            return null;
        }).when(connection).rollback();

        when(stringRedisTemplate.opsForValue()).thenReturn((ValueOperations) valueOps);
        doAnswer(inv -> {
            timeline.add("seckillStock:" + inv.getArgument(0));
            return null;
        }).when(valueOps).set(anyString(), anyString());

        doAnswer(inv -> {
            timeline.add("evictRedis:" + inv.getArgument(0));
            return null;
        }).when(multiLevelCacheService).evictRedisCache(anyString());

        doAnswer(inv -> {
            timeline.add("send:" + inv.getArgument(1));
            return sendResult(SendStatus.SEND_OK);
        }).when(rocketMQTemplate).syncSend(anyString(), anyString());
    }

    private static SendResult sendResult(SendStatus status) {
        SendResult result = new SendResult();
        result.setSendStatus(status);
        result.setMsgId("test-msg-id");
        return result;
    }

    /** timeline 中第一条广播发送记录的下标，无则 -1 */
    private int firstSendIndex() {
        for (int i = 0; i < timeline.size(); i++) {
            if (timeline.get(i).startsWith("send:")) {
                return i;
            }
        }
        return -1;
    }

    // ==================== 商铺更新：提交后失效 ====================

    /**
     * 商铺更新成功：DB 提交后才删除 Redis、发送广播，广播内容携带正确 type/key。
     */
    @Test
    void shopUpdate_commit_evictsRedisAndBroadcastsAfterCommit() {
        when(shopMapper.updateById(any(Shop.class))).thenReturn(1);
        Shop shop = new Shop();
        shop.setId(1L);
        shop.setName("更新后的店名");

        Result result = shopService.updateAndDelete(shop);

        assertEquals(Boolean.TRUE, result.getSuccess());
        int commitIdx = timeline.indexOf("commit");
        int evictIdx = timeline.indexOf("evictRedis:cache:shop:1");
        int sendIdx = firstSendIndex();
        assertTrue(commitIdx >= 0, "事务应真实提交（Connection.commit 被调用）");
        assertTrue(evictIdx > commitIdx,
                "Redis 展示缓存删除必须发生在 DB 提交之后，实际 timeline=" + timeline);
        assertTrue(sendIdx > evictIdx,
                "Caffeine 失效广播应在删 Redis 之后发送，实际 timeline=" + timeline);

        org.mockito.ArgumentCaptor<String> bodyCaptor =
                org.mockito.ArgumentCaptor.forClass(String.class);
        verify(rocketMQTemplate).syncSend(eq("cache-eviction-topic"), bodyCaptor.capture());
        CacheEvictionMessage message = JSONUtil.toBean(bodyCaptor.getValue(), CacheEvictionMessage.class);
        assertEquals("shop", message.getType());
        assertEquals("cache:shop:1", message.getKey());
    }

    /**
     * 商铺更新影响 0 行（id 不存在等）：不发送失效通知，返回业务失败。
     */
    @Test
    void shopUpdate_zeroRows_noEvictionNoBroadcast_failResult() {
        when(shopMapper.updateById(any(Shop.class))).thenReturn(0);
        Shop shop = new Shop();
        shop.setId(999L);

        Result result = shopService.updateAndDelete(shop);

        assertEquals(Boolean.FALSE, result.getSuccess(), "零行更新不应报成功");
        verify(multiLevelCacheService, never()).evictRedisCache(anyString());
        verify(rocketMQTemplate, never()).syncSend(anyString(), anyString());
        assertFalse(firstSendIndex() >= 0, "不应有任何广播发送，实际 timeline=" + timeline);
    }

    /**
     * 商铺更新 DB 异常回滚：不删 Redis、不发广播。
     */
    @Test
    void shopUpdate_rollback_noEvictionNoBroadcast() {
        when(shopMapper.updateById(any(Shop.class))).thenThrow(new RuntimeException("db down"));
        Shop shop = new Shop();
        shop.setId(1L);

        assertThrows(RuntimeException.class, () -> shopService.updateAndDelete(shop));

        assertTrue(timeline.contains("rollback"), "事务应回滚");
        assertFalse(timeline.contains("commit"));
        verify(multiLevelCacheService, never()).evictRedisCache(anyString());
        assertFalse(firstSendIndex() >= 0, "回滚时不应有广播，实际 timeline=" + timeline);
    }

    /**
     * 提交后删 Redis 失败：停止本次广播、记录失败，但不改写已成功提交的业务结果。
     */
    @Test
    void afterCommit_redisDeleteFails_stopsBroadcast_businessResultUntouched() {
        when(shopMapper.updateById(any(Shop.class))).thenReturn(1);
        doThrow(new RuntimeException("redis down"))
                .when(multiLevelCacheService).evictRedisCache(anyString());
        Shop shop = new Shop();
        shop.setId(1L);

        Result result = assertDoesNotThrow(() -> shopService.updateAndDelete(shop),
                "提交后失效失败不应向用户抛出异常/误报回滚");

        assertEquals(Boolean.TRUE, result.getSuccess(), "DB 已提交，业务结果不应被改写为失败");
        assertTrue(timeline.contains("commit"), "DB 应已提交");
        verify(rocketMQTemplate, never()).syncSend(anyString(), anyString());
        assertFalse(firstSendIndex() >= 0, "Redis 删除失败应停止本次广播，实际 timeline=" + timeline);
    }

    /**
     * 提交后广播发送状态非 SEND_OK：不得影响已提交的业务结果，也不得误判发送成功。
     */
    @Test
    void afterCommit_sendNotOk_businessResultUntouched() {
        when(shopMapper.updateById(any(Shop.class))).thenReturn(1);
        doAnswer(inv -> {
            timeline.add("send:" + inv.getArgument(1));
            return sendResult(SendStatus.SLAVE_NOT_AVAILABLE);
        }).when(rocketMQTemplate).syncSend(anyString(), anyString());
        Shop shop = new Shop();
        shop.setId(1L);

        Result result = assertDoesNotThrow(() -> shopService.updateAndDelete(shop));

        assertEquals(Boolean.TRUE, result.getSuccess(), "非 SEND_OK 不应改写已提交的业务结果");
        assertTrue(timeline.contains("commit"));
        assertTrue(firstSendIndex() >= 0, "广播尝试应已发生（识别失败靠发送结果而非异常）");
    }

    // ==================== 新增秒杀券：提交后失效 ====================

    /**
     * 新增秒杀券成功：秒杀库存初始化保持在事务内原位；店铺券列表缓存
     * 的删除和广播发生在 DB 提交之后，广播 type=voucher_shop、key=cache:voucher:shop:{shopId}。
     */
    @Test
    void voucherAdd_commit_seckillStockInTx_voucherShopEvictedAfterCommit() {
        when(voucherMapper.insert(any(Voucher.class))).thenReturn(1);
        when(seckillVoucherService.save(any(SeckillVoucher.class))).thenReturn(true);
        Voucher voucher = new Voucher();
        voucher.setId(10L);
        voucher.setShopId(5L);
        voucher.setStock(100);

        voucherService.addSeckillVoucher(voucher);

        int commitIdx = timeline.indexOf("commit");
        int stockIdx = timeline.indexOf("seckillStock:seckill:stock:10");
        int evictIdx = timeline.indexOf("evictRedis:cache:voucher:shop:5");
        int sendIdx = firstSendIndex();
        assertTrue(commitIdx >= 0, "事务应真实提交");
        assertTrue(stockIdx >= 0 && stockIdx < commitIdx,
                "秒杀预扣库存初始化应保持在事务内原位，实际 timeline=" + timeline);
        assertTrue(evictIdx > commitIdx,
                "店铺券列表缓存删除必须发生在 DB 提交之后，实际 timeline=" + timeline);
        assertTrue(sendIdx > evictIdx, "广播应在删 Redis 之后发送，实际 timeline=" + timeline);

        org.mockito.ArgumentCaptor<String> bodyCaptor =
                org.mockito.ArgumentCaptor.forClass(String.class);
        verify(rocketMQTemplate).syncSend(eq("cache-eviction-topic"), bodyCaptor.capture());
        CacheEvictionMessage message = JSONUtil.toBean(bodyCaptor.getValue(), CacheEvictionMessage.class);
        assertEquals("voucher_shop", message.getType());
        assertEquals("cache:voucher:shop:5", message.getKey());
    }

    /**
     * 新增秒杀券 DB 异常回滚：秒杀库存不写入、不删 Redis、不发广播。
     */
    @Test
    void voucherAdd_rollback_noEvictionNoBroadcast() {
        when(voucherMapper.insert(any(Voucher.class))).thenReturn(1);
        when(seckillVoucherService.save(any(SeckillVoucher.class)))
                .thenThrow(new RuntimeException("db down"));
        Voucher voucher = new Voucher();
        voucher.setId(10L);
        voucher.setShopId(5L);
        voucher.setStock(100);

        assertThrows(RuntimeException.class, () -> voucherService.addSeckillVoucher(voucher));

        assertTrue(timeline.contains("rollback"));
        assertFalse(timeline.contains("commit"));
        assertFalse(timeline.stream().anyMatch(t -> t.startsWith("seckillStock:")),
                "回滚时不应写入秒杀库存，实际 timeline=" + timeline);
        verify(multiLevelCacheService, never()).evictRedisCache(anyString());
        assertFalse(firstSendIndex() >= 0);
    }

    // ==================== 外层事务回滚：事件已发布但不触发 AFTER_COMMIT ====================

    /**
     * 商铺更新：外层 TransactionTemplate 事务先开启，服务事务方法（REQUIRED）加入外层，
     * 事件成功发布后外层事务回滚。
     * 断言真实回滚：无 commit、无展示缓存删除、无广播 —— 发布过的事件不触发 AFTER_COMMIT。
     */
    @Test
    void shopUpdate_outerTransactionRollback_publishedEventNotApplied() {
        when(shopMapper.updateById(any(Shop.class))).thenReturn(1);
        Shop shop = new Shop();
        shop.setId(1L);

        transactionTemplate.execute(status -> {
            Result result = shopService.updateAndDelete(shop);
            assertEquals(Boolean.TRUE, result.getSuccess(), "事务内业务方法应返回成功");
            status.setRollbackOnly();
            return null;
        });

        assertTrue(timeline.contains("rollback"), "外层事务应真实回滚");
        assertFalse(timeline.contains("commit"), "不应有提交，实际 timeline=" + timeline);
        verify(multiLevelCacheService, never()).evictRedisCache(anyString());
        assertFalse(firstSendIndex() >= 0, "回滚后不应有广播，实际 timeline=" + timeline);
    }

    /**
     * 新增秒杀券：外层事务回滚，已发布的事件不触发 AFTER_COMMIT。
     * 注意：seckill:stock:{id} 的 Redis 写入发生在回滚前且普通 Redis 写不随 MySQL
     * 事务回滚（已知边界），本测试如实断言该残留，不声称它随事务回滚。
     */
    @Test
    void voucherAdd_outerTransactionRollback_publishedEventNotApplied_seckillStockRedisWritePersists() {
        when(voucherMapper.insert(any(Voucher.class))).thenReturn(1);
        when(seckillVoucherService.save(any(SeckillVoucher.class))).thenReturn(true);
        Voucher voucher = new Voucher();
        voucher.setId(10L);
        voucher.setShopId(5L);
        voucher.setStock(100);

        transactionTemplate.execute(status -> {
            voucherService.addSeckillVoucher(voucher);
            status.setRollbackOnly();
            return null;
        });

        assertTrue(timeline.contains("rollback"), "外层事务应真实回滚");
        assertFalse(timeline.contains("commit"), "不应有提交，实际 timeline=" + timeline);
        assertTrue(timeline.stream().anyMatch(t -> t.startsWith("seckillStock:")),
                "Redis 秒杀库存写入发生在回滚前且不随 MySQL 事务回滚（已知边界），实际 timeline=" + timeline);
        verify(multiLevelCacheService, never()).evictRedisCache(anyString());
        assertFalse(firstSendIndex() >= 0, "回滚后不应有广播，实际 timeline=" + timeline);
    }
}
