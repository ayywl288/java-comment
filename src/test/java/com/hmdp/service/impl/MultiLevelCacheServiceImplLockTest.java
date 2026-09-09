package com.hmdp.service.impl;

import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.hmdp.exception.CacheReconstructException;
import com.hmdp.vo.ShopCacheVO;
import com.hmdp.vo.VoucherCacheVO;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link MultiLevelCacheServiceImpl} 重建锁有界等待与受控故障测试（cache-fix-03）
 * <p>
 * 通过同包可见字段注入小预算/短休眠（{@code lockWaitBudgetNanos}、{@code retrySleepMillis}），
 * 以可控时间快速耗尽预算，避免长时间 sleep 与脆弱的毫秒级时长断言——
 * 断言只针对行为：异常类型、DB 回调次数、锁交互、返回值。
 * <p>
 * 覆盖矩阵（单实体 + 泛型集合对称）：
 * - 持续锁竞争预算耗尽：快速失败、不查 DB、不解锁、有重试
 * - 等待后 L2 命中数据 / 空值哨兵：不再抢锁、不查 DB
 * - 抢锁中断：恢复中断标记、不回源、不解锁
 * - 锁服务故障 / Redis 读取故障：快速失败，不无锁回源
 * - 持锁后 Double Check 命中数据：不查 DB、解锁一次
 * - DB 异常：原样传播、仅一次调用、锁正确释放
 * - 缓存写入失败：不重复查 DB，返回已获得的业务结论
 * - 解锁失败：不掩盖返回结果，也不掩盖原始异常
 * <p>
 * cache-fix-03-r1 补充：
 * - 重检 Redis 消耗完剩余预算：不再开始下一次抢锁（单实体 + 集合，可控时钟）
 * - 持锁 Double Check 期间被中断：回源前终止、标记保留、锁经 finally 释放（单实体 + 集合）
 * - 重试休眠被中断：恢复标记、不再抢锁、不回源
 * - 所有权检查（isHeldByCurrentThread）抛异常：不掩盖已获得的结果，也不掩盖原始异常
 * <p>
 * 纯 Mockito 单元测试，不依赖真实 MySQL / Redis / RocketMQ。
 */
class MultiLevelCacheServiceImplLockTest {

    private static final String SHOP_KEY = "cache:shop:1";
    private static final String VOUCHER_SHOP_KEY = "cache:voucher:shop:1";
    private static final String NULL_SENTINEL_REDIS = "\0NULL\0";
    private static final String LOCK_KEY_PREFIX = "lock:cache:reconstruct:";

    private StringRedisTemplate stringRedisTemplate;
    private ValueOperations<String, String> valueOps;
    private RedissonClient redissonClient;
    private RLock lock;

    private Cache<String, Object> shopCache;
    private Cache<String, Object> voucherCache;

    private ObjectMapper objectMapper;
    private MultiLevelCacheServiceImpl service;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws Exception {
        valueOps = mock(ValueOperations.class);
        stringRedisTemplate = mock(StringRedisTemplate.class);
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOps);

        lock = mock(RLock.class);
        redissonClient = mock(RedissonClient.class);
        when(redissonClient.getLock(anyString())).thenReturn(lock);
        when(lock.isHeldByCurrentThread()).thenReturn(true);

        shopCache = Caffeine.newBuilder().build();
        voucherCache = Caffeine.newBuilder().build();

        objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());

        service = new MultiLevelCacheServiceImpl(
                shopCache, voucherCache, Caffeine.newBuilder().build(),
                stringRedisTemplate, redissonClient, objectMapper);

        // 可控时间：预算 200ms、休眠 5ms —— 快速耗尽预算，无长睡、无毫秒级断言
        service.lockWaitBudgetNanos = TimeUnit.MILLISECONDS.toNanos(200);
        service.retrySleepMillis = 5;

        // 清理用例 4 恢复的中断标记对后续用例的干扰
        Thread.interrupted();
    }

    private ShopCacheVO shopVO() {
        return new ShopCacheVO(1L, "测试商铺", 15L, "a.jpg", "陆家嘴", "南京路 1 号",
                121.5, 31.2, 50L, 100, 200, 45, "10:00-22:00", 0.0);
    }

    private VoucherCacheVO voucherVO(Long id) {
        return new VoucherCacheVO(id, 1L, "测试券", "副标题", "规则说明",
                1000L, 5000L, 1, 1, 10,
                LocalDateTime.of(2026, 1, 1, 0, 0), LocalDateTime.of(2026, 12, 31, 23, 59));
    }

    private JavaType voucherListJavaType() {
        return objectMapper.getTypeFactory()
                .constructCollectionType(List.class, VoucherCacheVO.class);
    }

    // ==================== 单实体：预算耗尽与重试路径 ====================

    /**
     * 持续锁竞争预算耗尽：抛 CacheReconstructException（不返回 null 冒充不存在）、
     * 不查 DB、从未持锁故不解锁、确有多次抢锁重试。
     */
    @Test
    void singleEntity_budgetExhausted_failsFast_noDbNoUnlock() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(false);
        when(valueOps.get(SHOP_KEY)).thenReturn(null);
        AtomicInteger dbCalls = new AtomicInteger();

        CacheReconstructException ex = assertThrows(CacheReconstructException.class,
                () -> service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                        id -> {
                            dbCalls.incrementAndGet();
                            return shopVO();
                        },
                        60L));

        assertTrue(ex.getMessage().contains(SHOP_KEY), "异常应携带缓存 key");
        assertEquals(0, dbCalls.get(), "预算耗尽不应回源 DB");
        verify(lock, never()).unlock();
        verify(redissonClient, atLeast(2)).getLock(LOCK_KEY_PREFIX + SHOP_KEY);
    }

    /**
     * 抢锁失败 → 重检 L2 命中正常数据：直接返回，不再抢锁、不查 DB。
     */
    @Test
    void singleEntity_contentionThenL2HitData_returnsWithoutSecondLock() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(false);
        when(valueOps.get(SHOP_KEY)).thenReturn(null).thenReturn(objectMapper.writeValueAsString(shopVO()));
        AtomicInteger dbCalls = new AtomicInteger();

        ShopCacheVO result = service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return shopVO();
                },
                60L);

        assertEquals(shopVO(), result);
        assertEquals(0, dbCalls.get());
        verify(redissonClient, times(1)).getLock(anyString());
        verify(lock, never()).unlock();
    }

    /**
     * 抢锁失败 → 重检 L2 命中空值哨兵：返回"不存在"，不查 DB，L1 已回填哨兵。
     */
    @Test
    void singleEntity_contentionThenL2NullSentinel_returnsNullNoDb() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(false);
        when(valueOps.get(SHOP_KEY)).thenReturn(null).thenReturn(NULL_SENTINEL_REDIS);
        AtomicInteger dbCalls = new AtomicInteger();

        ShopCacheVO result = service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return shopVO();
                },
                60L);

        assertNull(result);
        assertEquals(0, dbCalls.get());
        verify(redissonClient, times(1)).getLock(anyString());
        assertNotNull(shopCache.getIfPresent(SHOP_KEY), "重检命中哨兵应回填 L1");
    }

    /**
     * 抢锁等待被中断：恢复中断标记、抛 CacheReconstructException 终止（不回源 DB）、不解锁。
     */
    @Test
    void singleEntity_tryLockInterrupted_restoresFlag_noDbNoUnlock() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenThrow(new InterruptedException());
        when(valueOps.get(SHOP_KEY)).thenReturn(null);
        AtomicInteger dbCalls = new AtomicInteger();

        assertThrows(CacheReconstructException.class,
                () -> service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                        id -> {
                            dbCalls.incrementAndGet();
                            return shopVO();
                        },
                        60L));

        assertTrue(Thread.interrupted(), "应恢复中断标记（同时清理标记）");
        assertEquals(0, dbCalls.get(), "中断后不应访问数据库");
        verify(lock, never()).unlock();
    }

    // ==================== 单实体：受控故障策略 ====================

    /**
     * 锁服务故障：快速失败，不无锁直接回源 DB。
     */
    @Test
    void singleEntity_lockServiceFails_failsFast_noDb() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenThrow(new RuntimeException("redisson down"));
        when(valueOps.get(SHOP_KEY)).thenReturn(null);
        AtomicInteger dbCalls = new AtomicInteger();

        assertThrows(CacheReconstructException.class,
                () -> service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                        id -> {
                            dbCalls.incrementAndGet();
                            return shopVO();
                        },
                        60L));

        assertEquals(0, dbCalls.get(), "锁服务故障不应无锁回源 DB");
        verify(lock, never()).unlock();
    }

    /**
     * Redis 读取故障：快速失败（发生在抢锁之前），不无锁直接回源 DB。
     */
    @Test
    void singleEntity_redisReadFails_failsFast_noDb() throws Exception {
        when(valueOps.get(SHOP_KEY)).thenThrow(new RuntimeException("redis connection refused"));
        AtomicInteger dbCalls = new AtomicInteger();

        assertThrows(CacheReconstructException.class,
                () -> service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                        id -> {
                            dbCalls.incrementAndGet();
                            return shopVO();
                        },
                        60L));

        assertEquals(0, dbCalls.get(), "Redis 故障不应无锁回源 DB");
        verify(redissonClient, never()).getLock(anyString());
    }

    /**
     * 持锁后 DB 异常：原始异常原样传播（不包装、不吞），DB 仅调用一次，锁正常释放。
     */
    @Test
    void singleEntity_dbFails_propagates_singleDbCall_lockReleased() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(valueOps.get(SHOP_KEY)).thenReturn(null);
        AtomicInteger dbCalls = new AtomicInteger();

        IllegalStateException dbError = new IllegalStateException("db boom");
        IllegalStateException thrown = assertThrows(IllegalStateException.class,
                () -> service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                        id -> {
                            dbCalls.incrementAndGet();
                            throw dbError;
                        },
                        60L));

        assertEquals(dbError, thrown, "应原样传播 DB 原始异常");
        assertEquals(1, dbCalls.get(), "DB 异常不应触发第二次查询");
        verify(lock).unlock();
    }

    /**
     * 已查到数据但缓存写入失败（Redis set 抛异常）：仍返回该结果，不重复查 DB。
     */
    @Test
    void singleEntity_cacheRealWriteFails_stillReturnsDbValue() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(valueOps.get(SHOP_KEY)).thenReturn(null);
        doThrow(new RuntimeException("redis set failed")).when(valueOps).set(anyString(), anyString(), anyLong(), any(TimeUnit.class));
        AtomicInteger dbCalls = new AtomicInteger();
        ShopCacheVO vo = shopVO();

        ShopCacheVO result = service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return vo;
                },
                60L);

        assertEquals(vo, result, "缓存写失败不应把已获得的数据变成失败");
        assertEquals(1, dbCalls.get(), "缓存写失败不应触发第二次 DB 查询");
        verify(lock).unlock();
    }

    /**
     * DB 确认不存在但哨兵写入失败：仍返回"不存在"结论，不重复查 DB。
     */
    @Test
    void singleEntity_nullSentinelWriteFails_stillReturnsNull() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(valueOps.get(SHOP_KEY)).thenReturn(null);
        doThrow(new RuntimeException("redis set failed")).when(valueOps).set(anyString(), anyString(), anyLong(), any(TimeUnit.class));
        AtomicInteger dbCalls = new AtomicInteger();

        ShopCacheVO result = service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return null;
                },
                60L);

        assertNull(result, "哨兵写失败不应把已确认的'不存在'变成异常");
        assertEquals(1, dbCalls.get());
        verify(lock).unlock();
    }

    /**
     * 解锁失败不应把已获得的正常结果变成失败。
     */
    @Test
    void singleEntity_unlockFails_doesNotMaskResult() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(valueOps.get(SHOP_KEY)).thenReturn(null);
        doThrow(new RuntimeException("unlock failed")).when(lock).unlock();
        AtomicInteger dbCalls = new AtomicInteger();
        ShopCacheVO vo = shopVO();

        ShopCacheVO result = service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return vo;
                },
                60L);

        assertEquals(vo, result, "解锁失败不应改写已获得的结果");
        assertEquals(1, dbCalls.get());
    }

    /**
     * 解锁失败不应掩盖 try 块中的原始业务异常。
     */
    @Test
    void singleEntity_unlockFails_doesNotMaskOriginalException() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(valueOps.get(SHOP_KEY)).thenReturn(null);
        doThrow(new RuntimeException("unlock failed")).when(lock).unlock();

        IllegalStateException dbError = new IllegalStateException("db boom");
        IllegalStateException thrown = assertThrows(IllegalStateException.class,
                () -> service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                        id -> {
                            throw dbError;
                        },
                        60L));

        assertEquals(dbError, thrown, "解锁失败不应掩盖原始 DB 异常");
    }

    /**
     * 成功持锁后 Double Check 命中正常数据：不查 DB、解锁一次。
     */
    @Test
    void singleEntity_lockedThenDoubleCheckHitsData_noDb() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(valueOps.get(SHOP_KEY)).thenReturn(null).thenReturn(objectMapper.writeValueAsString(shopVO()));
        AtomicInteger dbCalls = new AtomicInteger();

        ShopCacheVO result = service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return shopVO();
                },
                60L);

        assertEquals(shopVO(), result);
        assertEquals(0, dbCalls.get());
        verify(lock).unlock();
    }

    // ==================== 集合：对称关键分支 ====================

    /**
     * 集合查询：持续锁竞争预算耗尽 → 快速失败、不查 DB、不解锁。
     */
    @Test
    void collection_budgetExhausted_failsFast_noDbNoUnlock() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(false);
        when(valueOps.get(VOUCHER_SHOP_KEY)).thenReturn(null);
        AtomicInteger dbCalls = new AtomicInteger();

        CacheReconstructException ex = assertThrows(CacheReconstructException.class,
                () -> service.queryCollectionWithMultiLevelCache("voucher_shop", 1L, voucherListJavaType(),
                        id -> {
                            dbCalls.incrementAndGet();
                            return null;
                        },
                        60L));

        assertTrue(ex.getMessage().contains(VOUCHER_SHOP_KEY));
        assertEquals(0, dbCalls.get());
        verify(lock, never()).unlock();
        verify(redissonClient, atLeast(2)).getLock(LOCK_KEY_PREFIX + VOUCHER_SHOP_KEY);
    }

    /**
     * 集合查询：抢锁失败 → 重检 L2 命中正常数据 → 返回，不再抢锁、不查 DB。
     */
    @Test
    void collection_contentionThenL2HitData_returnsWithoutSecondLock() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(false);
        List<VoucherCacheVO> vos = Arrays.asList(voucherVO(10L));
        when(valueOps.get(VOUCHER_SHOP_KEY)).thenReturn(null).thenReturn(objectMapper.writeValueAsString(vos));
        AtomicInteger dbCalls = new AtomicInteger();

        List<VoucherCacheVO> result = service.queryCollectionWithMultiLevelCache("voucher_shop", 1L, voucherListJavaType(),
                id -> {
                    dbCalls.incrementAndGet();
                    return vos;
                },
                60L);

        assertEquals(vos, result);
        assertEquals(0, dbCalls.get());
        verify(redissonClient, times(1)).getLock(anyString());
        verify(lock, never()).unlock();
    }

    /**
     * 集合查询：抢锁失败 → 重检 L2 命中空值哨兵 → 返回"不存在"，不查 DB。
     */
    @Test
    void collection_contentionThenL2NullSentinel_returnsNullNoDb() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(false);
        when(valueOps.get(VOUCHER_SHOP_KEY)).thenReturn(null).thenReturn(NULL_SENTINEL_REDIS);
        AtomicInteger dbCalls = new AtomicInteger();

        List<VoucherCacheVO> result = service.queryCollectionWithMultiLevelCache("voucher_shop", 1L, voucherListJavaType(),
                id -> {
                    dbCalls.incrementAndGet();
                    return null;
                },
                60L);

        assertNull(result);
        assertEquals(0, dbCalls.get());
        verify(redissonClient, times(1)).getLock(anyString());
        assertNotNull(voucherCache.getIfPresent(VOUCHER_SHOP_KEY));
    }

    /**
     * 集合查询：Redis 读取故障 → 快速失败，不无锁回源。
     */
    @Test
    void collection_redisReadFails_failsFast_noDb() throws Exception {
        when(valueOps.get(VOUCHER_SHOP_KEY)).thenThrow(new RuntimeException("redis connection refused"));
        AtomicInteger dbCalls = new AtomicInteger();

        assertThrows(CacheReconstructException.class,
                () -> service.queryCollectionWithMultiLevelCache("voucher_shop", 1L, voucherListJavaType(),
                        id -> {
                            dbCalls.incrementAndGet();
                            return null;
                        },
                        60L));

        assertEquals(0, dbCalls.get());
        verify(redissonClient, never()).getLock(anyString());
    }

    /**
     * 集合查询：持锁后 DB 异常 → 原样传播、仅一次调用、锁释放。
     */
    @Test
    void collection_dbFails_propagates_singleDbCall_lockReleased() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(valueOps.get(VOUCHER_SHOP_KEY)).thenReturn(null);
        AtomicInteger dbCalls = new AtomicInteger();

        IllegalStateException dbError = new IllegalStateException("db boom");
        IllegalStateException thrown = assertThrows(IllegalStateException.class,
                () -> service.queryCollectionWithMultiLevelCache("voucher_shop", 1L, voucherListJavaType(),
                        id -> {
                            dbCalls.incrementAndGet();
                            throw dbError;
                        },
                        60L));

        assertEquals(dbError, thrown);
        assertEquals(1, dbCalls.get());
        verify(lock).unlock();
    }

    /**
     * 集合查询：已查到结果但缓存写入失败 → 仍返回结果，不重复查 DB。
     */
    @Test
    void collection_cacheWriteFails_returnsDbValue() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(valueOps.get(VOUCHER_SHOP_KEY)).thenReturn(null);
        doThrow(new RuntimeException("redis set failed")).when(valueOps).set(anyString(), anyString(), anyLong(), any(TimeUnit.class));
        AtomicInteger dbCalls = new AtomicInteger();
        List<VoucherCacheVO> vos = Arrays.asList(voucherVO(10L));

        List<VoucherCacheVO> result = service.queryCollectionWithMultiLevelCache("voucher_shop", 1L, voucherListJavaType(),
                id -> {
                    dbCalls.incrementAndGet();
                    return vos;
                },
                60L);

        assertEquals(vos, result);
        assertEquals(1, dbCalls.get());
        verify(lock).unlock();
    }

    // ==================== 哨兵协议与参数传递回归 ====================

    /**
     * 抢锁等待受剩余预算约束：传给 tryLock 的 waitTime 不会超过总预算对应的毫秒数
     * （预算 200ms → waitTime < 1000ms 单次上限），验证预算真实进入锁参数。
     */
    @Test
    void tryLockWaitTime_constrainedByRemainingBudget() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(false);
        when(valueOps.get(SHOP_KEY)).thenReturn(null);

        assertThrows(CacheReconstructException.class,
                () -> service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                        id -> null, 60L));

        // 每次抢锁的 waitTime 都应 ≤ 预算毫秒数（200ms），而非单次上限 1000ms
        verify(lock, atLeast(2)).tryLock(org.mockito.ArgumentMatchers.longThat(
                arg -> arg > 0 && arg <= 200), eq(TimeUnit.MILLISECONDS));
    }

    // ==================== cache-fix-03-r1：预算复算时机与中断检查 ====================

    /**
     * 第一次抢锁失败后，重检 L2 的 Redis 读本身耗时超过剩余预算：
     * 剩余预算必须在重检缓存与取得锁对象之后重新计算 —— 耗尽则不再开始下一次抢锁。
     * <p>
     * 可控时钟：注入 fake 单调时钟，重检 Redis 读时推进 150ms（> 100ms 总预算），
     * 与审查复现（100ms 预算 + 250ms Redis 延迟）等效但无真实等待；
     * 断言全部为异常类型与交互次数，不依赖精确耗时。
     */
    @Test
    void singleEntity_budgetExhaustedAfterRecheck_neverStartsSecondTryLock() throws Exception {
        service.lockWaitBudgetNanos = TimeUnit.MILLISECONDS.toNanos(100);
        AtomicLong fakeNow = new AtomicLong(0);
        service.nanoTimeSource = fakeNow::get;

        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(false);
        AtomicInteger redisReads = new AtomicInteger();
        when(valueOps.get(SHOP_KEY)).thenAnswer(inv -> {
            // 第 2 次 Redis 读 = 抢锁失败后的 L2 重检：模拟其耗时 150ms，超过 100ms 总预算
            if (redisReads.incrementAndGet() == 2) {
                fakeNow.addAndGet(TimeUnit.MILLISECONDS.toNanos(150));
            }
            return null;  // 始终 MISS
        });
        AtomicInteger dbCalls = new AtomicInteger();

        CacheReconstructException ex = assertThrows(CacheReconstructException.class,
                () -> service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                        id -> {
                            dbCalls.incrementAndGet();
                            return shopVO();
                        },
                        60L));

        assertTrue(ex.getMessage().contains(SHOP_KEY), "异常应携带缓存 key");
        assertEquals(0, dbCalls.get(), "预算耗尽不应回源 DB");
        verify(lock, times(1)).tryLock(anyLong(), any(TimeUnit.class));
        verify(redissonClient, times(2)).getLock(LOCK_KEY_PREFIX + SHOP_KEY);
        verify(lock, never()).unlock();
    }

    /**
     * 集合查询对称场景：重检 Redis 消耗完剩余预算 → 不再开始下一次抢锁、不回源。
     */
    @Test
    void collection_budgetExhaustedAfterRecheck_neverStartsSecondTryLock() throws Exception {
        service.lockWaitBudgetNanos = TimeUnit.MILLISECONDS.toNanos(100);
        AtomicLong fakeNow = new AtomicLong(0);
        service.nanoTimeSource = fakeNow::get;

        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(false);
        AtomicInteger redisReads = new AtomicInteger();
        when(valueOps.get(VOUCHER_SHOP_KEY)).thenAnswer(inv -> {
            if (redisReads.incrementAndGet() == 2) {
                fakeNow.addAndGet(TimeUnit.MILLISECONDS.toNanos(150));
            }
            return null;
        });
        AtomicInteger dbCalls = new AtomicInteger();

        CacheReconstructException ex = assertThrows(CacheReconstructException.class,
                () -> service.queryCollectionWithMultiLevelCache("voucher_shop", 1L, voucherListJavaType(),
                        id -> {
                            dbCalls.incrementAndGet();
                            return null;
                        },
                        60L));

        assertTrue(ex.getMessage().contains(VOUCHER_SHOP_KEY));
        assertEquals(0, dbCalls.get());
        verify(lock, times(1)).tryLock(anyLong(), any(TimeUnit.class));
        verify(redissonClient, times(2)).getLock(LOCK_KEY_PREFIX + VOUCHER_SHOP_KEY);
        verify(lock, never()).unlock();
    }

    /**
     * 持锁 Double Check 期间被中断（Redis 二次查询返回 MISS 且已置中断标记）：
     * 回源 DB 前检测到中断必须终止 —— 不查 DB、保留中断标记、经 finally 正确释放锁。
     */
    @Test
    void singleEntity_interruptDuringDoubleCheck_terminatesBeforeDb_flagPreserved() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        // 第 1 次 = 初始 L2 查询（MISS）；第 2 次 = 持锁 Double Check：置中断标记并返回 MISS
        when(valueOps.get(SHOP_KEY)).thenReturn(null).thenAnswer(inv -> {
            Thread.currentThread().interrupt();
            return null;
        });
        AtomicInteger dbCalls = new AtomicInteger();

        assertThrows(CacheReconstructException.class,
                () -> service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                        id -> {
                            dbCalls.incrementAndGet();
                            return shopVO();
                        },
                        60L));

        assertEquals(0, dbCalls.get(), "回源前检测到中断，DB 不应被调用");
        assertTrue(Thread.currentThread().isInterrupted(), "中断标记应保留（不被吞掉/清除）");
        verify(lock).unlock();
        Thread.interrupted();  // 清理标记，避免影响后续用例
    }

    /**
     * 集合查询对称场景：持锁 Double Check 期间被中断 → 回源前终止、标记保留、锁释放。
     */
    @Test
    void collection_interruptDuringDoubleCheck_terminatesBeforeDb_flagPreserved() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(valueOps.get(VOUCHER_SHOP_KEY)).thenReturn(null).thenAnswer(inv -> {
            Thread.currentThread().interrupt();
            return null;
        });
        AtomicInteger dbCalls = new AtomicInteger();

        assertThrows(CacheReconstructException.class,
                () -> service.queryCollectionWithMultiLevelCache("voucher_shop", 1L, voucherListJavaType(),
                        id -> {
                            dbCalls.incrementAndGet();
                            return null;
                        },
                        60L));

        assertEquals(0, dbCalls.get());
        assertTrue(Thread.currentThread().isInterrupted(), "中断标记应保留");
        verify(lock).unlock();
        Thread.interrupted();
    }

    /**
     * 重试休眠被中断：抢锁失败的同时中断标记已置位 → Thread.sleep 立即抛
     * InterruptedException（确定性触发，无时序依赖）→ 恢复标记并终止：
     * 不再抢锁、不回源、不解锁。
     */
    @Test
    void singleEntity_retrySleepInterrupted_restoresFlag_noSecondTryLock() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenAnswer(inv -> {
            // 抢锁失败的同时置中断标记：紧随其后的重试休眠会立即抛 InterruptedException
            Thread.currentThread().interrupt();
            return false;
        });
        when(valueOps.get(SHOP_KEY)).thenReturn(null);
        AtomicInteger dbCalls = new AtomicInteger();

        assertThrows(CacheReconstructException.class,
                () -> service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                        id -> {
                            dbCalls.incrementAndGet();
                            return shopVO();
                        },
                        60L));

        assertTrue(Thread.interrupted(), "休眠中断应恢复中断标记（断言并清理）");
        assertEquals(0, dbCalls.get(), "中断后不应回源 DB");
        verify(lock, times(1)).tryLock(anyLong(), any(TimeUnit.class));
        verify(lock, never()).unlock();
    }

    /**
     * 释放锁时所有权检查（isHeldByCurrentThread）本身抛异常：只记录、不向上传播 ——
     * 已获得的正常结果不被掩盖成失败。
     * （releaseLockQuietly 为单实体/集合两条链路共享，单实体覆盖即可覆盖同一实现）
     */
    @Test
    void singleEntity_ownershipCheckThrows_doesNotMaskResult() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(valueOps.get(SHOP_KEY)).thenReturn(null);
        when(lock.isHeldByCurrentThread()).thenThrow(new RuntimeException("redisson down"));
        AtomicInteger dbCalls = new AtomicInteger();
        ShopCacheVO vo = shopVO();

        ShopCacheVO result = service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return vo;
                },
                60L);

        assertEquals(vo, result, "所有权检查异常不应把已获得的结果变成失败");
        assertEquals(1, dbCalls.get());
    }

    /**
     * 释放锁时所有权检查抛异常且 try 块中已有原始 DB 异常：
     * 原始异常原样传播，不被所有权检查/unlock 异常掩盖（同一共享实现）。
     */
    @Test
    void singleEntity_ownershipCheckThrows_doesNotMaskOriginalException() throws Exception {
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(valueOps.get(SHOP_KEY)).thenReturn(null);
        when(lock.isHeldByCurrentThread()).thenThrow(new RuntimeException("redisson down"));

        IllegalStateException dbError = new IllegalStateException("db boom");
        IllegalStateException thrown = assertThrows(IllegalStateException.class,
                () -> service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class,
                        id -> {
                            throw dbError;
                        },
                        60L));

        assertEquals(dbError, thrown, "所有权检查/unlock 异常不应掩盖原始 DB 异常");
    }
}
