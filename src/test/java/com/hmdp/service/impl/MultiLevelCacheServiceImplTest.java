package com.hmdp.service.impl;

import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link MultiLevelCacheServiceImpl} 单元测试
 * <p>
 * 纯 Mockito 单元测试，不依赖真实 MySQL / Redis / RocketMQ：
 * - StringRedisTemplate / ValueOperations / RedissonClient / RLock 全部 mock
 * - Caffeine 使用真实实例（内存缓存，验证回填与 L1 命中）
 * - ObjectMapper 使用真实实例（注册 JavaTimeModule，与生产 Spring 注入行为一致）
 * <p>
 * 核心验证点（对应修复目标）：
 * 1. Redis 命中空值哨兵 → 返回业务上的"不存在"（null），不获取重建锁、不调用 DB 回调、回填 L1 哨兵
 * 2. 获取重建锁后的 Double Check 命中空值哨兵 → 停止回源并正确释放锁
 * 3. Redis 命中正常数据 → 正常反序列化、回填 L1、返回
 * 4. 真实未命中 → 查 DB 并回填两级缓存
 * 5. L1 命中空值哨兵 → 不再访问 Redis / DB
 * 6. 集合查询的对应分支；空集合是合法缓存结果，不得误判为未命中
 * <p>
 * 验证手段：用 DB 回调调用次数、锁交互（getLock/tryLock/unlock）和返回值断言行为，
 * 而非仅断言返回 null。
 */
class MultiLevelCacheServiceImplTest {

    private static final String SHOP_KEY = "cache:shop:1";
    private static final String VOUCHER_SHOP_KEY = "cache:voucher:shop:1";
    /** 与 MultiLevelCacheServiceImpl.NULL_SENTINEL_REDIS 保持一致的 Redis 空值哨兵 */
    private static final String NULL_SENTINEL_REDIS = "\0NULL\0";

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
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(lock.isHeldByCurrentThread()).thenReturn(true);

        shopCache = Caffeine.newBuilder().build();
        voucherCache = Caffeine.newBuilder().build();

        objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());

        service = new MultiLevelCacheServiceImpl(
                shopCache, voucherCache,
                stringRedisTemplate, redissonClient, objectMapper);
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

    // ==================== 单实体：空值哨兵命中（修复目标） ====================

    /**
     * L1 未命中、Redis 命中空值哨兵：
     * 必须返回业务上的"不存在"（null），不获取重建锁、不调用 DB 回调，并回填 L1 哨兵。
     */
    @Test
    void singleEntity_redisNullSentinelHit_shouldNotQueryDb() {
        when(valueOps.get(SHOP_KEY)).thenReturn(NULL_SENTINEL_REDIS);
        AtomicInteger dbCalls = new AtomicInteger();

        ShopCacheVO result = service.queryWithMultiLevelCache(
                "shop", 1L, ShopCacheVO.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return null;
                },
                60L);

        assertNull(result);
        assertEquals(0, dbCalls.get(), "Redis 命中空值哨兵时不应查询数据库");
        verifyNoInteractions(redissonClient);
        assertNotNull(shopCache.getIfPresent(SHOP_KEY), "应回填 Caffeine 空值哨兵");
    }

    /**
     * 第一次 Redis 未命中、获取重建锁后 Double Check 命中空值哨兵：
     * 必须停止回源（不查 DB），并正确释放锁。
     */
    @Test
    void singleEntity_nullSentinelInDoubleCheck_shouldStopAndUnlock() throws Exception {
        when(valueOps.get(SHOP_KEY)).thenReturn(null).thenReturn(NULL_SENTINEL_REDIS);
        AtomicInteger dbCalls = new AtomicInteger();

        ShopCacheVO result = service.queryWithMultiLevelCache(
                "shop", 1L, ShopCacheVO.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return null;
                },
                60L);

        assertNull(result);
        assertEquals(0, dbCalls.get(), "Double Check 命中空值哨兵后不应查询数据库");
        verify(redissonClient).getLock("lock:cache:reconstruct:" + SHOP_KEY);
        verify(lock).tryLock(1000L, TimeUnit.MILLISECONDS);
        verify(lock).unlock();
        verify(lock, never()).forceUnlock();
    }

    // ==================== 单实体：回归保护（修复前后行为都应正确） ====================

    /**
     * L1 命中空值哨兵（由上一次查询写入）：不再访问 Redis、不再查 DB。
     */
    @Test
    void singleEntity_localNullSentinelHit_shouldNotTouchRedisOrDb() {
        when(valueOps.get(SHOP_KEY)).thenReturn(null);
        AtomicInteger dbCalls = new AtomicInteger();

        // 第一次查询：Redis / DB 均未命中（DB 不存在）→ 写入空值哨兵
        ShopCacheVO first = service.queryWithMultiLevelCache(
                "shop", 1L, ShopCacheVO.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return null;
                },
                60L);
        assertNull(first);
        assertEquals(1, dbCalls.get());
        verify(valueOps).set(eq(SHOP_KEY), eq(NULL_SENTINEL_REDIS), anyLong(), eq(TimeUnit.SECONDS));

        // 第二次查询：L1 命中哨兵，不应再查 Redis / DB
        ShopCacheVO second = service.queryWithMultiLevelCache(
                "shop", 1L, ShopCacheVO.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return null;
                },
                60L);
        assertNull(second);
        assertEquals(1, dbCalls.get(), "L1 命中空值哨兵不应再查 DB");
        // 第一次查询触发 L2 查询 + 锁内 Double Check 共 2 次 get；第二次查询 0 次
        verify(valueOps, times(2)).get(SHOP_KEY);
    }

    /**
     * Redis 命中正常数据：反序列化返回、回填 L1，第二次查询走 L1（不再访问 Redis）。
     */
    @Test
    void singleEntity_redisHit_returnsValueAndBackfillsL1() throws Exception {
        String json = objectMapper.writeValueAsString(shopVO());
        when(valueOps.get(SHOP_KEY)).thenReturn(json);
        AtomicInteger dbCalls = new AtomicInteger();

        ShopCacheVO first = service.queryWithMultiLevelCache(
                "shop", 1L, ShopCacheVO.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return null;
                },
                60L);
        assertEquals(shopVO(), first);
        assertEquals(0, dbCalls.get(), "Redis 命中正常数据时不应查询数据库");

        ShopCacheVO second = service.queryWithMultiLevelCache(
                "shop", 1L, ShopCacheVO.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return null;
                },
                60L);
        assertEquals(shopVO(), second);
        verify(valueOps, times(1)).get(SHOP_KEY);
        verifyNoInteractions(redissonClient);
    }

    /**
     * 真实未命中（L1 / L2 / Double Check 均未命中）：查 DB 一次，回填 Redis + L1，返回 DB 值。
     */
    @Test
    void singleEntity_realMiss_queriesDbAndBackfills() throws Exception {
        when(valueOps.get(SHOP_KEY)).thenReturn(null);
        ShopCacheVO vo = shopVO();
        AtomicInteger dbCalls = new AtomicInteger();

        ShopCacheVO result = service.queryWithMultiLevelCache(
                "shop", 1L, ShopCacheVO.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return vo;
                },
                60L);

        assertEquals(1, dbCalls.get(), "真实未命中应查询数据库一次");
        assertSame(vo, result);
        verify(valueOps).set(eq(SHOP_KEY), eq(objectMapper.writeValueAsString(vo)),
                anyLong(), eq(TimeUnit.SECONDS));
        assertSame(vo, shopCache.getIfPresent(SHOP_KEY));
    }

    // ==================== 集合：空值哨兵命中（修复目标） ====================

    /**
     * 集合查询：L1 未命中、Redis 命中空值哨兵 → 不获取重建锁、不调用 DB 回调、回填 L1 哨兵。
     */
    @Test
    void collection_redisNullSentinelHit_shouldNotQueryDb() {
        when(valueOps.get(VOUCHER_SHOP_KEY)).thenReturn(NULL_SENTINEL_REDIS);
        AtomicInteger dbCalls = new AtomicInteger();

        List<VoucherCacheVO> result = service.queryCollectionWithMultiLevelCache(
                "voucher_shop", 1L, voucherListJavaType(),
                id -> {
                    dbCalls.incrementAndGet();
                    return null;
                },
                60L);

        assertNull(result);
        assertEquals(0, dbCalls.get(), "集合查询命中空值哨兵时不应查询数据库");
        verifyNoInteractions(redissonClient);
        assertNotNull(voucherCache.getIfPresent(VOUCHER_SHOP_KEY), "应回填 Caffeine 空值哨兵");
    }

    /**
     * 集合查询：第一次 Redis 未命中、获取锁后 Double Check 命中空值哨兵 → 停止回源并释放锁。
     */
    @Test
    void collection_nullSentinelInDoubleCheck_shouldStopAndUnlock() throws Exception {
        when(valueOps.get(VOUCHER_SHOP_KEY)).thenReturn(null).thenReturn(NULL_SENTINEL_REDIS);
        AtomicInteger dbCalls = new AtomicInteger();

        List<VoucherCacheVO> result = service.queryCollectionWithMultiLevelCache(
                "voucher_shop", 1L, voucherListJavaType(),
                id -> {
                    dbCalls.incrementAndGet();
                    return null;
                },
                60L);

        assertNull(result);
        assertEquals(0, dbCalls.get(), "集合 Double Check 命中空值哨兵后不应查询数据库");
        verify(redissonClient).getLock("lock:cache:reconstruct:" + VOUCHER_SHOP_KEY);
        verify(lock).tryLock(1000L, TimeUnit.MILLISECONDS);
        verify(lock).unlock();
    }

    // ==================== 集合：回归保护 ====================

    /**
     * 空集合是合法缓存结果：Redis 中 "[]" 应视为命中（返回空列表），不得误判为未命中回源 DB。
     */
    @Test
    void collection_emptyListInRedis_isValidHit() {
        when(valueOps.get(VOUCHER_SHOP_KEY)).thenReturn("[]");
        AtomicInteger dbCalls = new AtomicInteger();

        List<VoucherCacheVO> result = service.queryCollectionWithMultiLevelCache(
                "voucher_shop", 1L, voucherListJavaType(),
                id -> {
                    dbCalls.incrementAndGet();
                    return null;
                },
                60L);

        assertNotNull(result, "空集合应视为命中，而不是未命中");
        assertTrue(result.isEmpty());
        assertEquals(0, dbCalls.get(), "空集合命中时不应查询数据库");
        verifyNoInteractions(redissonClient);
    }

    /**
     * 集合查询：Redis 命中正常数据 → 正确反序列化泛型集合，不查 DB。
     */
    @Test
    void collection_redisHit_deserializesWithoutDb() throws Exception {
        List<VoucherCacheVO> vos = Arrays.asList(voucherVO(10L), voucherVO(11L));
        when(valueOps.get(VOUCHER_SHOP_KEY)).thenReturn(objectMapper.writeValueAsString(vos));
        AtomicInteger dbCalls = new AtomicInteger();

        List<VoucherCacheVO> result = service.queryCollectionWithMultiLevelCache(
                "voucher_shop", 1L, voucherListJavaType(),
                id -> {
                    dbCalls.incrementAndGet();
                    return null;
                },
                60L);

        assertEquals(vos, result);
        assertEquals(0, dbCalls.get());
        verifyNoInteractions(redissonClient);
    }

    /**
     * 集合查询：真实未命中 → 查 DB 一次，回填 Redis + L1。
     */
    @Test
    void collection_realMiss_queriesDbAndBackfills() throws Exception {
        when(valueOps.get(VOUCHER_SHOP_KEY)).thenReturn(null);
        List<VoucherCacheVO> vos = Arrays.asList(voucherVO(10L));
        AtomicInteger dbCalls = new AtomicInteger();

        List<VoucherCacheVO> result = service.queryCollectionWithMultiLevelCache(
                "voucher_shop", 1L, voucherListJavaType(),
                id -> {
                    dbCalls.incrementAndGet();
                    return vos;
                },
                60L);

        assertEquals(1, dbCalls.get());
        assertEquals(vos, result);
        verify(valueOps).set(eq(VOUCHER_SHOP_KEY), eq(objectMapper.writeValueAsString(vos)),
                anyLong(), eq(TimeUnit.SECONDS));
        assertNotNull(voucherCache.getIfPresent(VOUCHER_SHOP_KEY));
    }

    // ==================== 本地失效：正常值与空值哨兵共用业务缓存 ====================

    /**
     * evictLocalCache 必须清除业务缓存中的正常值与空值哨兵（两者共用同一缓存，无独立哨兵缓存）：
     * - 正常值：L2 命中回填 L1 → 失效后 L1 清空
     * - 空哨兵：DB 确认不存在写入 L1 → 失效后 L1 清空，后续查询重新走 L2/DB
     */
    @Test
    void evictLocalCache_clearsBothNormalValueAndNullSentinel() throws Exception {
        // 1) 正常值：L2 命中回填 L1
        when(valueOps.get(SHOP_KEY)).thenReturn(objectMapper.writeValueAsString(shopVO()));
        service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class, id -> null, 60L);
        assertNotNull(shopCache.getIfPresent(SHOP_KEY), "L2 命中应回填 L1");

        service.evictLocalCache("shop", SHOP_KEY);
        assertNull(shopCache.getIfPresent(SHOP_KEY), "失效应清除业务缓存中的正常值");

        // 2) 空值哨兵：DB 确认不存在 → 哨兵写入业务缓存（与正常值共用）
        when(valueOps.get(SHOP_KEY)).thenReturn(null);
        service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class, id -> null, 60L);
        assertNotNull(shopCache.getIfPresent(SHOP_KEY), "空值哨兵应写入业务缓存（与正常值共用）");

        service.evictLocalCache("shop", SHOP_KEY);
        assertNull(shopCache.getIfPresent(SHOP_KEY), "失效应清除业务缓存中的空值哨兵");

        // 3) 失效后再次查询：哨兵已清除，应重新走 L2 → DB 并重建哨兵
        AtomicInteger dbCalls = new AtomicInteger();
        service.queryWithMultiLevelCache("shop", 1L, ShopCacheVO.class, id -> {
            dbCalls.incrementAndGet();
            return null;
        }, 60L);
        assertEquals(1, dbCalls.get(), "失效后查询应重新回源 DB");
        assertNotNull(shopCache.getIfPresent(SHOP_KEY), "回源后应重建哨兵");
    }
}
