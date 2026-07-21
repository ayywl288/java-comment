package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.dto.Result;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.Voucher;
import com.hmdp.mapper.VoucherMapper;
import com.hmdp.mq.CacheEvictionProducer;
import com.hmdp.service.IMultiLevelCacheService;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherService;
import com.hmdp.vo.VoucherCacheVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.hmdp.utils.RedisConstants.*;

/**
 * <p>
 * 优惠券服务实现类（第二阶段：多级缓存架构改造）
 * </p>
 *
 * @author 虎哥
 * @author architecture-refactor
 * @since 2021-12-22
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class VoucherServiceImpl extends ServiceImpl<VoucherMapper, Voucher> implements IVoucherService {

    private final ISeckillVoucherService seckillVoucherService;
    private final StringRedisTemplate stringRedisTemplate;
    private final IMultiLevelCacheService multiLevelCacheService;
    private final CacheEvictionProducer cacheEvictionProducer;
    private final ObjectMapper objectMapper;

    // ==================== 第二阶段：多级缓存查询 ====================

    /**
     * 根据店铺 ID 查询该店铺下的所有优惠券（三级缓存：Caffeine → Redis → MySQL）
     * <p>
     * 为什么用 queryCollectionWithMultiLevelCache 而非 queryWithMultiLevelCache？
     * - 一个店铺可能有多张优惠券，返回 {@code List<VoucherCacheVO>}
     * - 普通 {@code Class<T>} 无法表达泛型 List 的内部类型，
     *   必须用 Jackson {@link JavaType} 才能正确反序列化为 {@code List<VoucherCacheVO>}
     * <p>
     * 为什么用独立 cacheType "voucher_shop"？
     * - "voucher" → Redis key: cache:voucher:{voucherId}（单券查询）
     * - "voucher_shop" → Redis key: cache:voucher:shop:{shopId}（店铺券列表）
     * - 两者互不冲突，锁 Key 也隔离
     *
     * @param shopId 店铺 ID
     * @return 优惠券列表
     */
    @Override
    public Result queryVoucherOfShop(Long shopId) {
        // 构建泛型集合的 JavaType，等价于 List<VoucherCacheVO>
        JavaType javaType = objectMapper.getTypeFactory()
                .constructCollectionType(List.class, VoucherCacheVO.class);

        List<VoucherCacheVO> voucherList = multiLevelCacheService.queryCollectionWithMultiLevelCache(
                "voucher_shop",    // Redis key: cache:voucher:shop:{shopId}
                shopId,
                javaType,
                (sid) -> {
                    // 1. 按 shop_id 查 voucher 表
                    List<Voucher> vouchers = query().eq("shop_id", sid).list();
                    if (vouchers == null || vouchers.isEmpty()) {
                        return Collections.emptyList();
                    }

                    // 2. 提取 voucherId 列表，批量查 tb_seckill_voucher（一对一关联）
                    List<Long> voucherIds = vouchers.stream()
                            .map(Voucher::getId)
                            .collect(Collectors.toList());
                    Map<Long, SeckillVoucher> seckillMap = seckillVoucherService
                            .listByIds(voucherIds).stream()
                            .collect(Collectors.toMap(SeckillVoucher::getVoucherId, Function.identity()));

                    // 3. 填充秒杀字段（stock/beginTime/endTime 是 @TableField(exist = false)）
                    for (Voucher v : vouchers) {
                        SeckillVoucher sv = seckillMap.get(v.getId());
                        if (sv != null) {
                            v.setStock(sv.getStock());
                            v.setBeginTime(sv.getBeginTime());
                            v.setEndTime(sv.getEndTime());
                        }
                    }

                    // 4. Entity → 不可变 VO
                    return vouchers.stream()
                            .map(VoucherCacheVO::from)
                            .collect(Collectors.toList());
                },
                CACHE_VOUCHER_REDIS_TTL
        );

        if (voucherList == null || voucherList.isEmpty()) {
            return Result.fail("该店铺暂无优惠券");
        }
        return Result.ok(voucherList);
    }

    // ==================== 写链路：新增 + 缓存淘汰 ====================

    /**
     * 新增秒杀优惠券
     * <p>
     * 写链路顺序：
     * 1. 保存优惠券 + 秒杀信息到 DB
     * 2. 写入库存到 Redis（秒杀专用）
     * 3. 删除该店铺优惠券列表的 L2 Redis 缓存
     * 4. 发送 RocketMQ 广播 → 集群所有节点清除 L1 Caffeine
     *
     * @param voucher 优惠券实体
     */
    @Override
    @Transactional(rollbackFor = Exception.class)
    public void addSeckillVoucher(Voucher voucher) {
        // 1. 保存优惠券
        save(voucher);

        // 2. 保存秒杀信息
        SeckillVoucher seckillVoucher = new SeckillVoucher();
        seckillVoucher.setVoucherId(voucher.getId());
        seckillVoucher.setStock(voucher.getStock());
        seckillVoucher.setBeginTime(voucher.getBeginTime());
        seckillVoucher.setEndTime(voucher.getEndTime());
        seckillVoucherService.save(seckillVoucher);

        // 3. 保存库存到 Redis
        stringRedisTemplate.opsForValue().set(
                SECKILL_STOCK_KEY + voucher.getId(),
                voucher.getStock().toString());

        // 4. 淘汰该店铺的优惠券列表缓存
        Long shopId = voucher.getShopId();
        if (shopId != null) {
            String redisKey = CACHE_VOUCHER_KEY + "shop:" + shopId;
            multiLevelCacheService.evictRedisCache(redisKey);
            cacheEvictionProducer.sendCacheEvictionMessage("voucher_shop", redisKey);
            log.info("优惠券新增完成，店铺缓存已淘汰, voucherId={}, shopId={}", voucher.getId(), shopId);
        }
    }
}
