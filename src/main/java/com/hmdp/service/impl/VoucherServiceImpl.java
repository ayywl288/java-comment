package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.dto.Result;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.Voucher;
import com.hmdp.event.CacheEvictionEvent;
import com.hmdp.mapper.VoucherMapper;
import com.hmdp.service.IMultiLevelCacheService;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherService;
import com.hmdp.vo.VoucherCacheVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.ApplicationEventPublisher;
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
    private final ApplicationEventPublisher eventPublisher;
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
     * 1. 保存优惠券 + 秒杀信息到 DB（事务内）
     * 2. 写入库存到 Redis（秒杀预扣库存，非展示缓存；保持事务内原位不动）。
     *    注意：普通 Redis 写入不随 MySQL 事务自动回滚 —— 若事务随后回滚，
     *    该库存 key 已写入 Redis 且不会消失，与 DB 的不一致可能持续残留，
     *    当前无自动恢复保证，属已知边界
     * 3. 发布缓存失效事件 —— 事务提交后由 {@link com.hmdp.event.CacheEvictionListener}
     *    删除该店铺优惠券列表的 L2 Redis 缓存，并发送 RocketMQ 广播清除各节点 L1 Caffeine
     * <p>
     * 失效操作放在事务提交后，避免 DB 回滚时展示缓存已被误删/误广播；提交后失效失败
     * 仅记录日志，不抛给调用方（此时 DB 已提交）。Redis 删除失败或广播丢失不自动重试，
     * 各节点 Caffeine 旧值最多驻留至自身 expireAfterWrite(8s) 自然过期 —— 8s 只是
     * 单节点本地缓存的驻留上限，不能保证整个系统 8s 内一致。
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

        // 3. 保存库存到 Redis（秒杀预扣库存，非展示缓存，保持事务内原位不动）
        stringRedisTemplate.opsForValue().set(
                SECKILL_STOCK_KEY + voucher.getId(),
                voucher.getStock().toString());

        // 4. 发布失效事件：事务提交后淘汰该店铺的优惠券列表缓存（展示缓存）
        Long shopId = voucher.getShopId();
        if (shopId != null) {
            String redisKey = CACHE_VOUCHER_KEY + "shop:" + shopId;
            eventPublisher.publishEvent(new CacheEvictionEvent("voucher_shop", redisKey));
            log.info("优惠券新增完成，店铺缓存失效事件已发布, voucherId={}, shopId={}", voucher.getId(), shopId);
        }
    }
}
