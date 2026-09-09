package com.hmdp.service.impl;

import cn.hutool.core.util.RandomUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.event.CacheEvictionEvent;
import com.hmdp.service.IMultiLevelCacheService;
import com.hmdp.service.IShopService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.CacheClientUtils;
import com.hmdp.utils.RedisData;
import com.hmdp.utils.SystemConstants;
import com.hmdp.vo.ShopCacheVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.data.geo.Distance;
import org.springframework.data.geo.GeoResult;
import org.springframework.data.geo.GeoResults;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.domain.geo.GeoReference;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.RedisConstants.*;

/**
 * <p>
 *  商铺服务实现类（第二阶段：多级缓存架构改造）
 * </p>
 *
 * @author 虎哥
 * @author architecture-refactor
 * @since 2021-12-22
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ShopServiceImpl extends ServiceImpl<ShopMapper, Shop> implements IShopService {

    private final StringRedisTemplate stringRedisTemplate;
    private final CacheClientUtils cacheClientUtils;
    private final IMultiLevelCacheService multiLevelCacheService;
    private final ApplicationEventPublisher eventPublisher;

    // 线程池
    private static final ExecutorService CACHE_REBUILD_EXECUTOR = Executors.newFixedThreadPool(10);

    // ==================== 第二阶段：多级缓存查询 ====================

    /**
     * 根据 id 查询商铺信息（三级缓存：Caffeine → Redis → MySQL）
     * <p>
     * 与旧版的区别：
     * - 旧版：Redis → MySQL（单级缓存）
     * - 新版：Caffeine(L1) → Redis(L2) → MySQL(L3)，L1 命中 < 1μs
     * <p>
     * 返回 ShopCacheVO（不可变对象），防止业务代码篡改缓存引用。
     *
     * @param id 商铺 id
     * @return 商铺详情数据（不可变 VO）
     */
    @Override
    public Result queryById(Long id) {
        // 使用三级缓存查询，dbFallback 负责 Entity → VO 转换
        ShopCacheVO shopVO = multiLevelCacheService.queryWithMultiLevelCache(
                "shop",
                id,
                ShopCacheVO.class,
                (sid) -> {
                    // DB 回调查询 + 实体转 VO
                    Shop shop = getById(sid);
                    if (shop == null) {
                        return null;
                    }
                    return ShopCacheVO.from(shop);
                },
                CACHE_SHOP_REDIS_TTL
        );

        if (shopVO == null) {
            return Result.fail("店铺不存在");
        }
        return Result.ok(shopVO);
    }

    // ==================== 写链路：更新 + 双级缓存失效 ====================

    /**
     * 更新商铺信息并淘汰缓存
     * <p>
     * 执行顺序（关键！）：
     * 1. 更新 MySQL（事务内）
     * 2. 发布缓存失效事件 —— 事务提交后由 {@link com.hmdp.event.CacheEvictionListener} 执行：
     *    先删 Redis（L2 立即生效），再发送 RocketMQ 广播通知集群所有节点清除 Caffeine（L1）
     * <p>
     * 为什么失效操作放在事务提交后？
     * - 提交前删缓存/发广播：若事务随后回滚，其他请求会回填"被误删前的旧数据"，
     *   广播还会让各节点清掉本应继续有效的缓存
     * - 提交后执行：保证失效动作只发生在数据真正变更之后；提交后失败仅记录，
     *   不改变已成功提交的业务结果
     * <p>
     * 为什么先删 Redis 再发广播？
     * - Redis 是共享的，立即删除确保任何节点读请求不会再读到旧 Redis 数据
     * - 广播是异步的，可能有延迟
     * <p>
     * 已知边界（本机制不消除）：
     * - 普通 Redis 写入不随 MySQL 事务自动回滚（本方法只发布事件、不写 Redis，无此问题，
     *   但同事务内的其他 Redis 写需自行注意）
     * - Redis 删除失败会停止本次广播，Redis 旧值残留至其自身 TTL 自然过期
     * - "DB 提交完成 → 缓存删除"窗口内，并发读可能将旧值回填进 Redis/Caffeine
     * - 广播丢失不自动重试；各节点 Caffeine 旧值最多驻留至自身 expireAfterWrite(8s)
     *   自然过期 —— 8s 只是单节点本地缓存的驻留上限，不能保证整个系统 8s 内一致
     */
    @Override
    @Transactional(rollbackFor = Exception.class)
    public Result updateAndDelete(Shop shop) {
        Long id = shop.getId();
        if (id == null) {
            return Result.fail("店铺 id 不能为空");
        }

        // 1. 更新 MySQL；影响 0 行视为失败，不发送失效通知
        boolean updated = updateById(shop);
        if (!updated) {
            log.warn("商铺 DB 更新影响 0 行，跳过缓存失效, id={}", id);
            return Result.fail("店铺不存在或数据未变更");
        }
        log.info("商铺 DB 更新完成, id={}", id);

        // 2. 发布失效事件：事务提交后才会执行删 Redis + 广播（事务回滚则不执行）
        String redisKey = CACHE_SHOP_KEY + id;
        eventPublisher.publishEvent(new CacheEvictionEvent("shop", redisKey));

        return Result.ok();
    }

    // ==================== 旧版方法（保留兼容） ====================

    /**
     * 处理缓存击穿1: 互斥锁（保留供参考，第二阶段不再使用）
     */
    /*
    public Shop queryHandlingBreakdownWithMutex (Long id) {
        String shopRedis = stringRedisTemplate.opsForValue().get(CACHE_SHOP_KEY + id);
        if (StrUtil.isNotBlank(shopRedis)) {
            return JSONUtil.toBean(shopRedis, Shop.class);
        }
        Shop shopDB;
        try {
            if (!tryLock(LOCK_SHOP_KEY + id)) {
                Thread.sleep(50);
                return queryHandlingBreakdownWithMutex(id);
            }
            shopRedis = stringRedisTemplate.opsForValue().get(CACHE_SHOP_KEY + id);
            if (StrUtil.isNotBlank(shopRedis)) {
                return JSONUtil.toBean(shopRedis, Shop.class);
            }
            shopDB = getById(id);
            if (shopDB == null) {
                return null;
            }
            stringRedisTemplate.opsForValue().set(CACHE_SHOP_KEY + id, JSONUtil.toJsonStr(shopDB), CACHE_SHOP_TTL, TimeUnit.MINUTES);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        } finally {
            unlock(LOCK_SHOP_KEY + id);
        }
        return shopDB;
    }
    */

    // ==================== GEO 相关 ====================

    @Override
    public Result queryShopByType(Integer typeId, Integer current, Double x, Double y) {
        // 1. 若未传地址参数 直接返回
        if (x != null || y != null) {
            // 根据类型分页查询
            Page<Shop> page = query()
                    .eq("type_id", typeId)
                    .page(new Page<>(current, SystemConstants.DEFAULT_PAGE_SIZE));
            // 返回数据
            return Result.ok(page.getRecords());
        }
        // 2. 构造分页参数
        int begin = (current - 1) * SystemConstants.DEFAULT_PAGE_SIZE;
        int end = current * SystemConstants.DEFAULT_PAGE_SIZE;
        // 3. 查询距离
        GeoResults<RedisGeoCommands.GeoLocation<String>> geoResults = stringRedisTemplate.opsForGeo().search(
                SHOP_GEO_KEY + typeId,
                GeoReference.fromCoordinate(x, y),
                new Distance(5000),
                RedisGeoCommands.GeoSearchCommandArgs.newGeoSearchArgs().includeDistance().limit(end)
        );
        if (geoResults == null) {
            return Result.ok();
        }
        // 4. 提取数据
        List<GeoResult<RedisGeoCommands.GeoLocation<String>>> content = geoResults.getContent();
        if (content.size() <= begin) {
            return Result.ok(Collections.emptyList());
        }
        List<String> ids = new ArrayList<>(content.size());
        Map<String, Distance> distanceMap = new HashMap<>(content.size());
        content.stream().skip(begin).forEach(r -> {
            String idStr = r.getContent().getName();
            ids.add(idStr);
            Distance distance = r.getDistance();
            distanceMap.put(idStr, distance);
        });
        // 5. 根据店铺 ID 查询店铺数据
        String idsStr = StrUtil.join(",", ids);
        List<Shop> shops = query().in("id", ids).last("ORDER BY FIELD(id," + idsStr + ")").list();
        for (Shop shop : shops) {
            shop.setDistance(distanceMap.get(shop.getId().toString()).getValue());
        }
        return Result.ok(shops);
    }
}
