package com.hmdp.service.impl;

import cn.hutool.core.util.RandomUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.service.IShopService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.CacheClientUtils;
import com.hmdp.utils.RedisData;
import com.hmdp.utils.SystemConstants;
import lombok.RequiredArgsConstructor;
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
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
@RequiredArgsConstructor
public class ShopServiceImpl extends ServiceImpl<ShopMapper, Shop> implements IShopService {

    private final StringRedisTemplate stringRedisTemplate;

    private final CacheClientUtils cacheClientUtils;

    // 线程池
    private static final ExecutorService CACHE_REBUILD_EXECUTOR = Executors.newFixedThreadPool(10);
    /**
     * 根据id查询商铺信息
     * @param id 商铺id
     * @return 商铺详情数据
     */
    @Override
    public Result queryById(Long id) {
//        Shop shop = cacheClientUtils.queryHandlingBreakdownWithLogicalExpireTime(CACHE_SHOP_KEY, id, Shop.class, this::getById, LOCK_SHOP_KEY, 30L, TimeUnit.MINUTES);
        Shop shop = cacheClientUtils.queryHandlingPenetrationAndAvalanche(CACHE_SHOP_KEY, id, Shop.class, this::getById, CACHE_SHOP_TTL, TimeUnit.MINUTES);
        if (shop == null) {
            return Result.fail("店铺不存在");
        }
        return Result.ok(shop);
    }
    /*// 处理缓存击穿1: 互斥锁
    public Shop queryHandlingBreakdownWithMutex (Long id) {
        String shopRedis = stringRedisTemplate.opsForValue().get(CACHE_SHOP_KEY + id);
        // 查到直接返回
        if (StrUtil.isNotBlank(shopRedis)) {
            return JSONUtil.toBean(shopRedis, Shop.class);
        }
        Shop shopDB;
        try {
            // 查不到需要尝试获取锁
            if (!tryLock(LOCK_SHOP_KEY + id)) {
                Thread.sleep(50);
                return queryHandlingBreakdownWithMutex(id);
            }
            // 获取到锁
            // 首先doubleCheck 防止缓存已经重新写入
            shopRedis = stringRedisTemplate.opsForValue().get(CACHE_SHOP_KEY + id);
            if (StrUtil.isNotBlank(shopRedis)) {
                return JSONUtil.toBean(shopRedis, Shop.class);
            }
            // 正常查询数据库 并更新redis缓存
            shopDB = getById(id);
            // Thread.sleep(100);
            if (shopDB == null) {
                return null;
            }
            stringRedisTemplate.opsForValue().set(CACHE_SHOP_KEY + id, JSONUtil.toJsonStr(shopDB), CACHE_SHOP_TTL, TimeUnit.MINUTES);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        } finally {
            // 解锁
            unlock(LOCK_SHOP_KEY + id);
        }
        return shopDB;
    }
    // 处理缓存击穿2: 逻辑过期
    public Shop queryHandlingBreakdownWithLogicalExpiration(Long id) {
        // 1. 从redis查询
        String shopRedis = stringRedisTemplate.opsForValue().get(CACHE_SHOP_KEY + id);
        if (StrUtil.isBlank(shopRedis)) {
            return null;
        }
        // 2. 序列化JSON字符串
        RedisData redisData = JSONUtil.toBean(shopRedis, RedisData.class);
        Shop shop = JSONUtil.toBean((JSONObject) redisData.getData(), Shop.class);
        LocalDateTime expireTime = redisData.getExpireTime();
        // 3. 判断是否过期
        if (expireTime.isAfter(LocalDateTime.now())) {
            // 没过期直接返回
            return shop;
        }
        // 4. 获取互斥锁
        if (tryLock(LOCK_SHOP_KEY + id)) {
            // doubleCheck 防止缓存已经重新写入
            shopRedis = stringRedisTemplate.opsForValue().get(CACHE_SHOP_KEY + id);
            redisData = JSONUtil.toBean(shopRedis, RedisData.class);
            expireTime = redisData.getExpireTime();
            shop = JSONUtil.toBean((JSONObject) redisData.getData(), Shop.class);
            if (expireTime.isAfter(LocalDateTime.now())) {
                return shop;
            }
            CACHE_REBUILD_EXECUTOR.submit(() -> {
                try {
                    preCache(id, 10L);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                } finally {
                    unlock(LOCK_SHOP_KEY + id);
                }
            });
        }
        return shop;
    }

    // 处理缓存穿透和雪崩
    public Shop queryHandlingPenetrationAndAvalanche(Long id) {
        String key = CACHE_SHOP_KEY + id;
        // 1. 从redis查询
        String shopRedis = stringRedisTemplate.opsForValue().get(key);
        if (StrUtil.isNotBlank(shopRedis)) {
            return JSONUtil.toBean(shopRedis, Shop.class);
        }
        // 判断value是否为空 若为空则返回失败结果 防止缓存穿透
        if ("".equals(shopRedis)) {
            return null;
        }
        // 2. 从数据库查询
        Shop shop = getById(id);
        if (shop == null) {
            // 写入空值 防止缓存穿透
            stringRedisTemplate.opsForValue().set(key, "", CACHE_NULL_TTL, TimeUnit.MINUTES);
            return null;
        }
        // 3. 若查到则写入redis
        // 设置过期时间偏移量 防止缓存雪崩
        long offset = RandomUtil.randomLong(5);
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(shop), CACHE_SHOP_TTL + offset, TimeUnit.MINUTES);
        // 4. 返回结果
        return shop;
    }

    // 尝试获取锁
    public boolean tryLock(String key) {
        Boolean flag = stringRedisTemplate.opsForValue().setIfAbsent(key, "1", LOCK_SHOP_TTL, TimeUnit.SECONDS);
        // 若redis出现异常如连接失败、超时、或操作被中断等 自动拆箱可能返回null 造成NPE
        return Boolean.TRUE.equals(flag);
    }

    // 解锁
    public void unlock(String key) {
        stringRedisTemplate.delete(key);
    }

    // 模拟缓存预热
    public void preCache(Long id, Long logicalExpireTime) throws InterruptedException {
        // 1. 查数据库
        Shop shop = getById(id);
        if (shop == null) {
            return;
        }
        // 2. 封装逻辑过期时间
        RedisData redisData = new RedisData();
        redisData.setData(shop);
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(logicalExpireTime));
        // 3. 写入缓存
        Thread.sleep(200);
        stringRedisTemplate.opsForValue().set(CACHE_SHOP_KEY + id, JSONUtil.toJsonStr(redisData));
    }*/

    /**
     * 更新并删除缓存
     */
    @Override
    @Transactional(rollbackFor = Exception.class)
    public Result updateAndDelete(Shop shop) {
        Long id = shop.getId();
        if (id == null) {
            return Result.fail("店铺id不能为空");
        }
        // 1. 更新数据库
        updateById(shop);
        // 2. 删除缓存
        stringRedisTemplate.delete(CACHE_SHOP_KEY + id);
        // 3. 返回结果
        return Result.ok();
    }

    @Override
    public Result queryShopByType(Integer typeId, Integer current, Double x, Double y) {
        // 1. 若未传地址参数 直接返回
        if (x == null || y == null) {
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
            // 提取店铺ID
            String idStr = r.getContent().getName();
            ids.add(idStr);
            // 保存店铺距离
            Distance distance = r.getDistance();
            distanceMap.put(idStr, distance);
        });
        // 5. 根据店铺ID查询店铺数据
        String idsStr = StrUtil.join(",", ids);
        List<Shop> shops = query().in("id", ids).last("ORDER BY FIELD(id," + idsStr + ")").list();
        for (Shop shop : shops) {
            shop.setDistance(distanceMap.get(shop.getId().toString()).getValue());
        }
        return Result.ok(shops);
    }
}
