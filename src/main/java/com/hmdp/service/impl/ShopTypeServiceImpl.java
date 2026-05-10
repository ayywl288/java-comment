package com.hmdp.service.impl;

import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.util.RandomUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.ShopType;
import com.hmdp.mapper.ShopTypeMapper;
import com.hmdp.service.IShopTypeService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.hmdp.utils.RedisConstants.CACHE_SHOP_TYPE_KEY;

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
public class ShopTypeServiceImpl extends ServiceImpl<ShopTypeMapper, ShopType> implements IShopTypeService {

    private final StringRedisTemplate stringRedisTemplate;
    /**
     * 查询商铺类型列表
     * @return 商铺类型列表
     */
    /*@Override
    public Result queryTypeList() {
        String key = CACHE_SHOP_TYPE_KEY;
        // 1. 从redis查询
        List<String> typeListRedis = stringRedisTemplate.opsForList().range(key, 0, -1);
        // 2. 查到直接返回
        if (CollUtil.isNotEmpty(typeListRedis)) {
            List<ShopType> typeList = typeListRedis.stream()
                    .map(s -> JSONUtil.toBean(s, ShopType.class))
                    .collect(Collectors.toList());
            return Result.ok(typeList);
        }
        // 3. 否则查询数据库
        List<ShopType> typeListDB = query().orderByAsc("sort").list();
        if (CollUtil.isEmpty(typeListDB)) {
            return Result.fail("分类不存在");
        }
        // 4. 查到则写入redis
        List<String> typeStrList = typeListDB.stream()
                .map(JSONUtil::toJsonStr)
                .collect(Collectors.toList());
        // 5. 先删除redis集合的旧数据
        stringRedisTemplate.delete(key);
        // 6. 再写入新数据
        stringRedisTemplate.opsForList().rightPushAll(key, typeStrList);
        // 7. 设置过期时间
        stringRedisTemplate.expire(key, 30L, TimeUnit.MINUTES);
        return Result.ok(typeListDB);
    }*/

    /**
     * 查询商铺类型列表
     * @return 商铺类型列表
     */
    @Override
    public Result queryTypeList() {
        // 首先从redis中查询数据
        String typeRedis = stringRedisTemplate.opsForValue().get(CACHE_SHOP_TYPE_KEY);
        // 判断value是否为空
        if (StrUtil.isNotBlank(typeRedis)) {
            // 转换为ShopType列表并返回
            return Result.ok(JSONUtil.toList(typeRedis, ShopType.class));
        }
        // 若value为 "" 直接返回失败 防止不存在的查询请求再次打到数据库
        if ("".equals(typeRedis)) {
            return Result.fail("分类不存在");
        }
        // 此时代表redis中数据不存在 则需查询数据库
        List<ShopType> typeListDB = query().orderByAsc("sort").list();
        if (CollUtil.isEmpty(typeListDB)) {
            // 若数据库中数据不存在 为防止缓存穿透 需向redis写入一个空字符串 并设置过期时间
            stringRedisTemplate.opsForValue().set(CACHE_SHOP_TYPE_KEY, "", 2L, TimeUnit.MINUTES);
            return Result.fail("分类不存在");
        }
        // 若数据库中数据存在 则写入redis并返回
        // 创建一个随机时间 避免缓存雪崩
        long ttl = 30L + RandomUtil.randomLong(5);
        stringRedisTemplate.opsForValue().set(CACHE_SHOP_TYPE_KEY, JSONUtil.toJsonStr(typeListDB), ttl, TimeUnit.MINUTES);
        return Result.ok(typeListDB);
    }
}