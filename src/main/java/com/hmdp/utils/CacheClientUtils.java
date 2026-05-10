package com.hmdp.utils;

import cn.hutool.core.util.RandomUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

@Component
@RequiredArgsConstructor
public class CacheClientUtils {

    private final StringRedisTemplate stringRedisTemplate;

    // 线程池
    private static final ExecutorService CACHE_REBUILD_EXECUTOR = Executors.newFixedThreadPool(10);

    // 创建普通缓存
    public void set(String key, Object value, Long expireTime, TimeUnit timeUnit) {
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(value), expireTime, timeUnit);
    }

    // 解决了缓存穿透 雪崩的查询
    public <R,ID> R queryHandlingPenetrationAndAvalanche
    (String keyPrefix, ID id, Class<R> type, Function<ID, R> dbFallback, Long expireTime, TimeUnit timeUnit) {
        String key = keyPrefix + id;
        String json = stringRedisTemplate.opsForValue().get(key);
        if (StrUtil.isNotBlank(json)) {
            return JSONUtil.toBean(json, type);
        }
        if ("".equals(json)) {
            return null;
        }
        R rDB = dbFallback.apply(id);
        if (rDB == null) {
            // 解决缓存穿透
            this.set(keyPrefix + id, "", RedisConstants.CACHE_NULL_TTL, timeUnit);
            return null;
        }
        // 随机值解决缓存雪崩
        long offset = RandomUtil.randomLong(expireTime / 10);
        this.set(keyPrefix + id, rDB, expireTime + offset, timeUnit);
        return rDB;
    }

    // 利用互斥锁解决缓存击穿的查询递归法
    public <R,ID> R queryHandlingBreakdownWithMutexRecursion
    (String keyPrefix, ID id, Class<R> type, Function<ID, R> dbFallback, String lockKey, Long expireTime, TimeUnit timeUnit) {
        String key = keyPrefix + id;
        String json = stringRedisTemplate.opsForValue().get(key);
        if (StrUtil.isNotBlank(json)) {
            return JSONUtil.toBean(json, type);
        }
        R rDB;
        try {
            // 尝试获取互斥锁
            if (!tryLock(lockKey)) {
                Thread.sleep(50);
                return queryHandlingBreakdownWithMutexRecursion(keyPrefix, id, type, dbFallback, lockKey, expireTime, timeUnit);
            }
            // doubleCheck 防止缓存已更新
            json = stringRedisTemplate.opsForValue().get(key);
            if (StrUtil.isNotBlank(json)) {
                return JSONUtil.toBean(json, type);
            }
            rDB = dbFallback.apply(id);
            if (rDB == null) {
                return null;
            }
            this.set(keyPrefix + id, JSONUtil.toJsonStr(rDB), expireTime, timeUnit);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        } finally {
            unlock(lockKey);
        }
        return rDB;
    }

    // 利用互斥锁解决缓存击穿的查询迭代法
    public <R,ID> R queryHandlingBreakdownWithMutexIteration(String keyPrefix, ID id, Class<R> type, Function<ID, R> dbFallback, String lockKey, Long expireTime, TimeUnit timeUnit) {
        String key = keyPrefix + id;
        while (true) { // 使用死循环配合 break/return
            String json = stringRedisTemplate.opsForValue().get(key);
            if (StrUtil.isNotBlank(json)) {
                return JSONUtil.toBean(json, type);
            }
            if (tryLock(lockKey)) {
                try {
                    // Double Check
                    json = stringRedisTemplate.opsForValue().get(key);
                    if (StrUtil.isNotBlank(json)) return JSONUtil.toBean(json, type);
                    R rDB = dbFallback.apply(id);
                    if (rDB == null) {
                        return null;
                    }
                    this.set(key, rDB, expireTime, timeUnit);
                    return rDB;
                } finally {
                    unlock(lockKey);
                }
            }
            // 获取锁失败，休眠后进入下一次循环
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
    }

    // 创建逻辑过期缓存
    public void setWithLogicalExpireTime(String key, Object value, Long expireTime, TimeUnit timeUnit) {
        RedisData redisData = new RedisData();
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(timeUnit.toSeconds(expireTime)));
        redisData.setData(value);
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(redisData));
    }

    // 利用逻辑过期解决缓存击穿的查询
    public <R,ID> R queryHandlingBreakdownWithLogicalExpireTime
    (String keyPrefix, ID id, Class<R> type, Function<ID, R> dbFallback, String lockKey, Long expireTime, TimeUnit timeUnit) {
        String key = keyPrefix + id;
        String json = stringRedisTemplate.opsForValue().get(key);
        if (StrUtil.isBlank(json)) {
            return null;
        }
        RedisData redisData = JSONUtil.toBean(json, RedisData.class);
        LocalDateTime expireTimeRedis = redisData.getExpireTime();
        R r = JSONUtil.toBean((JSONObject) redisData.getData(), type);
        if (expireTimeRedis.isAfter(LocalDateTime.now())) {
            return r;
        }
        if (tryLock(lockKey)) {
            // doubleCheck
            redisData = JSONUtil.toBean(json, RedisData.class);
            expireTimeRedis = redisData.getExpireTime();
            r = JSONUtil.toBean((JSONObject) redisData.getData(), type);
            if (expireTimeRedis.isAfter(LocalDateTime.now())) {
                return r;
            }
            CACHE_REBUILD_EXECUTOR.submit(() -> {
                try {
                    R rDB = dbFallback.apply(id);
                    setWithLogicalExpireTime(key, rDB, expireTime, timeUnit);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    unlock(lockKey);
                }
            });
        }
        return r;
    }

    // 获取互斥锁
    public boolean tryLock(String lockKey) {
        Boolean flag = stringRedisTemplate.opsForValue().setIfAbsent(lockKey, "1", 10L, TimeUnit.SECONDS);
        return Boolean.TRUE.equals(flag);
    }
    // 解锁
    public void unlock(String lockKey) {
        stringRedisTemplate.delete(lockKey);
    }

}
