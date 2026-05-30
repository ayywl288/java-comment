package com.hmdp.utils;

import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

@Component
@RequiredArgsConstructor
public class GlobalIdGenerator {

    private final StringRedisTemplate stringRedisTemplate;

    private final Long BEGIN_TIMESTAMP = 1704067200L;

    public Long nextId(String keyPrefix) {
        // 获取时间戳差值
        LocalDateTime currentTimeStamp = LocalDateTime.now();
        long timestampGap = currentTimeStamp.toEpochSecond(ZoneOffset.UTC) - BEGIN_TIMESTAMP;
        // 以每天为基准 建立自增序列号
        String date = currentTimeStamp.format(DateTimeFormatter.ofPattern("yyyy:MM:dd"));
        long count = stringRedisTemplate.opsForValue().increment("incr:" + keyPrefix + ":" + date);
        return timestampGap << 32 | count;
    }

}
