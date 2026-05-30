-- 比较锁是否被当前线程持有
if (redis.call('GET', KEYS[1]) == ARGV[1]) then
    -- 释放锁
    return redis.call('DEL', KEYS[1])
end
return 0