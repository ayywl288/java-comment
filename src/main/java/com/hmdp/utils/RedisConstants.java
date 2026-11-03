package com.hmdp.utils;

public class RedisConstants {
    public static final String LOGIN_CODE_KEY = "login:code:";
    public static final Long LOGIN_CODE_TTL = 2L;
    public static final String LOGIN_USER_KEY = "login:token:";
    public static final Long LOGIN_USER_TTL = 36000L;

    public static final Long CACHE_NULL_TTL = 2L;

    public static final Long CACHE_SHOP_TTL = 30L;
    public static final String CACHE_SHOP_KEY = "cache:shop:";
    public static final String CACHE_VOUCHER_KEY = "cache:voucher:";
    public static final String CACHE_SHOP_TYPE_KEY = "cache:shopType:";

    public static final String LOCK_SHOP_KEY = "lock:shop:";
    public static final Long LOCK_SHOP_TTL = 10L;

    public static final String SECKILL_STOCK_KEY = "seckill:stock:";
    public static final String SECKILL_USERS_KEY = "seckill:users:";
    /** 秒杀事务流水 Key 前缀（Hash，存 voucherId/userId/status/createTime） */
    public static final String SECKILL_TX_KEY = "seckill:tx:";
    /**
     * 秒杀事务流水 TTL（秒）。fix-01 由 900 提升到 86400：取消事实的持久载体是
     * seckill_reconcile_log，本 TTL 只影响快速证据窗口，正确性不依赖它。
     */
    public static final long SECKILL_TX_TTL = 86400L;
    /** 秒杀事务流水 ZSET 时间索引 Key（score=创建时间戳, member=orderId） */
    public static final String SECKILL_TX_ZSET_KEY = "seckill:tx:zset";
    /** 对账滑动窗口（秒）：只处理创建时间 > 5 分钟的订单，给 Consumer 充足处理时间 */
    public static final long RECONCILIATION_WINDOW_SECONDS = 300L;
    /**
     * CANCELLED 状态保留 TTL（秒），供消费端/回查防碰撞校验。
     * 取消的正确性由登记行保证，本 TTL 过期不影响终态裁决。
     */
    public static final long CANCELLED_STATUS_TTL = 86400L;
    /** 补偿库存上界：stock+1 不得溢出 int（Lua 参数校验同步使用）。 */
    public static final long SECKILL_STOCK_UPPER_BOUND = 2147483646L;
    /** 补偿认领租约（秒）：超过该时间未终结的 CANCELLING 由对账通道按租约矩阵处置。 */
    public static final long SECKILL_RECONCILE_LEASE_SECONDS = 300L;
    /** 单任务自动补偿尝试预算：达到后条件转 MANUAL，禁止无限重试。 */
    public static final int SECKILL_RECONCILE_MAX_ATTEMPTS = 5;
    /** rc=3 无证据时的退避基数（秒），按 attempt_count 线性放大。 */
    public static final long SECKILL_RECONCILE_RETRY_BACKOFF_SECONDS = 60L;
    /** 通道二每轮最多处理的登记行数量（超出部分下一轮继续，日志记录数量）。 */
    public static final int SECKILL_RECONCILE_BATCH_SIZE = 200;
    /** 通道三 SCAN 每批 COUNT。 */
    public static final int SECKILL_RECONCILE_SCAN_COUNT = 500;
    /** 通道三低频巡检间隔：每 N 轮对账执行一次（10 分钟/轮 → 默认每小时）。 */
    public static final int SECKILL_RECONCILE_SCAN_EVERY_N_ROUNDS = 6;
    public static final String BLOG_LIKED_KEY = "blog:liked:";
    public static final String COMMON_FOLLOW_KEY = "follows:";
    public static final String FEED_KEY = "feed:";
    public static final String SHOP_GEO_KEY = "shop:geo:";
    public static final String USER_SIGN_KEY = "sign:";

    // ==================== 第二阶段：多级缓存 ====================
    /** RocketMQ 缓存淘汰 Topic（广播模式） */
    public static final String CACHE_EVICTION_TOPIC = "cache-eviction-topic";
    /** 缓存淘汰消费者组 */
    public static final String CACHE_EVICTION_CONSUMER_GROUP = "cache-eviction-consumer-group";
    /** 商铺缓存 Redis TTL（秒） */
    public static final long CACHE_SHOP_REDIS_TTL = 60L;
    /** 优惠券缓存 Redis TTL（秒） */
    public static final long CACHE_VOUCHER_REDIS_TTL = 60L;
    /** 缓存空值哨兵（防穿透）Redis TTL（秒） */
    public static final long CACHE_NULL_REDIS_TTL = 120L;
    /** 防击穿分布式锁 TTL（秒） */
    public static final long CACHE_RECONSTRUCT_LOCK_TTL = 10L;
    /** 防击穿分布式锁前缀 */
    public static final String LOCK_CACHE_RECONSTRUCT_KEY = "lock:cache:reconstruct:";
}
