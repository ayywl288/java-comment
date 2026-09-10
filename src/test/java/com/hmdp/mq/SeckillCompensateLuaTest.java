package com.hmdp.mq;

import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * {@code seckill_compensate_v2.lua} 补偿契约冻结测试（seckill-fix-02）。
 * <p>
 * 覆盖矩阵：
 * - 首次成功：库存恰 +1、用户成员移除、CANCELLED/TTL 正确、本单索引删除
 * - 完整成功后重放 / 两个客户端竞争：只有一次库存增加（重放 rc=1 零写入）
 * - CANCELLED（rc=1）、ORDERED（rc=2）、tx 缺失/未知/空/缺失字段（rc=3）：对应码且零写入
 * - 身份不符/身份字段缺失（rc=4）、错误键类型（stock=list、tx=string、users=string、zset=string）、
 *   非整数/负数库存、stock+1 超上界、无效 TTL：拒绝且逐键前后不变
 * - SUCCESS 但 users 不含该用户 / users 键缺失 / 仅含其他成员：rc=5、零写入
 * - 索引缺失或索引不含本单：不妨碍完整预扣的补偿
 * - 终态重放（用户成员、索引已删除）：仍然零写入
 * <p>
 * 隔离方式：测试自启专用临时 Redis（独立端口+独立数据目录+关持久化+仅绑 127.0.0.1+单库），
 * 与业务实例（6379+密码）无关；FLUSHALL 仅作用于该专用实例。
 * 可执行文件通过系统属性 seckill.redis.server 或 PATH 定位；
 * 未找到时本类全部用例<b>如实跳过</b>（环境不可用不得用 mock 冒充真实 Lua 验证）。
 */
class SeckillCompensateLuaTest {

    private static final String SCRIPT_RESOURCE = "/seckill_compensate_v2.lua";

    private static final String VOUCHER_ID = "10";
    private static final String USER_ID = "20";
    private static final String OTHER_USER_ID = "21";
    private static final String ORDER_ID = "30";
    private static final String OTHER_ORDER_ID = "31";
    private static final String CANCEL_TTL = "600";
    private static final String STOCK_UPPER_BOUND = "100";

    private static final String STOCK_KEY = "seckill:stock:" + VOUCHER_ID;
    private static final String USERS_KEY = "seckill:users:" + VOUCHER_ID;
    private static final String TX_KEY = "seckill:tx:" + ORDER_ID;
    private static final String ZSET_KEY = "seckill:tx:zset";

    private static DedicatedRedisServer server;
    private static RedisClient client;
    private static StatefulRedisConnection<String, String> connection;
    private static RedisCommands<String, String> redis;
    private static String script;

    @BeforeAll
    static void startDedicatedRedis() throws Exception {
        String executable = DedicatedRedisServer.locateExecutable();
        assumeTrue(executable != null,
                "本机未找到 redis-server 可执行文件（可用 -Dseckill.redis.server=<路径> 指定）。"
                        + "真实 Lua 契约测试未执行——不能用 mock 冒充，结果如实记录为未验证。");
        server = new DedicatedRedisServer(executable);
        server.start();
        client = RedisClient.create("redis://127.0.0.1:" + server.port() + "/0");
        connection = client.connect();
        redis = connection.sync();
        redis.ping();
        script = readScript();
    }

    @AfterAll
    static void stopDedicatedRedis() {
        if (connection != null) {
            connection.close();
        }
        if (client != null) {
            client.shutdown();
        }
        if (server != null) {
            server.stop();
        }
    }

    @BeforeEach
    void flushDedicatedInstance() {
        redis.flushall();  // 仅本测试自启的专用实例；绝不连接业务 Redis
    }

    // ==================== 冻结用例 1：首次成功 ====================

    /** 首次成功：库存恰 +1、用户成员移除、CANCELLED/TTL 正确、本单索引删除。 */
    @Test
    void firstSuccess_compensatesExactlyOnce_fullWrites() {
        seedSuccess(true, true);

        Long rc = eval(defaultArgs());

        assertEquals(Long.valueOf(0L), rc, "完整预扣态应返回 rc=0");
        assertEquals("10", redis.get(STOCK_KEY), "库存应恰 +1（9→10）");
        assertEquals(Long.valueOf(0L), redis.scard(USERS_KEY), "用户防重成员应被移除");
        assertEquals("CANCELLED", redis.hget(TX_KEY, "status"), "事务流水应标记 CANCELLED");
        Long ttl = redis.ttl(TX_KEY);
        assertTrue(ttl > 0 && ttl <= 600, "TTL 应为正且不超过 cancelTtl=600，实际 " + ttl);
        assertNull(redis.zscore(ZSET_KEY, ORDER_ID), "本单时间索引应被删除");
    }

    /** 自定义 cancelTtl 被如实生效（参数化而非 v1 的固定 600）。 */
    @Test
    void cancelTtl_customValueHonored() {
        seedSuccess(true, true);

        Long rc = eval(defaultArgsWithTtl("120"));

        assertEquals(Long.valueOf(0L), rc);
        Long ttl = redis.ttl(TX_KEY);
        assertTrue(ttl > 0 && ttl <= 120, "TTL 应为正且不超过 120，实际 " + ttl);
    }

    // ==================== 冻结用例 2：重放与竞争恰一次 ====================

    /** 完整成功后的重放：状态已 CANCELLED → rc=1，不再加库存。 */
    @Test
    void replayAfterFullSuccess_noSecondStockIncrease() {
        seedSuccess(true, true);
        assertEquals(Long.valueOf(0L), eval(defaultArgs()));

        Long rc = eval(defaultArgs());

        assertEquals(Long.valueOf(1L), rc, "重放应返回 rc=1（已取消）");
        assertEquals("10", redis.get(STOCK_KEY), "重放不得再次加库存");
        assertEquals("CANCELLED", redis.hget(TX_KEY, "status"));
    }

    /** 两个客户端竞争同一 SUCCESS 态：恰一次库存增加，另一方看到终态 rc=1。 */
    @Test
    void concurrentTwoClients_onlyOneStockIncrease() throws Exception {
        seedSuccess(true, true);
        StatefulRedisConnection<String, String> connection2 = client.connect();
        try {
            final RedisCommands<String, String> redis2 = connection2.sync();
            redis2.ping();
            final CountDownLatch ready = new CountDownLatch(2);
            final CountDownLatch go = new CountDownLatch(1);
            final AtomicReference<Throwable> failure = new AtomicReference<Throwable>();
            ExecutorService pool = Executors.newFixedThreadPool(2);
            try {
                Future<Long> f1 = pool.submit(new Callable<Long>() {
                    @Override
                    public Long call() throws Exception {
                        ready.countDown();
                        go.await();
                        try {
                            return eval(redis, defaultArgs());
                        } catch (Throwable t) {
                            failure.compareAndSet(null, t);
                            return -1L;
                        }
                    }
                });
                Future<Long> f2 = pool.submit(new Callable<Long>() {
                    @Override
                    public Long call() throws Exception {
                        ready.countDown();
                        go.await();
                        try {
                            return eval(redis2, defaultArgs());
                        } catch (Throwable t) {
                            failure.compareAndSet(null, t);
                            return -1L;
                        }
                    }
                });
                assertTrue(ready.await(10, TimeUnit.SECONDS), "两个客户端应就绪");
                go.countDown();
                Long rc1 = f1.get(10, TimeUnit.SECONDS);
                Long rc2 = f2.get(10, TimeUnit.SECONDS);
                assertNull(failure.get(), "竞争路径不应产生异常");
                assertTrue((rc1 == 0L && rc2 == 1L) || (rc1 == 1L && rc2 == 0L),
                        "应恰有一个客户端完成补偿（rc=0），另一个看到已取消（rc=1），实际 rc1="
                                + rc1 + " rc2=" + rc2);
                assertEquals("10", redis.get(STOCK_KEY), "两个客户端合计只应增加一次库存");
            } finally {
                pool.shutdownNow();
            }
        } finally {
            connection2.close();
        }
    }

    // ==================== 冻结用例 3：不可补偿状态 → 对应码且零写入 ====================

    /** CANCELLED：rc=1，零写入——成员/索引/库存/EXPIRE 全部原样（残留成员也不得被清除）。 */
    @Test
    void cancelledState_returns1_zeroWrites_memberNotRemoved() {
        seedSuccess(true, true);
        redis.hset(TX_KEY, "status", "CANCELLED");
        Map<String, String> before = snapshot();

        Long rc = eval(defaultArgs());

        assertEquals(Long.valueOf(1L), rc);
        assertEquals(before, snapshot(), "CANCELLED 分支必须零写入");
        assertEquals(Long.valueOf(1L), redis.scard(USERS_KEY), "残留成员不得被 SREM（终态零写入）");
    }

    /** ORDERED：rc=2 提示、零写入；本脚本不核实 DB，核实属调用方职责。 */
    @Test
    void orderedState_returns2_zeroWrites() {
        seedSuccess(true, true);
        redis.hset(TX_KEY, "status", "ORDERED");
        Map<String, String> before = snapshot();

        Long rc = eval(defaultArgs());

        assertEquals(Long.valueOf(2L), rc);
        assertEquals(before, snapshot(), "ORDERED 分支必须零写入");
    }

    /** tx 缺失 / status 未知值 / 空串 / 字段缺失：一律 rc=3 且零写入。 */
    @Test
    void txMissingOrUnknownStatus_returns3_zeroWrites() {
        // tx 键不存在
        assertEquals(Long.valueOf(3L), eval(defaultArgs()), "tx 缺失应 rc=3");
        assertNull(redis.get(STOCK_KEY), "tx 缺失时不得写库存键");

        // status 未知值
        seedSuccess(true, true);
        redis.hset(TX_KEY, "status", "PENDING");
        Map<String, String> beforeUnknown = snapshot();
        assertEquals(Long.valueOf(3L), eval(defaultArgs()));
        assertEquals(beforeUnknown, snapshot());

        // status 空串
        redis.hset(TX_KEY, "status", "");
        beforeUnknown = snapshot();
        assertEquals(Long.valueOf(3L), eval(defaultArgs()));
        assertEquals(beforeUnknown, snapshot());

        // status 字段缺失
        redis.hdel(TX_KEY, "status");
        beforeUnknown = snapshot();
        assertEquals(Long.valueOf(3L), eval(defaultArgs()));
        assertEquals(beforeUnknown, snapshot());
    }

    // ==================== 冻结用例 4：参数/类型/身份/范围异常 → rc=4 且逐键不变 ====================

    /** 身份不符（userId/voucherId 与 tx Hash 不一致）与身份字段缺失：rc=4，逐键不变。 */
    @Test
    void identityMismatch_returns4_zeroWrites() {
        seedSuccess(true, true);
        Map<String, String> before = snapshot();

        assertEquals(Long.valueOf(4L), eval(args(VOUCHER_ID, "999", ORDER_ID, CANCEL_TTL, STOCK_UPPER_BOUND)),
                "userId 与 tx Hash 不符应拒绝（禁止同人同券模糊补偿）");
        assertEquals(before, snapshot(), "身份拒绝必须逐键不变");

        assertEquals(Long.valueOf(4L), eval(args("999", USER_ID, ORDER_ID, CANCEL_TTL, STOCK_UPPER_BOUND)),
                "voucherId 与 tx Hash 不符应拒绝");
        assertEquals(before, snapshot());

        redis.hdel(TX_KEY, "userId");
        Map<String, String> beforeMissing = snapshot();
        assertEquals(Long.valueOf(4L), eval(defaultArgs()), "身份字段缺失应拒绝");
        assertEquals(beforeMissing, snapshot());
    }

    /** 错误键类型：stock=list / tx=string / users=string / zset=string 全部 rc=4，逐键不变。 */
    @Test
    void wrongKeyTypes_return4_zeroWrites() {
        // stock 为 list
        seedSuccess(true, true);
        redis.del(STOCK_KEY);
        redis.lpush(STOCK_KEY, "9");
        Map<String, String> before = snapshot();
        assertEquals(Long.valueOf(4L), eval(defaultArgs()), "stock 键类型错误应拒绝");
        assertEquals(before, snapshot());

        // tx 为 string
        redis.flushall();
        seedSuccess(true, true);
        redis.del(TX_KEY);
        redis.set(TX_KEY, "junk");
        before = snapshot();
        assertEquals(Long.valueOf(4L), eval(defaultArgs()), "tx 键类型错误应拒绝");
        assertEquals(before, snapshot());

        // users 为 string
        redis.flushall();
        seedSuccess(true, true);
        redis.del(USERS_KEY);
        redis.set(USERS_KEY, "junk");
        before = snapshot();
        assertEquals(Long.valueOf(4L), eval(defaultArgs()), "users 键类型错误应拒绝");
        assertEquals(before, snapshot());

        // zset 为 string
        redis.flushall();
        seedSuccess(true, true);
        redis.del(ZSET_KEY);
        redis.set(ZSET_KEY, "junk");
        before = snapshot();
        assertEquals(Long.valueOf(4L), eval(defaultArgs()), "zset 键类型错误应拒绝");
        assertEquals(before, snapshot());
    }

    /** 非整数库存 / 负数库存：rc=4，逐键不变。 */
    @Test
    void nonIntegerOrCorruptedStock_returns4_zeroWrites() {
        seedSuccess(true, true);
        redis.set(STOCK_KEY, "abc");
        Map<String, String> before = snapshot();
        assertEquals(Long.valueOf(4L), eval(defaultArgs()), "非整数库存应拒绝");
        assertEquals(before, snapshot());

        redis.set(STOCK_KEY, "-1");
        before = snapshot();
        assertEquals(Long.valueOf(4L), eval(defaultArgs()), "负数库存（损坏态）应拒绝");
        assertEquals(before, snapshot());
    }

    /** stock+1 超过补偿上界：rc=4，逐键不变（防重复补偿导致库存虚增）。 */
    @Test
    void stockPlusOneExceedsUpperBound_returns4_zeroWrites() {
        seedSuccess(true, true);
        redis.set(STOCK_KEY, "100");  // 补偿后 101 > 上界 100
        Map<String, String> before = snapshot();

        assertEquals(Long.valueOf(4L), eval(defaultArgs()));
        assertEquals(before, snapshot());
    }

    /** 上界含边界：stock+1 == 上界 时允许补偿（stock=99, bound=100 → 100）。 */
    @Test
    void stockAtBound_stillCompensates() {
        seedSuccess(true, true);
        redis.set(STOCK_KEY, "99");

        assertEquals(Long.valueOf(0L), eval(defaultArgs()));
        assertEquals("100", redis.get(STOCK_KEY));
        assertEquals("CANCELLED", redis.hget(TX_KEY, "status"));
    }

    /** 无效 TTL（0/负数/非整数/超 int 上界）：rc=4，逐键不变。 */
    @Test
    void invalidTtlValues_return4_zeroWrites() {
        seedSuccess(true, true);
        Map<String, String> before = snapshot();

        String[] badTtls = {"0", "-5", "abc", "2147483648"};
        for (String bad : badTtls) {
            assertEquals(Long.valueOf(4L), eval(args(VOUCHER_ID, USER_ID, ORDER_ID, bad, STOCK_UPPER_BOUND)),
                    "TTL=" + bad + " 应拒绝");
            assertEquals(before, snapshot(), "TTL=" + bad + " 拒绝必须逐键不变");
        }
    }

    // ==================== 冻结用例 5：rc=5 指纹不完整 ====================

    /** SUCCESS 但 users 不含该用户 / users 键缺失 / 仅含其他成员：rc=5，零写入。 */
    @Test
    void userMissingOrKeyAbsent_returns5_zeroWrites() {
        // 成员缺失
        seedSuccess(false, true);
        Map<String, String> before = snapshot();
        assertEquals(Long.valueOf(5L), eval(defaultArgs()), "SUCCESS 但成员缺失应 rc=5");
        assertEquals(before, snapshot(), "rc=5 必须零写入");

        // users 键整个缺失（seckill-fix-02 契约：视作成员缺失）
        redis.flushall();
        seedSuccess(false, true);
        redis.del(USERS_KEY);
        before = snapshot();
        assertEquals(Long.valueOf(5L), eval(defaultArgs()));
        assertEquals(before, snapshot());

        // 仅含其他成员
        redis.flushall();
        seedSuccess(true, true);
        redis.srem(USERS_KEY, USER_ID);
        redis.sadd(USERS_KEY, OTHER_USER_ID);
        before = snapshot();
        assertEquals(Long.valueOf(5L), eval(defaultArgs()));
        assertEquals(before, snapshot());
    }

    // ==================== 冻结用例 6：索引缺失不妨碍补偿 ====================

    /** 索引缺失（zset 不存在）或不含本单：完整预扣仍可补偿。 */
    @Test
    void missingIndex_stillCompensates() {
        // zset 键不存在
        seedSuccess(true, false);
        assertEquals(Long.valueOf(0L), eval(defaultArgs()));
        assertEquals("10", redis.get(STOCK_KEY));
        assertEquals("CANCELLED", redis.hget(TX_KEY, "status"));
        assertEquals("none", redis.type(ZSET_KEY));

        // zset 存在但不含本单（只含其他订单）：其他成员不得被误删
        redis.flushall();
        seedSuccess(true, false);
        redis.zadd(ZSET_KEY, 1757500000.0, OTHER_ORDER_ID);
        assertEquals(Long.valueOf(0L), eval(defaultArgs()));
        assertNotNull(redis.zscore(ZSET_KEY, OTHER_ORDER_ID), "其他订单的索引不得被误删");
        assertNull(redis.zscore(ZSET_KEY, ORDER_ID));
    }

    // ==================== 冻结用例 7：终态重放零写入 ====================

    /** 终态重放：成员与索引已删除后再次调用 → rc=1，零写入，库存不再增加。
     *  注：此时 tx 已带 EXPIRE，TTL 逐秒漂移，故不做含 TTL 的整体快照比对。
     *  检测"重放不得重置 TTL"：首次补偿后把 TTL 压到 100s，
     *  若重放错误地重新 EXPIRE（cancelTtl=600）则 ttlAfter 会回到 ≈600，立即暴露。 */
    @Test
    void terminalReplay_afterMemberAndIndexDeleted_zeroWrites() {
        seedSuccess(true, true);
        assertEquals(Long.valueOf(0L), eval(defaultArgs()));
        redis.expire(TX_KEY, 100);                  // 缩短保留窗口，制造可区分的 TTL 基线
        redis.del(USERS_KEY);                       // 模拟成员已被清理
        redis.zrem(ZSET_KEY, ORDER_ID);             // 模拟索引已被清理

        long ttlBefore = redis.ttl(TX_KEY);
        assertTrue(ttlBefore > 0 && ttlBefore <= 100, "TTL 基线应为 (0,100]，实际 " + ttlBefore);
        assertEquals("10", redis.get(STOCK_KEY));
        assertEquals("none", redis.type(USERS_KEY));
        assertNull(redis.zscore(ZSET_KEY, ORDER_ID));

        Long rc = eval(defaultArgs());

        assertEquals(Long.valueOf(1L), rc, "终态重放应 rc=1");
        assertEquals("10", redis.get(STOCK_KEY), "终态重放不得加库存");
        assertEquals("CANCELLED", redis.hget(TX_KEY, "status"));
        assertEquals("none", redis.type(USERS_KEY), "终态重放不得重建 users 键");
        assertNull(redis.zscore(ZSET_KEY, ORDER_ID), "终态重放不得重建索引");
        long ttlAfter = redis.ttl(TX_KEY);
        assertTrue(ttlAfter > 0 && ttlAfter <= 100,
                "终态重放不得清除 EXPIRE 或把它重置回 cancelTtl=600，实际 " + ttlAfter);
    }

    // ==================== 桩与工具 ====================

    /** 构造"新鲜完整预扣态"：stock=9、tx=SUCCESS（含身份字段）、可选成员与索引。 */
    private void seedSuccess(boolean member, boolean index) {
        redis.set(STOCK_KEY, "9");
        if (member) {
            redis.sadd(USERS_KEY, USER_ID);
        }
        redis.hset(TX_KEY, "voucherId", VOUCHER_ID);
        redis.hset(TX_KEY, "userId", USER_ID);
        redis.hset(TX_KEY, "status", "SUCCESS");
        redis.hset(TX_KEY, "createTime", "1757500000");
        if (index) {
            redis.zadd(ZSET_KEY, 1757500000.0, ORDER_ID);
        }
    }

    private static String[] defaultArgs() {
        return args(VOUCHER_ID, USER_ID, ORDER_ID, CANCEL_TTL, STOCK_UPPER_BOUND);
    }

    private static String[] defaultArgsWithTtl(String ttl) {
        return args(VOUCHER_ID, USER_ID, ORDER_ID, ttl, STOCK_UPPER_BOUND);
    }

    private static String[] args(String voucherId, String userId, String orderId, String ttl, String bound) {
        return new String[]{voucherId, userId, orderId, ttl, bound};
    }

    private Long eval(String[] argv) {
        return eval(redis, argv);
    }

    /** KEYS 顺序与 v1 一致：stock、users、tx、zset（见脚本头注释）。 */
    private Long eval(RedisCommands<String, String> commands, String[] argv) {
        return commands.eval(script, ScriptOutputType.INTEGER,
                new String[]{STOCK_KEY, USERS_KEY, TX_KEY, ZSET_KEY}, argv);
    }

    /** 全键状态快照（含类型守卫，避免对错误类型键读值抛 WRONGTYPE）。
     *  仅用于无 EXPIRE 的种子态（TTL 恒为 -1，快照稳定）；带 TTL 态请逐字段断言。 */
    private Map<String, String> snapshot() {
        Map<String, String> snap = new java.util.LinkedHashMap<String, String>();
        String stockType = redis.type(STOCK_KEY);
        snap.put("stock.type", stockType);
        snap.put("stock.value", "string".equals(stockType) ? redis.get(STOCK_KEY) : null);
        String usersType = redis.type(USERS_KEY);
        snap.put("users.type", usersType);
        snap.put("users.card", "set".equals(usersType) ? String.valueOf(redis.scard(USERS_KEY)) : null);
        snap.put("users.member", "set".equals(usersType) ? String.valueOf(redis.sismember(USERS_KEY, USER_ID)) : null);
        String txType = redis.type(TX_KEY);
        snap.put("tx.type", txType);
        snap.put("tx.status", "hash".equals(txType) ? redis.hget(TX_KEY, "status") : null);
        snap.put("tx.ttl", String.valueOf(redis.ttl(TX_KEY)));
        String zsetType = redis.type(ZSET_KEY);
        snap.put("zset.type", zsetType);
        snap.put("zset.score", "zset".equals(zsetType) ? String.valueOf(redis.zscore(ZSET_KEY, ORDER_ID)) : null);
        return snap;
    }

    private static String readScript() throws IOException {
        InputStream in = SeckillCompensateLuaTest.class.getResourceAsStream(SCRIPT_RESOURCE);
        assertNotNull(in, "测试资源缺失: " + SCRIPT_RESOURCE);
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            byte[] buf = new byte[8192];
            int n;
            while ((n = in.read(buf)) != -1) {
                bos.write(buf, 0, n);
            }
            return new String(bos.toByteArray(), StandardCharsets.UTF_8);
        } finally {
            in.close();
        }
    }
}
