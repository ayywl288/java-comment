package com.hmdp;

import cn.hutool.core.lang.UUID;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.Shop;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IShopService;
import com.hmdp.service.impl.ShopServiceImpl;
import com.hmdp.utils.CacheClientUtils;
import com.hmdp.utils.GlobalIdGenerator;
import com.hmdp.utils.RedisConstants;
import lombok.RequiredArgsConstructor;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;

import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.hmdp.utils.RedisConstants.*;

@SpringBootTest
class HmDianPingApplicationTests {

    @Resource
    private ShopServiceImpl shopService;

    @Resource
    private CacheClientUtils cacheClientUtils;

    @Resource
    private GlobalIdGenerator globalIdGenerator;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    private ExecutorService es = Executors.newFixedThreadPool(500);


    @Test
    void testUUID() {
        String uuid = UUID.randomUUID().toString();
        uuid = uuid.replace("-", "");
        System.out.println(uuid);
    }

    @Test
    void testPreCache() {
        Shop shop = shopService.getById(1L);
        cacheClientUtils.setWithLogicalExpireTime(CACHE_SHOP_KEY + 1L, shop, 30L, TimeUnit.MINUTES);
    }

    @Test
    void testNextId() throws InterruptedException {
        CountDownLatch countDownLatch = new CountDownLatch(300);
        Runnable task = () -> {
            for (int i = 0; i < 100; i++) {
                long id = globalIdGenerator.nextId("order");
                System.out.println("id = " + id);
            }
            countDownLatch.countDown();
        };
        long begin = System.currentTimeMillis();
        for (int i = 0; i < 300; i++) {
            es.submit(task);
        }
        countDownLatch.await();
        long end = System.currentTimeMillis();
        System.out.println("耗时 = " + (end - begin));
    }

    @Test
    void testThreadUUID() {
        String uuid = UUID.randomUUID().toString(true);
        System.out.println(uuid);
    }

    @Test
    void importGeo2Redis() {
        // 1. 从DB查询所有商铺数据
        List<Shop> list = shopService.list();
        // 2. 根据typeId分组
        Map<Long, List<Shop>> shopMap = list.stream().collect(Collectors.groupingBy(Shop::getTypeId));
        // 3. 分批插入Redis
        for (Map.Entry<Long, List<Shop>> entry : shopMap.entrySet()) {
            Long typeId = entry.getKey();
            List<Shop> shops = entry.getValue();
            // 4. 收集当前类别商户坐标数据
            List<RedisGeoCommands.GeoLocation<String>> locations = new ArrayList<>(shops.size());
            for (Shop shop : shops) {
                locations.add(new RedisGeoCommands.GeoLocation<>(
                        shop.getId().toString(),
                        new Point(shop.getX(), shop.getY())
                ));
            }
            // 5. 批量插入Redis
            stringRedisTemplate.opsForGeo().add(SHOP_GEO_KEY + typeId, locations);
        }
    }
    @Test
    public void seckillImport() {
        seckillVoucherService.list().forEach(
                seckillVoucher -> {
                    stringRedisTemplate.opsForValue()
                            .set("seckill:stock:" + seckillVoucher.getVoucherId(), seckillVoucher.getStock().toString());
                }
        );
    }

}
