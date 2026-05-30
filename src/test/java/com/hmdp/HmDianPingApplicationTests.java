package com.hmdp;

import cn.hutool.core.lang.UUID;
import com.hmdp.entity.Shop;
import com.hmdp.service.IShopService;
import com.hmdp.service.impl.ShopServiceImpl;
import com.hmdp.utils.CacheClientUtils;
import com.hmdp.utils.GlobalIdGenerator;
import com.hmdp.utils.RedisConstants;
import lombok.RequiredArgsConstructor;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

import javax.annotation.Resource;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.RedisConstants.CACHE_SHOP_KEY;
import static com.hmdp.utils.RedisConstants.CACHE_SHOP_TTL;

@SpringBootTest
class HmDianPingApplicationTests {

    @Resource
    private ShopServiceImpl shopService;

    @Resource
    private CacheClientUtils cacheClientUtils;

    @Resource
    private GlobalIdGenerator globalIdGenerator;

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
}
