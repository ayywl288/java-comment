package com.hmdp.service.impl;

import com.hmdp.entity.SeckillReconcileLog;
import com.hmdp.service.ISeckillReconcileService;
import com.hmdp.utils.ReconcileStates;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 事务回查决策测试（seckill-repair-plan §5.2）。
 * 重点：Hash 缺失/未知时先持久保全再 ROLLBACK；保全失败必须 UNKNOW（不弃投）。
 */
class SeckillOrderTransactionListenerTest {

    private static final Long ORDER_ID = 30L;
    private static final Long USER_ID = 20L;
    private static final Long VOUCHER_ID = 10L;
    private static final String TX_KEY = "seckill:tx:" + ORDER_ID;

    private StringRedisTemplate redis;
    private ISeckillReconcileService reconcile;
    @SuppressWarnings("unchecked")
    private final HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);

    private SeckillOrderTransactionListener listener;

    @BeforeEach
    void setUp() {
        redis = mock(StringRedisTemplate.class);
        reconcile = mock(ISeckillReconcileService.class);
        when(redis.opsForHash()).thenReturn(hashOps);
        listener = new SeckillOrderTransactionListener(redis, reconcile);
    }

    private MessageExt message() {
        MessageExt messageExt = new MessageExt();
        String json = "{\"voucherId\":" + VOUCHER_ID + ",\"userId\":" + USER_ID
                + ",\"orderId\":" + ORDER_ID + "}";
        messageExt.setBody(json.getBytes(StandardCharsets.UTF_8));
        messageExt.setMsgId("check-msg");
        return messageExt;
    }

    private LocalTransactionState checkWithStatus(String status) {
        when(hashOps.get(TX_KEY, "status")).thenReturn(status);
        return listener.checkLocalTransaction(message());
    }

    @Test
    void success_commits() {
        assertEquals(LocalTransactionState.COMMIT_MESSAGE, checkWithStatus("SUCCESS"));
        verify(reconcile, never()).ensurePending(any(), any(), any(), anyString());
    }

    @Test
    void ordered_commits() {
        assertEquals(LocalTransactionState.COMMIT_MESSAGE, checkWithStatus("ORDERED"));
    }

    @Test
    void cancelled_rollsBack() {
        assertEquals(LocalTransactionState.ROLLBACK_MESSAGE, checkWithStatus("CANCELLED"));
        verify(reconcile, never()).ensurePending(any(), any(), any(), anyString());
    }

    @Test
    void missing_preservesThenRollsBack() {
        when(hashOps.get(TX_KEY, "status")).thenReturn(null);
        when(reconcile.ensurePending(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                eq(ReconcileStates.SOURCE_TX_CHECK)))
                .thenReturn(new ISeckillReconcileService.EnsureResult(
                        new SeckillReconcileLog().setOrderId(ORDER_ID)
                                .setUserId(USER_ID).setVoucherId(VOUCHER_ID)
                                .setState(ReconcileStates.PENDING), false, true));

        assertEquals(LocalTransactionState.ROLLBACK_MESSAGE, listener.checkLocalTransaction(message()));
        verify(reconcile).ensurePending(ORDER_ID, USER_ID, VOUCHER_ID,
                ReconcileStates.SOURCE_TX_CHECK);
    }

    @Test
    void unknownStatus_preservesThenRollsBack() {
        when(hashOps.get(TX_KEY, "status")).thenReturn("WEIRD");
        when(reconcile.ensurePending(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID),
                eq(ReconcileStates.SOURCE_TX_CHECK)))
                .thenReturn(new ISeckillReconcileService.EnsureResult(
                        new SeckillReconcileLog().setOrderId(ORDER_ID)
                                .setState(ReconcileStates.PENDING), false, true));

        assertEquals(LocalTransactionState.ROLLBACK_MESSAGE, listener.checkLocalTransaction(message()));
        verify(reconcile).ensurePending(eq(ORDER_ID), eq(USER_ID), eq(VOUCHER_ID), anyString());
    }

    @Test
    void preservationFails_returnsUnknow_notAbandon() {
        when(hashOps.get(TX_KEY, "status")).thenReturn(null);
        when(reconcile.ensurePending(any(), any(), any(), anyString()))
                .thenThrow(new RuntimeException("db down"));

        assertEquals(LocalTransactionState.UNKNOW, listener.checkLocalTransaction(message()));
    }

    @Test
    void redisFailure_returnsUnknow() {
        when(hashOps.get(TX_KEY, "status")).thenThrow(new RuntimeException("redis down"));

        assertEquals(LocalTransactionState.UNKNOW, listener.checkLocalTransaction(message()));
    }

    @Test
    void malformedBody_rollsBack() {
        MessageExt broken = new MessageExt();
        broken.setBody("not-json".getBytes(StandardCharsets.UTF_8));
        broken.setMsgId("broken");

        assertEquals(LocalTransactionState.ROLLBACK_MESSAGE,
                listener.checkLocalTransaction(broken));
    }
}
