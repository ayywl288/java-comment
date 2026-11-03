package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.conditions.query.QueryChainWrapper;
import com.baomidou.mybatisplus.extension.conditions.update.UpdateChainWrapper;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.exception.SeckillOrderException;
import com.hmdp.service.ISeckillReconcileService;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.utils.GlobalIdGenerator;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 落库事务入口的顺序与前置条件测试（Fix 1 辅助）。
 * <p>
 * Mockito-only：验证身份冲突在 {@code declareLanding} 首步即抛出、后续 count/库存/保存
 * 均不执行；有效订单仍先声明 LANDED 再写库。
 * <b>真实事务回滚边界（InnoDB）未在本类证明</b>：需要隔离 MySQL，本环境未运行 T7。
 */
class VoucherOrderServiceImplTest {

    private static final Long ORDER_ID = 30L;
    private static final Long USER_ID = 20L;
    private static final Long VOUCHER_ID = 10L;

    private ISeckillVoucherService seckillVoucherService;
    private ISeckillReconcileService reconcileService;
    @SuppressWarnings("unchecked")
    private final QueryChainWrapper<VoucherOrder> queryWrapper = mock(QueryChainWrapper.class);
    @SuppressWarnings("unchecked")
    private final UpdateChainWrapper<SeckillVoucher> updateWrapper = mock(UpdateChainWrapper.class);

    private VoucherOrderServiceImpl service;

    @BeforeEach
    void setUp() {
        seckillVoucherService = mock(ISeckillVoucherService.class);
        reconcileService = mock(ISeckillReconcileService.class);
        service = spy(new VoucherOrderServiceImpl(
                seckillVoucherService,
                mock(GlobalIdGenerator.class),
                mock(StringRedisTemplate.class),
                mock(RocketMQTemplate.class),
                reconcileService));

        doReturn(queryWrapper).when(service).query();
        when(queryWrapper.eq(anyString(), any())).thenReturn(queryWrapper);
        when(queryWrapper.count()).thenReturn(0);

        when(seckillVoucherService.update()).thenReturn(updateWrapper);
        when(updateWrapper.setSql(anyString())).thenReturn(updateWrapper);
        when(updateWrapper.eq(anyString(), any())).thenReturn(updateWrapper);
        when(updateWrapper.gt(anyString(), any())).thenReturn(updateWrapper);
        when(updateWrapper.update()).thenReturn(true);

        doReturn(true).when(service).save(any(VoucherOrder.class));
    }

    private VoucherOrder order() {
        return new VoucherOrder().setId(ORDER_ID).setUserId(USER_ID).setVoucherId(VOUCHER_ID);
    }

    @Test
    void identityMismatch_abortsBeforeCountStockAndSave() {
        doThrow(new SeckillOrderException(SeckillOrderException.Code.CONFLICT,
                "identity mismatch", "IDENTITY_CONFLICT note", null))
                .when(reconcileService).declareLanding(ORDER_ID, USER_ID, VOUCHER_ID);

        SeckillOrderException ex = assertThrows(SeckillOrderException.class,
                () -> service.createVoucherOrder(order()));

        assertEquals(SeckillOrderException.Code.CONFLICT, ex.getCode());
        assertEquals("IDENTITY_CONFLICT note", ex.getConflictNote());
        verify(seckillVoucherService, never()).update();
        verify(queryWrapper, never()).count();
        verify(service, never()).save(any(VoucherOrder.class));
    }

    @Test
    void validOrder_declaresLandingFirst_thenCountsStockAndSaves() {
        service.createVoucherOrder(order());

        verify(reconcileService).declareLanding(ORDER_ID, USER_ID, VOUCHER_ID);
        verify(queryWrapper).count();
        verify(updateWrapper).update();
        verify(service).save(order());
    }
}
