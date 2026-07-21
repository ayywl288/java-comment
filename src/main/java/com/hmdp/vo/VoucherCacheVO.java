package com.hmdp.vo;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Value;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 优惠券缓存不可变视图对象
 * <p>
 * 同样使用 {@code @Value} 保证 Immutable，防止 Caffeine 中的引用被篡改。
 *
 * @author architecture-refactor
 */
@Value
public class VoucherCacheVO implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 主键 */
    Long id;

    /** 商铺 ID */
    Long shopId;

    /** 代金券标题 */
    String title;

    /** 副标题 */
    String subTitle;

    /** 使用规则 */
    String rules;

    /** 支付金额 */
    Long payValue;

    /** 抵扣金额 */
    Long actualValue;

    /** 优惠券类型 */
    Integer type;

    /** 优惠券状态 */
    Integer status;

    /** 库存 */
    Integer stock;

    /** 生效时间 */
    LocalDateTime beginTime;

    /** 失效时间 */
    LocalDateTime endTime;

    @JsonCreator
    public VoucherCacheVO(
            @JsonProperty("id") Long id,
            @JsonProperty("shopId") Long shopId,
            @JsonProperty("title") String title,
            @JsonProperty("subTitle") String subTitle,
            @JsonProperty("rules") String rules,
            @JsonProperty("payValue") Long payValue,
            @JsonProperty("actualValue") Long actualValue,
            @JsonProperty("type") Integer type,
            @JsonProperty("status") Integer status,
            @JsonProperty("stock") Integer stock,
            @JsonProperty("beginTime") LocalDateTime beginTime,
            @JsonProperty("endTime") LocalDateTime endTime) {
        this.id = id;
        this.shopId = shopId;
        this.title = title;
        this.subTitle = subTitle;
        this.rules = rules;
        this.payValue = payValue;
        this.actualValue = actualValue;
        this.type = type;
        this.status = status;
        this.stock = stock;
        this.beginTime = beginTime;
        this.endTime = endTime;
    }

    /**
     * 从实体类构造缓存 VO
     */
    public static VoucherCacheVO from(com.hmdp.entity.Voucher voucher) {
        return new VoucherCacheVO(
                voucher.getId(),
                voucher.getShopId(),
                voucher.getTitle(),
                voucher.getSubTitle(),
                voucher.getRules(),
                voucher.getPayValue(),
                voucher.getActualValue(),
                voucher.getType(),
                voucher.getStatus(),
                voucher.getStock(),
                voucher.getBeginTime(),
                voucher.getEndTime()
        );
    }
}
