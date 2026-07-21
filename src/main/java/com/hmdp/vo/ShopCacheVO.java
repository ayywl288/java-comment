package com.hmdp.vo;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Value;

import java.io.Serializable;

/**
 * 商铺缓存不可变视图对象
 * <p>
 * 设计目的：
 * 1. 使用 Lombok {@code @Value} 保证所有字段 private final，无 setter
 * 2. 任何业务代码无法篡改缓存中的对象 —— 编译器直接拒绝赋值
 * 3. 存储在 Caffeine（L1）中直接返回引用，零拷贝、零网络 I/O
 * 4. 通过 Jackson {@code @JsonCreator} 支持从 Redis JSON 反序列化
 * <p>
 * 为什么不用实体类 Shop？
 * - Shop 使用 {@code @Data}，所有字段有 setter，是可变对象
 * - 一旦某个线程修改了 Caffeine 中的 Shop 引用，所有后续请求读到脏数据
 *
 * @author architecture-refactor
 */
@Value
public class ShopCacheVO implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 主键 */
    Long id;

    /** 商铺名称 */
    String name;

    /** 商铺类型 ID */
    Long typeId;

    /** 商铺图片，多个以 ',' 隔开 */
    String images;

    /** 商圈，例如陆家嘴 */
    String area;

    /** 地址 */
    String address;

    /** 经度 */
    Double x;

    /** 纬度 */
    Double y;

    /** 均价，取整数 */
    Long avgPrice;

    /** 销量 */
    Integer sold;

    /** 评论数量 */
    Integer comments;

    /** 评分，1~5 分，乘 10 保存 */
    Integer score;

    /** 营业时间，例如 10:00-22:00 */
    String openHours;

    /** 距离（GEO 查询时填充，非 DB 字段） */
    Double distance;

    /**
     * Jackson 反序列化专用构造器
     * <p>
     * 配合 {@code @Value} 的全参构造器，让 Jackson 从 Redis 中的 JSON 反序列化不可变对象。
     * 每个 {@code @JsonProperty} 将 JSON 字段映射到构造器参数。
     */
    @JsonCreator
    public ShopCacheVO(
            @JsonProperty("id") Long id,
            @JsonProperty("name") String name,
            @JsonProperty("typeId") Long typeId,
            @JsonProperty("images") String images,
            @JsonProperty("area") String area,
            @JsonProperty("address") String address,
            @JsonProperty("x") Double x,
            @JsonProperty("y") Double y,
            @JsonProperty("avgPrice") Long avgPrice,
            @JsonProperty("sold") Integer sold,
            @JsonProperty("comments") Integer comments,
            @JsonProperty("score") Integer score,
            @JsonProperty("openHours") String openHours,
            @JsonProperty("distance") Double distance) {
        this.id = id;
        this.name = name;
        this.typeId = typeId;
        this.images = images;
        this.area = area;
        this.address = address;
        this.x = x;
        this.y = y;
        this.avgPrice = avgPrice;
        this.sold = sold;
        this.comments = comments;
        this.score = score;
        this.openHours = openHours;
        this.distance = distance;
    }

    /**
     * 从实体类构造缓存 VO
     */
    public static ShopCacheVO from(com.hmdp.entity.Shop shop) {
        return new ShopCacheVO(
                shop.getId(),
                shop.getName(),
                shop.getTypeId(),
                shop.getImages(),
                shop.getArea(),
                shop.getAddress(),
                shop.getX(),
                shop.getY(),
                shop.getAvgPrice(),
                shop.getSold(),
                shop.getComments(),
                shop.getScore(),
                shop.getOpenHours(),
                shop.getDistance()
        );
    }
}
