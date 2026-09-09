package com.hmdp.exception;

/**
 * 缓存重建不可用异常（受控快速失败）
 * <p>
 * 触发场景：
 * - 重建锁竞争等待预算耗尽（预算仅限制锁竞争等待，不含数据库调用耗时）；
 * - 抢锁等待被中断（恢复中断标记后终止，不回源数据库）；
 * - 锁服务故障、Redis 读取故障 —— 快速失败，不开放无锁直接回源，
 *   避免缓存层故障时全量流量压垮数据库。
 * <p>
 * 继承 RuntimeException：复用项目现有 WebExceptionAdvice 的统一处理
 * （RuntimeException → Result.fail("服务器异常")），不改变对外接口。
 *
 * @author cache-fix-03
 */
public class CacheReconstructException extends RuntimeException {

    public CacheReconstructException(String message) {
        super(message);
    }

    public CacheReconstructException(String message, Throwable cause) {
        super(message, cause);
    }
}
