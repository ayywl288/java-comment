package com.hmdp.exception;

/**
 * 秒杀落库/取消链路的可分类业务异常。
 * <p>
 * 使用类型化编码而不是解析异常文案：Consumer 必须按类别决定 ACK（不可恢复/
 * 已交人工）还是抛出重投（可恢复），文案变化不得改变控制流。
 * <p>
 * 编码语义（与 seckill-repair-plan §5.1 / §6.3 对齐）：
 * <ul>
 *   <li>{@link Code#GATE_BLOCKED}：登记行已被取消/正在取消，门闩拒绝落库，订单事务已回滚</li>
 *   <li>{@link Code#GATE_MANUAL}：登记行处于 MANUAL，禁止自动落库，订单事务已回滚</li>
 *   <li>{@link Code#CONFLICT}：身份或终态证据冲突；<b>冲突证据必须在订单事务回滚后
 *       由调用方独立持久化</b>，未确认持久化前不得 ACK</li>
 *   <li>{@link Code#DUPLICATE}：同人同券已存在其他订单，本单不得落库，需回滚本单预扣</li>
 *   <li>{@link Code#STOCK}：DB 库存扣减失败，本单不得落库，需回滚本单预扣</li>
 *   <li>{@link Code#SAVE_FAILED}：订单写入返回 false，事务已回滚，应重投</li>
 * </ul>
 */
public class SeckillOrderException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public enum Code {
        GATE_BLOCKED,
        GATE_MANUAL,
        CONFLICT,
        DUPLICATE,
        STOCK,
        SAVE_FAILED
    }

    private final Code code;
    /** CONFLICT 时携带的身份冲突摘要，供事务回滚后独立持久化。 */
    private final String conflictNote;

    public SeckillOrderException(Code code, String detail) {
        this(code, detail, null, null);
    }

    public SeckillOrderException(Code code, String detail, Throwable cause) {
        this(code, detail, null, cause);
    }

    public SeckillOrderException(Code code, String detail, String conflictNote, Throwable cause) {
        super(code.name() + ":" + detail, cause);
        this.code = code;
        this.conflictNote = conflictNote;
    }

    public Code getCode() {
        return code;
    }

    public String getConflictNote() {
        return conflictNote;
    }
}
