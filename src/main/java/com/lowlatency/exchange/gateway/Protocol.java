package com.lowlatency.exchange.gateway;

import com.lowlatency.exchange.core.CancelReason;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.RejectReason;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;

/**
 * Wire protocol constants. Every message is a frame:
 * {@code [length: uint16][type: uint8][fields...]}, big-endian, where length counts the type byte
 * and the fields. See docs/PROTOCOL.md for the full specification.
 */
public final class Protocol {
    private Protocol() {
    }

    public static final int MAX_FRAME_LENGTH = 256;

    // client -> exchange
    public static final byte LOGON = 1;
    public static final byte NEW_ORDER = 2;
    public static final byte CANCEL = 3;
    public static final byte MODIFY = 4;

    // exchange -> client
    public static final byte LOGON_ACK = 101;
    public static final byte LOGON_REJECTED = 102;
    public static final byte ORDER_ACCEPTED = 103;
    public static final byte ORDER_REJECTED = 104;
    public static final byte FILL = 105;
    public static final byte ORDER_CANCELLED = 106;
    public static final byte ORDER_MODIFIED = 107;
    public static final byte STOP_TRIGGERED = 108;

    /** Payload sizes in bytes, including the type byte. */
    public static final int LOGON_LENGTH = 1 + 8;
    public static final int NEW_ORDER_LENGTH = 1 + 8 + 4 + 3 + 8 + 8 + 8;
    public static final int CANCEL_LENGTH = 1 + 8 + 4;
    public static final int MODIFY_LENGTH = 1 + 8 + 4 + 8 + 8;

    // logon rejection reasons
    public static final byte LOGON_INVALID_CLIENT_ID = 1;
    public static final byte LOGON_ALREADY_CONNECTED = 2;
    public static final byte LOGON_ALREADY_LOGGED_ON = 3;

    public static final byte LIQUIDITY_MAKER = 0;
    public static final byte LIQUIDITY_TAKER = 1;

    private static final Side[] SIDES = Side.values();
    private static final OrderType[] ORDER_TYPES = OrderType.values();
    private static final TimeInForce[] TIFS = TimeInForce.values();
    private static final RejectReason[] REJECTS = RejectReason.values();
    private static final CancelReason[] CANCELS = CancelReason.values();

    public static byte code(Enum<?> value) {
        return value == null ? -1 : (byte) value.ordinal();
    }

    public static Side side(byte code) {
        return decode(SIDES, code);
    }

    public static OrderType orderType(byte code) {
        return decode(ORDER_TYPES, code);
    }

    public static TimeInForce timeInForce(byte code) {
        return decode(TIFS, code);
    }

    public static RejectReason rejectReason(byte code) {
        return decode(REJECTS, code);
    }

    public static CancelReason cancelReason(byte code) {
        return decode(CANCELS, code);
    }

    private static <E> E decode(E[] values, byte code) {
        return code >= 0 && code < values.length ? values[code] : null;
    }
}
