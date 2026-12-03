package com.lowlatency.exchange.journal;

import com.lowlatency.exchange.command.Command;
import com.lowlatency.exchange.command.CommandType;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;

import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

/**
 * Binary journal record format.
 *
 * <pre>
 * +--------+--------+------------------------------------------------------------+
 * | length | crc32c | body (length bytes)                                        |
 * | int    | int    | sequence:long  timestamp:long  type:byte  symbol:int  ...  |
 * +--------+--------+------------------------------------------------------------+
 *   NEW_ORDER  ... orderId:long clientId:long side:byte orderType:byte tif:byte
 *                  price:long stopPrice:long quantity:long
 *   CANCEL     ... orderId:long
 *   MODIFY     ... orderId:long price:long quantity:long
 *   CANCEL_ALL ... clientId:long
 * </pre>
 *
 * The CRC covers the body, so a record that was only partly written before a crash (a "torn
 * write") or was corrupted on disk is detected instead of being replayed as garbage.
 */
public final class CommandCodec {
    public static final int HEADER_LENGTH = 8;
    private static final int BASE_BODY = 8 + 8 + 1 + 4;
    private static final int NEW_ORDER_BODY = BASE_BODY + 8 + 8 + 3 + 8 + 8 + 8;
    private static final int CANCEL_BODY = BASE_BODY + 8;
    private static final int MODIFY_BODY = BASE_BODY + 24;
    public static final int MAX_BODY_LENGTH = NEW_ORDER_BODY;
    public static final int MAX_RECORD_LENGTH = HEADER_LENGTH + MAX_BODY_LENGTH;

    private static final Side[] SIDES = Side.values();
    private static final OrderType[] ORDER_TYPES = OrderType.values();
    private static final TimeInForce[] TIFS = TimeInForce.values();

    private CommandCodec() {
    }

    /** Writes one record at the buffer's position and advances it. The buffer must be heap-backed. */
    public static void encode(Command command, ByteBuffer buffer, CRC32C crc) {
        int start = buffer.position();
        int bodyStart = start + HEADER_LENGTH;
        buffer.position(bodyStart);
        buffer.putLong(command.sequence);
        buffer.putLong(command.timestampMillis);
        buffer.put(command.type.code);
        buffer.putInt(command.symbolId);
        buffer.putLong(command.type == CommandType.CANCEL_ALL ? command.clientId : command.orderId);
        switch (command.type) {
            case NEW_ORDER -> {
                buffer.putLong(command.clientId);
                buffer.put(ordinal(command.side));
                buffer.put(ordinal(command.orderType));
                buffer.put(ordinal(command.timeInForce));
                buffer.putLong(command.price);
                buffer.putLong(command.stopPrice);
                buffer.putLong(command.quantity);
            }
            case CANCEL, CANCEL_ALL -> {
            }
            case MODIFY -> {
                buffer.putLong(command.price);
                buffer.putLong(command.quantity);
            }
        }
        int bodyLength = buffer.position() - bodyStart;
        crc.reset();
        crc.update(buffer.array(), buffer.arrayOffset() + bodyStart, bodyLength);
        buffer.putInt(start, bodyLength);
        buffer.putInt(start + 4, (int) crc.getValue());
    }

    /**
     * Decodes the body that starts at the buffer's position into {@code out}.
     *
     * @return false if the body is not a well-formed record of the stated length
     */
    static boolean decodeBody(ByteBuffer buffer, int bodyLength, Command out) {
        if (bodyLength < BASE_BODY + 8) {
            return false;
        }
        out.sequence = buffer.getLong();
        out.timestampMillis = buffer.getLong();
        CommandType type = CommandType.fromCode(buffer.get());
        if (type == null || bodyLength != bodyLengthOf(type)) {
            return false;
        }
        int symbolId = buffer.getInt();
        long orderId = buffer.getLong();
        switch (type) {
            case NEW_ORDER -> {
                long clientId = buffer.getLong();
                Side side = fromOrdinal(SIDES, buffer.get());
                OrderType orderType = fromOrdinal(ORDER_TYPES, buffer.get());
                TimeInForce tif = fromOrdinal(TIFS, buffer.get());
                long price = buffer.getLong();
                long stopPrice = buffer.getLong();
                long quantity = buffer.getLong();
                out.setNewOrder(symbolId, orderId, clientId, side, orderType, tif, price, stopPrice, quantity);
            }
            case CANCEL -> out.setCancel(symbolId, orderId);
            case CANCEL_ALL -> out.setCancelAll(orderId);
            case MODIFY -> {
                long price = buffer.getLong();
                long quantity = buffer.getLong();
                out.setModify(symbolId, orderId, price, quantity);
            }
        }
        return true;
    }

    static int bodyLengthOf(CommandType type) {
        return switch (type) {
            case NEW_ORDER -> NEW_ORDER_BODY;
            case CANCEL, CANCEL_ALL -> CANCEL_BODY;
            case MODIFY -> MODIFY_BODY;
        };
    }

    /** Nulls are journaled as -1 so that invalid requests replay exactly as they were received. */
    private static byte ordinal(Enum<?> value) {
        return value == null ? -1 : (byte) value.ordinal();
    }

    private static <E> E fromOrdinal(E[] values, byte ordinal) {
        return ordinal >= 0 && ordinal < values.length ? values[ordinal] : null;
    }
}
