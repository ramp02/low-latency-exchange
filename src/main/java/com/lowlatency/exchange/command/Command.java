package com.lowlatency.exchange.command;

import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;

/**
 * One inbound request. Instances live pre-allocated in the ring buffer and are overwritten in
 * place, so publishing a command never allocates.
 *
 * <p>{@link #sequence} and {@link #timestampMillis} are assigned by the sequencer (the journal
 * stage), not by the client, so every command has one global, gap-free position in history.
 */
public final class Command {
    public CommandType type;
    public int symbolId;
    public long orderId;
    public long clientId;
    public Side side;
    public OrderType orderType;
    public TimeInForce timeInForce;
    public long price;
    public long stopPrice;
    public long quantity;

    public long sequence;
    public long timestampMillis;

    public void setNewOrder(int symbolId, long orderId, long clientId, Side side, OrderType orderType,
                            TimeInForce timeInForce, long price, long stopPrice, long quantity) {
        this.type = CommandType.NEW_ORDER;
        this.symbolId = symbolId;
        this.orderId = orderId;
        this.clientId = clientId;
        this.side = side;
        this.orderType = orderType;
        this.timeInForce = timeInForce;
        this.price = price;
        this.stopPrice = stopPrice;
        this.quantity = quantity;
    }

    public void setCancel(int symbolId, long orderId) {
        clear();
        this.type = CommandType.CANCEL;
        this.symbolId = symbolId;
        this.orderId = orderId;
    }

    public void setModify(int symbolId, long orderId, long newPrice, long newQuantity) {
        clear();
        this.type = CommandType.MODIFY;
        this.symbolId = symbolId;
        this.orderId = orderId;
        this.price = newPrice;
        this.quantity = newQuantity;
    }

    public void setCancelAll(long clientId) {
        clear();
        this.type = CommandType.CANCEL_ALL;
        this.symbolId = 0;
        this.orderId = 0;
        this.clientId = clientId;
    }

    public void copyFrom(Command other) {
        type = other.type;
        symbolId = other.symbolId;
        orderId = other.orderId;
        clientId = other.clientId;
        side = other.side;
        orderType = other.orderType;
        timeInForce = other.timeInForce;
        price = other.price;
        stopPrice = other.stopPrice;
        quantity = other.quantity;
        sequence = other.sequence;
        timestampMillis = other.timestampMillis;
    }

    private void clear() {
        clientId = 0;
        side = null;
        orderType = null;
        timeInForce = null;
        price = 0;
        stopPrice = 0;
        quantity = 0;
    }

    @Override
    public String toString() {
        return switch (type) {
            case NEW_ORDER -> "#%d NEW sym=%d id=%d client=%d %s %s %s price=%d stop=%d qty=%d".formatted(
                    sequence, symbolId, orderId, clientId, side, orderType, timeInForce, price, stopPrice, quantity);
            case CANCEL -> "#%d CANCEL sym=%d id=%d".formatted(sequence, symbolId, orderId);
            case MODIFY -> "#%d MODIFY sym=%d id=%d price=%d qty=%d".formatted(sequence, symbolId, orderId, price, quantity);
            case CANCEL_ALL -> "#%d CANCEL_ALL client=%d".formatted(sequence, clientId);
        };
    }
}
