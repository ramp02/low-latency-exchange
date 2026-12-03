package com.lowlatency.exchange.core;

/**
 * A live order. Instances are pooled and reused, so nothing outside the engine may keep a
 * reference to one after the engine has finished with it.
 *
 * <p>Orders resting at the same price form an intrusive doubly linked list ({@link #prev} and
 * {@link #next}), which gives O(1) append, O(1) removal from anywhere in the queue, and no
 * allocation of list nodes.
 */
public final class Order {
    long orderId;
    long clientId;
    Side side;
    OrderType type;
    TimeInForce timeInForce;
    /** Limit price in ticks; 0 for market orders. */
    long price;
    /** Trigger price in ticks; 0 for non-stop orders. */
    long stopPrice;
    long remaining;
    long filled;
    /** Time priority: lower sequence numbers were accepted earlier. */
    long sequence;
    /** True while a stop order is parked waiting for its trigger. */
    boolean pendingStop;

    Order prev;
    Order next;
    PriceLevel level;

    Order() {
    }

    void init(long orderId, long clientId, Side side, OrderType type, TimeInForce timeInForce,
              long price, long stopPrice, long quantity, long sequence) {
        this.orderId = orderId;
        this.clientId = clientId;
        this.side = side;
        this.type = type;
        this.timeInForce = timeInForce;
        this.price = price;
        this.stopPrice = stopPrice;
        this.remaining = quantity;
        this.filled = 0;
        this.sequence = sequence;
        this.pendingStop = false;
        this.prev = null;
        this.next = null;
        this.level = null;
    }

    void reset() {
        init(0, 0, null, null, null, 0, 0, 0, 0);
    }

    /** True for orders with no limit price once they are live (market and triggered stop-market). */
    boolean isMarket() {
        return type == OrderType.MARKET || type == OrderType.STOP_MARKET;
    }

    public long orderId() {
        return orderId;
    }

    public long clientId() {
        return clientId;
    }

    public Side side() {
        return side;
    }

    public OrderType type() {
        return type;
    }

    public TimeInForce timeInForce() {
        return timeInForce;
    }

    public long price() {
        return price;
    }

    public long stopPrice() {
        return stopPrice;
    }

    public long remaining() {
        return remaining;
    }

    public long filled() {
        return filled;
    }

    public long sequence() {
        return sequence;
    }
}
