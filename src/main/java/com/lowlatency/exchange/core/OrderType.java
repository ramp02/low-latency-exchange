package com.lowlatency.exchange.core;

/** How an order is priced. */
public enum OrderType {
    /** Trades at its limit price or better; any remainder can rest on the book. */
    LIMIT,
    /** Trades at whatever prices are available; never rests on the book. */
    MARKET,
    /** Parked until the last trade price reaches the stop price, then becomes a market order. */
    STOP_MARKET,
    /** Parked until the last trade price reaches the stop price, then becomes a limit order. */
    STOP_LIMIT;

    public boolean isStop() {
        return this == STOP_MARKET || this == STOP_LIMIT;
    }

    public boolean hasLimitPrice() {
        return this == LIMIT || this == STOP_LIMIT;
    }
}
