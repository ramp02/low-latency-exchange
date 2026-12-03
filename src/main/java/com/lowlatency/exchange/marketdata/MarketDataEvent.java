package com.lowlatency.exchange.marketdata;

import com.lowlatency.exchange.core.Side;

/**
 * One pre-allocated slot in the market data ring buffer. The matching thread overwrites the fields
 * in place, so publishing a book snapshot or a trade creates no garbage.
 */
public final class MarketDataEvent {
    public static final byte BOOK = 1;
    public static final byte TRADE = 2;

    /** Levels per side carried in a book snapshot. */
    public static final int DEPTH = 10;

    byte type;
    int symbolId;
    long timeMillis;

    // trade
    long tradeId;
    long price;
    long quantity;
    Side takerSide;

    // book
    int bidLevels;
    int askLevels;
    final long[] bidPrices = new long[DEPTH];
    final long[] bidQuantities = new long[DEPTH];
    final long[] askPrices = new long[DEPTH];
    final long[] askQuantities = new long[DEPTH];

    void setTrade(int symbolId, long timeMillis, long tradeId, Side takerSide, long price, long quantity) {
        this.type = TRADE;
        this.symbolId = symbolId;
        this.timeMillis = timeMillis;
        this.tradeId = tradeId;
        this.takerSide = takerSide;
        this.price = price;
        this.quantity = quantity;
    }
}
