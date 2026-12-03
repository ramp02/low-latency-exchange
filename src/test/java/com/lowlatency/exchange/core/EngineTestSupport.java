package com.lowlatency.exchange.core;

import org.junit.jupiter.api.BeforeEach;

/** Shared setup and short helpers so each test reads like a trading scenario. */
abstract class EngineTestSupport {
    static final long MIN_PRICE = 1;
    static final long MAX_PRICE = 1_000;

    RecordingListener events;
    MatchingEngine engine;

    @BeforeEach
    void setUp() {
        events = new RecordingListener();
        engine = new MatchingEngine("TEST", new EngineConfig(MIN_PRICE, MAX_PRICE, 10_000), events);
    }

    void buy(long id, long price, long qty) {
        engine.submit(id, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, price, 0, qty);
    }

    void sell(long id, long price, long qty) {
        engine.submit(id, 2, Side.SELL, OrderType.LIMIT, TimeInForce.GTC, price, 0, qty);
    }

    void limit(long id, Side side, TimeInForce tif, long price, long qty) {
        engine.submit(id, 1, side, OrderType.LIMIT, tif, price, 0, qty);
    }

    void market(long id, Side side, long qty) {
        engine.submit(id, 3, side, OrderType.MARKET, TimeInForce.IOC, 0, 0, qty);
    }

    void stopMarket(long id, Side side, long stopPrice, long qty) {
        engine.submit(id, 4, side, OrderType.STOP_MARKET, TimeInForce.GTC, 0, stopPrice, qty);
    }

    void stopLimit(long id, Side side, long stopPrice, long price, long qty) {
        engine.submit(id, 4, side, OrderType.STOP_LIMIT, TimeInForce.GTC, price, stopPrice, qty);
    }

    static RecordingListener.Trade trade(long taker, long maker, Side takerSide, long price, long qty) {
        return new RecordingListener.Trade(taker, maker, takerSide, price, qty);
    }
}
