package com.lowlatency.exchange.core;

/** A read-only snapshot of one price level, for market data and tests. */
public record LevelView(long price, long quantity, int orderCount) {
}
