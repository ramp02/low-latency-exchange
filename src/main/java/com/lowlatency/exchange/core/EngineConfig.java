package com.lowlatency.exchange.core;

/**
 * Settings for one instrument's matching engine.
 *
 * @param minPrice          lowest valid price, in ticks
 * @param maxPrice          highest valid price, in ticks
 * @param orderPoolCapacity maximum number of live orders (resting plus pending stops)
 */
public record EngineConfig(long minPrice, long maxPrice, int orderPoolCapacity) {
    /** Upper bound on the price band, so the pre-allocated level arrays stay a sensible size. */
    public static final long MAX_PRICE_LEVELS = 10_000_000;

    public EngineConfig {
        if (minPrice < 0) {
            throw new IllegalArgumentException("minPrice must not be negative: " + minPrice);
        }
        if (maxPrice < minPrice) {
            throw new IllegalArgumentException("maxPrice must be >= minPrice");
        }
        if (maxPrice - minPrice + 1 > MAX_PRICE_LEVELS) {
            throw new IllegalArgumentException("price band too wide: more than " + MAX_PRICE_LEVELS + " levels");
        }
        if (orderPoolCapacity <= 0) {
            throw new IllegalArgumentException("orderPoolCapacity must be positive");
        }
    }
}
