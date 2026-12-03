package com.lowlatency.exchange.risk;

/**
 * Pre-trade risk limits for one instrument.
 *
 * @param maxOrderQuantity largest quantity a single order may have
 * @param maxOrderNotional largest price x quantity a single order may have
 * @param priceCollarBps   how far (in basis points, 1/100 of a percent) a limit price may be from
 *                         the last trade; 0 turns the check off
 * @param maxPosition      largest absolute position a client may reach, counting open orders as if
 *                         they all fill
 */
public record RiskLimits(long maxOrderQuantity, long maxOrderNotional, long priceCollarBps, long maxPosition) {

    /** No limits at all. */
    public static final RiskLimits NONE = new RiskLimits(Long.MAX_VALUE, Long.MAX_VALUE, 0, Long.MAX_VALUE);

    public RiskLimits {
        if (maxOrderQuantity <= 0 || maxOrderNotional <= 0 || maxPosition <= 0) {
            throw new IllegalArgumentException("limits must be positive");
        }
        if (priceCollarBps < 0) {
            throw new IllegalArgumentException("priceCollarBps must not be negative");
        }
    }
}
