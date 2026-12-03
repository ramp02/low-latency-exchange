package com.lowlatency.exchange.gateway;

/**
 * Maps a client's own order IDs into the engine's single global ID space without any lookup table:
 * {@code internal = clientId << 32 | clientOrderId}. Two clients can both use order ID 1 without
 * clashing, and the owner of any engine event is recovered with a shift. Because it is a pure
 * function, it needs no state, so it survives restarts and replays for free.
 */
public final class OrderIds {
    public static final long MAX_CLIENT_ID = Integer.MAX_VALUE;
    public static final long MAX_CLIENT_ORDER_ID = 0xFFFF_FFFFL;

    private OrderIds() {
    }

    public static boolean validClientId(long clientId) {
        return clientId >= 1 && clientId <= MAX_CLIENT_ID;
    }

    public static boolean validClientOrderId(long clientOrderId) {
        return clientOrderId >= 1 && clientOrderId <= MAX_CLIENT_ORDER_ID;
    }

    public static long internal(long clientId, long clientOrderId) {
        return clientId << 32 | clientOrderId;
    }

    public static long clientOf(long internalId) {
        return internalId >>> 32;
    }

    public static long clientOrderOf(long internalId) {
        return internalId & MAX_CLIENT_ORDER_ID;
    }
}
