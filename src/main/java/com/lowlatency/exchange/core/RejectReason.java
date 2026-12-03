package com.lowlatency.exchange.core;

/**
 * Why a request (new order, cancel or modify) was refused without changing the book.
 * The ordinal is sent on the wire, so new values must only ever be added at the end.
 */
public enum RejectReason {
    INVALID_ORDER,
    INVALID_QUANTITY,
    PRICE_OUT_OF_BAND,
    INVALID_STOP_PRICE,
    DUPLICATE_ORDER_ID,
    UNKNOWN_ORDER,
    NOT_MODIFIABLE,
    POOL_EXHAUSTED,
    /** Pre-trade risk: order quantity above the instrument's per-order maximum. */
    RISK_MAX_QUANTITY,
    /** Pre-trade risk: price times quantity above the per-order maximum. */
    RISK_MAX_NOTIONAL,
    /** Pre-trade risk: limit price too far from the last trade (fat-finger protection). */
    RISK_PRICE_COLLAR,
    /** Pre-trade risk: the order could take the client's position past its limit. */
    RISK_POSITION_LIMIT,
    /** Gateway: no instrument with that symbol ID. */
    UNKNOWN_SYMBOL,
    /** Gateway: client order ID outside the allowed range. */
    INVALID_CLIENT_ORDER_ID
}
