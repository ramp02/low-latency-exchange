package com.lowlatency.exchange.core;

/** Why a request (new order, cancel or modify) was refused without changing the book. */
public enum RejectReason {
    INVALID_ORDER,
    INVALID_QUANTITY,
    PRICE_OUT_OF_BAND,
    INVALID_STOP_PRICE,
    DUPLICATE_ORDER_ID,
    UNKNOWN_ORDER,
    NOT_MODIFIABLE,
    POOL_EXHAUSTED
}
