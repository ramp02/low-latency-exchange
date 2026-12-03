package com.lowlatency.exchange.core;

/**
 * Why an accepted order left the book without being completely filled.
 * The ordinal is sent on the wire, so new values must only ever be added at the end.
 */
public enum CancelReason {
    /** The client asked for it. */
    USER_REQUESTED,
    /** Remainder of an immediate-or-cancel order. */
    IOC_REMAINDER,
    /** A fill-or-kill order could not be filled in full. */
    FOK_NOT_FILLABLE,
    /** A market order ran out of liquidity on the other side. */
    NO_LIQUIDITY,
    /** A resting order was cancelled because the same client's incoming order would have hit it. */
    SELF_TRADE_PREVENTION,
    /** All of a client's orders were cancelled at once, for example when its connection dropped. */
    MASS_CANCEL
}
