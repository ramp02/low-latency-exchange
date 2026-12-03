package com.lowlatency.exchange.core;

/** Why an accepted order left the book without being completely filled. */
public enum CancelReason {
    /** The client asked for it. */
    USER_REQUESTED,
    /** Remainder of an immediate-or-cancel order. */
    IOC_REMAINDER,
    /** A fill-or-kill order could not be filled in full. */
    FOK_NOT_FILLABLE,
    /** A market order ran out of liquidity on the other side. */
    NO_LIQUIDITY
}
