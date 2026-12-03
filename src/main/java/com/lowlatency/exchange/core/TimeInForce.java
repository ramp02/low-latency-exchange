package com.lowlatency.exchange.core;

/** How long an order stays live. */
public enum TimeInForce {
    /** Good till cancelled: any unfilled remainder rests on the book. */
    GTC,
    /** Immediate or cancel: fill what is possible now, cancel the rest. */
    IOC,
    /** Fill or kill: fill the whole quantity immediately, or do nothing at all. */
    FOK
}
