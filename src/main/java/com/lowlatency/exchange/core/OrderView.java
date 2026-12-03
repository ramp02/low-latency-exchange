package com.lowlatency.exchange.core;

/** A read-only snapshot of one resting order. */
public record OrderView(long orderId, long clientId, long price, long remaining) {
}
