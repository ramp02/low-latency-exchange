package com.lowlatency.exchange.core;

/**
 * Receives every outcome the engine produces, in order. Arguments are primitives so that reporting
 * events allocates nothing. Callbacks run on the engine thread and must not call back into the
 * engine.
 */
public interface ExecutionListener {

    default void onAccepted(long orderId, long clientId, Side side, OrderType type, long price, long quantity) {
    }

    default void onRejected(long orderId, RejectReason reason) {
    }

    /** A trade between an incoming (taker) order and a resting (maker) order, at the maker's price. */
    default void onTrade(long tradeId, long takerOrderId, long makerOrderId, Side takerSide, long price, long quantity) {
    }

    default void onCancelled(long orderId, long remainingQuantity, CancelReason reason) {
    }

    default void onModified(long orderId, long newPrice, long newQuantity) {
    }

    default void onStopTriggered(long orderId) {
    }

    ExecutionListener NO_OP = new ExecutionListener() {
    };
}
