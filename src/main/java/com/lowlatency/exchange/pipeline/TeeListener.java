package com.lowlatency.exchange.pipeline;

import com.lowlatency.exchange.core.CancelReason;
import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.RejectReason;
import com.lowlatency.exchange.core.Side;

import java.util.function.IntFunction;

/** Sends every event to two listeners, first then second. */
public final class TeeListener implements ExecutionListener {
    private final ExecutionListener first;
    private final ExecutionListener second;

    public TeeListener(ExecutionListener first, ExecutionListener second) {
        this.first = first;
        this.second = second;
    }

    /** Combines two per-symbol listener factories so every symbol's events reach both. */
    public static IntFunction<ExecutionListener> both(IntFunction<ExecutionListener> first,
                                                      IntFunction<ExecutionListener> second) {
        return symbolId -> new TeeListener(first.apply(symbolId), second.apply(symbolId));
    }

    @Override
    public void onAccepted(long orderId, long clientId, Side side, OrderType type, long price, long quantity) {
        first.onAccepted(orderId, clientId, side, type, price, quantity);
        second.onAccepted(orderId, clientId, side, type, price, quantity);
    }

    @Override
    public void onRejected(long orderId, RejectReason reason) {
        first.onRejected(orderId, reason);
        second.onRejected(orderId, reason);
    }

    @Override
    public void onTrade(long tradeId, long takerOrderId, long makerOrderId, Side takerSide, long price, long quantity) {
        first.onTrade(tradeId, takerOrderId, makerOrderId, takerSide, price, quantity);
        second.onTrade(tradeId, takerOrderId, makerOrderId, takerSide, price, quantity);
    }

    @Override
    public void onCancelled(long orderId, long remainingQuantity, CancelReason reason) {
        first.onCancelled(orderId, remainingQuantity, reason);
        second.onCancelled(orderId, remainingQuantity, reason);
    }

    @Override
    public void onModified(long orderId, long newPrice, long newQuantity) {
        first.onModified(orderId, newPrice, newQuantity);
        second.onModified(orderId, newPrice, newQuantity);
    }

    @Override
    public void onStopTriggered(long orderId) {
        first.onStopTriggered(orderId);
        second.onStopTriggered(orderId);
    }
}
