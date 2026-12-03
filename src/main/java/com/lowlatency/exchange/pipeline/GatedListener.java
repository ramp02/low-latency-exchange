package com.lowlatency.exchange.pipeline;

import com.lowlatency.exchange.core.CancelReason;
import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.RejectReason;
import com.lowlatency.exchange.core.Side;

/**
 * Passes events on only once opened. During crash recovery the journal is replayed to rebuild the
 * books, and those events already went out before the crash, so they must not be sent twice.
 */
final class GatedListener implements ExecutionListener {
    private final ExecutionListener delegate;
    private boolean open;

    GatedListener(ExecutionListener delegate) {
        this.delegate = delegate;
    }

    void open() {
        open = true;
    }

    @Override
    public void onAccepted(long orderId, long clientId, Side side, OrderType type, long price, long quantity) {
        if (open) {
            delegate.onAccepted(orderId, clientId, side, type, price, quantity);
        }
    }

    @Override
    public void onRejected(long orderId, RejectReason reason) {
        if (open) {
            delegate.onRejected(orderId, reason);
        }
    }

    @Override
    public void onTrade(long tradeId, long takerOrderId, long makerOrderId, Side takerSide, long price, long quantity) {
        if (open) {
            delegate.onTrade(tradeId, takerOrderId, makerOrderId, takerSide, price, quantity);
        }
    }

    @Override
    public void onCancelled(long orderId, long remainingQuantity, CancelReason reason) {
        if (open) {
            delegate.onCancelled(orderId, remainingQuantity, reason);
        }
    }

    @Override
    public void onModified(long orderId, long newPrice, long newQuantity) {
        if (open) {
            delegate.onModified(orderId, newPrice, newQuantity);
        }
    }

    @Override
    public void onStopTriggered(long orderId) {
        if (open) {
            delegate.onStopTriggered(orderId);
        }
    }
}
