package com.lowlatency.exchange.core;

import java.util.ArrayList;
import java.util.List;

/** Records every engine event as a value object so tests can assert on exact sequences. */
final class RecordingListener implements ExecutionListener {

    sealed interface Event permits Accepted, Rejected, Trade, Cancelled, Modified, StopTriggered {
    }

    record Accepted(long orderId, long clientId, Side side, OrderType type, long price, long quantity) implements Event {
    }

    record Rejected(long orderId, RejectReason reason) implements Event {
    }

    record Trade(long takerOrderId, long makerOrderId, Side takerSide, long price, long quantity) implements Event {
    }

    record Cancelled(long orderId, long remaining, CancelReason reason) implements Event {
    }

    record Modified(long orderId, long price, long quantity) implements Event {
    }

    record StopTriggered(long orderId) implements Event {
    }

    final List<Event> events = new ArrayList<>();
    final List<Long> tradeIds = new ArrayList<>();

    @Override
    public void onAccepted(long orderId, long clientId, Side side, OrderType type, long price, long quantity) {
        events.add(new Accepted(orderId, clientId, side, type, price, quantity));
    }

    @Override
    public void onRejected(long orderId, RejectReason reason) {
        events.add(new Rejected(orderId, reason));
    }

    @Override
    public void onTrade(long tradeId, long takerOrderId, long makerOrderId, Side takerSide, long price, long quantity) {
        tradeIds.add(tradeId);
        events.add(new Trade(takerOrderId, makerOrderId, takerSide, price, quantity));
    }

    @Override
    public void onCancelled(long orderId, long remainingQuantity, CancelReason reason) {
        events.add(new Cancelled(orderId, remainingQuantity, reason));
    }

    @Override
    public void onModified(long orderId, long newPrice, long newQuantity) {
        events.add(new Modified(orderId, newPrice, newQuantity));
    }

    @Override
    public void onStopTriggered(long orderId) {
        events.add(new StopTriggered(orderId));
    }

    <T extends Event> List<T> ofType(Class<T> type) {
        return events.stream().filter(type::isInstance).map(type::cast).toList();
    }

    List<Trade> trades() {
        return ofType(Trade.class);
    }

    Event last() {
        return events.get(events.size() - 1);
    }

    void clear() {
        events.clear();
        tradeIds.clear();
    }
}
