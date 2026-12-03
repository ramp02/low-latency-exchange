package com.lowlatency.exchange.risk;

import com.lowlatency.exchange.command.Command;
import com.lowlatency.exchange.core.CancelReason;
import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.core.MatchingEngine;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.RejectReason;
import com.lowlatency.exchange.core.Side;
import org.agrona.collections.Long2LongHashMap;
import org.agrona.collections.Long2ObjectHashMap;

/**
 * Pre-trade risk checks for one instrument.
 *
 * <p>It does two jobs:
 * <ol>
 *   <li>{@link #check(Command)} runs before a command reaches the engine and can refuse it.</li>
 *   <li>As an {@link ExecutionListener} it watches the engine's events to keep each client's
 *       position (what they have bought minus sold) and open quantity (what is still working on the
 *       book) up to date.</li>
 * </ol>
 *
 * It runs on the matching thread and depends only on the command stream, so replaying the journal
 * rebuilds exactly the same risk state as before a restart: no separate persistence needed.
 *
 * <p>The position check is worst case: a buy is allowed only if the client's position plus every open
 * buy plus this order would still be within the limit, as if everything filled.
 */
public final class RiskTracker implements ExecutionListener {
    private static final long BASIS_POINTS = 10_000;
    private static final long NO_CLIENT = Long.MIN_VALUE;

    private final RiskLimits limits;
    private MatchingEngine engine;

    private final Long2ObjectHashMap<Exposure> clients = new Long2ObjectHashMap<>();
    /** Live order -> remaining quantity, positive for buys and negative for sells. */
    private final Long2LongHashMap orderRemaining = new Long2LongHashMap(0);
    private final Long2LongHashMap orderClient = new Long2LongHashMap(NO_CLIENT);

    /** One client's exposure on this instrument. */
    public static final class Exposure {
        long position;
        long openBuy;
        long openSell;

        public long position() {
            return position;
        }

        public long openBuy() {
            return openBuy;
        }

        public long openSell() {
            return openSell;
        }
    }

    public RiskTracker(RiskLimits limits) {
        this.limits = limits;
    }

    /** The engine whose last trade price feeds the price collar. Set once, after construction. */
    public void attach(MatchingEngine engine) {
        this.engine = engine;
    }

    /** Returns why the command must be refused, or null if it may go to the engine. */
    public RejectReason check(Command command) {
        return switch (command.type) {
            case NEW_ORDER -> checkNewOrder(command);
            case MODIFY -> checkModify(command);
            case CANCEL, CANCEL_ALL -> null;
        };
    }

    private RejectReason checkNewOrder(Command c) {
        if (c.side == null || c.orderType == null || c.quantity <= 0) {
            return null;
        }
        if (c.quantity > limits.maxOrderQuantity()) {
            return RejectReason.RISK_MAX_QUANTITY;
        }
        long referencePrice = c.orderType.hasLimitPrice() ? c.price : engine.lastTradePrice();
        if (referencePrice > 0 && referencePrice != MatchingEngine.NO_PRICE
                && c.quantity > limits.maxOrderNotional() / referencePrice) {
            return RejectReason.RISK_MAX_NOTIONAL;
        }
        if (c.orderType.hasLimitPrice() && outsideCollar(c.price)) {
            return RejectReason.RISK_PRICE_COLLAR;
        }
        if (wouldBreachPosition(c.clientId, c.side, c.quantity)) {
            return RejectReason.RISK_POSITION_LIMIT;
        }
        return null;
    }

    private RejectReason checkModify(Command c) {
        long clientId = orderClient.get(c.orderId);
        if (clientId == NO_CLIENT || c.quantity <= 0) {
            return null;
        }
        if (c.quantity > limits.maxOrderQuantity()) {
            return RejectReason.RISK_MAX_QUANTITY;
        }
        if (c.price > 0 && c.quantity > limits.maxOrderNotional() / c.price) {
            return RejectReason.RISK_MAX_NOTIONAL;
        }
        if (outsideCollar(c.price)) {
            return RejectReason.RISK_PRICE_COLLAR;
        }
        long signed = orderRemaining.get(c.orderId);
        long increase = c.quantity - Math.abs(signed);
        Side side = signed > 0 ? Side.BUY : Side.SELL;
        if (increase > 0 && wouldBreachPosition(clientId, side, increase)) {
            return RejectReason.RISK_POSITION_LIMIT;
        }
        return null;
    }

    private boolean outsideCollar(long price) {
        long last = engine.lastTradePrice();
        if (limits.priceCollarBps() == 0 || last == MatchingEngine.NO_PRICE) {
            return false;
        }
        return Math.abs(price - last) * BASIS_POINTS > limits.priceCollarBps() * last;
    }

    private boolean wouldBreachPosition(long clientId, Side side, long additional) {
        Exposure e = clients.get(clientId);
        long position = e == null ? 0 : e.position;
        long open = e == null ? 0 : (side == Side.BUY ? e.openBuy : e.openSell);
        long worstCase = side == Side.BUY ? position + open + additional : -position + open + additional;
        return worstCase > limits.maxPosition();
    }

    // ------------------------------------------------------------------ state from engine events

    @Override
    public void onAccepted(long orderId, long clientId, Side side, OrderType type, long price, long quantity) {
        orderClient.put(orderId, clientId);
        orderRemaining.put(orderId, side == Side.BUY ? quantity : -quantity);
        Exposure e = exposure(clientId);
        if (side == Side.BUY) {
            e.openBuy += quantity;
        } else {
            e.openSell += quantity;
        }
    }

    @Override
    public void onTrade(long tradeId, long takerOrderId, long makerOrderId, Side takerSide, long price, long quantity) {
        fill(takerOrderId, quantity);
        fill(makerOrderId, quantity);
    }

    @Override
    public void onCancelled(long orderId, long remainingQuantity, CancelReason reason) {
        long signed = orderRemaining.get(orderId);
        Exposure e = exposure(orderClient.get(orderId));
        if (signed > 0) {
            e.openBuy -= remainingQuantity;
        } else {
            e.openSell -= remainingQuantity;
        }
        forget(orderId);
    }

    @Override
    public void onModified(long orderId, long newPrice, long newQuantity) {
        long signed = orderRemaining.get(orderId);
        Exposure e = exposure(orderClient.get(orderId));
        long change = newQuantity - Math.abs(signed);
        if (signed > 0) {
            e.openBuy += change;
            orderRemaining.put(orderId, newQuantity);
        } else {
            e.openSell += change;
            orderRemaining.put(orderId, -newQuantity);
        }
    }

    private void fill(long orderId, long quantity) {
        long signed = orderRemaining.get(orderId);
        Exposure e = exposure(orderClient.get(orderId));
        if (signed > 0) {
            e.position += quantity;
            e.openBuy -= quantity;
            signed -= quantity;
        } else {
            e.position -= quantity;
            e.openSell -= quantity;
            signed += quantity;
        }
        if (signed == 0) {
            forget(orderId);
        } else {
            orderRemaining.put(orderId, signed);
        }
    }

    private void forget(long orderId) {
        orderRemaining.remove(orderId);
        orderClient.remove(orderId);
    }

    private Exposure exposure(long clientId) {
        Exposure e = clients.get(clientId);
        if (e == null) {
            e = new Exposure();
            clients.put(clientId, e);
        }
        return e;
    }

    /** A client's current exposure; all zeros if the client has never traded this instrument. */
    public Exposure exposureOf(long clientId) {
        Exposure e = clients.get(clientId);
        return e == null ? new Exposure() : e;
    }
}
