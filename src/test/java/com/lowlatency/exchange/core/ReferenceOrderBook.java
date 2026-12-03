package com.lowlatency.exchange.core;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * A deliberately naive order book: plain lists, re-sorted on every step. It is far too slow for
 * production but simple enough to be obviously correct, so it serves as the "oracle" that the fast
 * engine is checked against. Supports limit (GTC/IOC/FOK), market, cancel, modify and optional
 * self-trade prevention (cancel resting).
 */
final class ReferenceOrderBook {

    static final class Resting {
        final long id;
        final long clientId;
        final Side side;
        long price;
        long remaining;
        long sequence;

        Resting(long id, long clientId, Side side, long price, long remaining, long sequence) {
            this.id = id;
            this.clientId = clientId;
            this.side = side;
            this.price = price;
            this.remaining = remaining;
            this.sequence = sequence;
        }
    }

    record Fill(long takerId, long makerId, long price, long quantity) {
    }

    private final boolean selfTradePrevention;
    private final List<Resting> bids = new ArrayList<>();
    private final List<Resting> asks = new ArrayList<>();
    final List<Fill> fills = new ArrayList<>();
    private long sequence;

    ReferenceOrderBook(boolean selfTradePrevention) {
        this.selfTradePrevention = selfTradePrevention;
    }

    ReferenceOrderBook() {
        this(false);
    }

    void submit(long id, long clientId, Side side, boolean market, TimeInForce tif, long price, long quantity) {
        Resting taker = new Resting(id, clientId, side, price, quantity, ++sequence);
        if (tif == TimeInForce.FOK && available(taker, market) < quantity) {
            return;
        }
        match(taker, market);
        if (taker.remaining > 0 && !market && tif == TimeInForce.GTC) {
            own(side).add(taker);
        }
    }

    void submit(long id, Side side, boolean market, TimeInForce tif, long price, long quantity) {
        submit(id, 1, side, market, tif, price, quantity);
    }

    void cancel(long id) {
        bids.removeIf(r -> r.id == id);
        asks.removeIf(r -> r.id == id);
    }

    void modify(long id, long newPrice, long newQuantity) {
        Resting order = find(id);
        if (order == null) {
            return;
        }
        if (newPrice == order.price && newQuantity <= order.remaining) {
            order.remaining = newQuantity;
            return;
        }
        own(order.side).remove(order);
        order.price = newPrice;
        order.remaining = newQuantity;
        order.sequence = ++sequence;
        match(order, false);
        if (order.remaining > 0) {
            own(order.side).add(order);
        }
    }

    /** Resting orders in the order they would be filled: best price first, then earliest. */
    List<OrderView> snapshot(Side side) {
        return sorted(own(side), side).stream()
                .map(r -> new OrderView(r.id, r.clientId, r.price, r.remaining))
                .toList();
    }

    long bestPrice(Side side) {
        List<Resting> sorted = sorted(own(side), side);
        return sorted.isEmpty() ? MatchingEngine.NO_PRICE : sorted.get(0).price;
    }

    private void match(Resting taker, boolean market) {
        List<Resting> opposite = own(taker.side.opposite());
        while (taker.remaining > 0) {
            List<Resting> candidates = sorted(opposite, taker.side.opposite());
            if (candidates.isEmpty()) {
                return;
            }
            Resting maker = candidates.get(0);
            if (!market && !crosses(taker, maker.price)) {
                return;
            }
            if (selfTradePrevention && maker.clientId == taker.clientId) {
                opposite.remove(maker);
                continue;
            }
            long quantity = Math.min(taker.remaining, maker.remaining);
            taker.remaining -= quantity;
            maker.remaining -= quantity;
            fills.add(new Fill(taker.id, maker.id, maker.price, quantity));
            if (maker.remaining == 0) {
                opposite.remove(maker);
            }
        }
    }

    private long available(Resting taker, boolean market) {
        return own(taker.side.opposite()).stream()
                .filter(r -> market || crosses(taker, r.price))
                .filter(r -> !selfTradePrevention || r.clientId != taker.clientId)
                .mapToLong(r -> r.remaining)
                .sum();
    }

    private static boolean crosses(Resting taker, long price) {
        return taker.side == Side.BUY ? price <= taker.price : price >= taker.price;
    }

    private Resting find(long id) {
        for (Resting r : bids) {
            if (r.id == id) {
                return r;
            }
        }
        for (Resting r : asks) {
            if (r.id == id) {
                return r;
            }
        }
        return null;
    }

    private List<Resting> own(Side side) {
        return side == Side.BUY ? bids : asks;
    }

    private static List<Resting> sorted(List<Resting> orders, Side side) {
        Comparator<Resting> byPrice = Comparator.comparingLong(r -> r.price);
        if (side == Side.BUY) {
            byPrice = byPrice.reversed();
        }
        return orders.stream().sorted(byPrice.thenComparingLong(r -> r.sequence)).toList();
    }
}
