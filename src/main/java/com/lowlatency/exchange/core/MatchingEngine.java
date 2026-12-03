package com.lowlatency.exchange.core;

import org.agrona.collections.Long2ObjectHashMap;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Matching engine for a single instrument, using price-time priority.
 *
 * <p>The engine is single-threaded by design: one thread owns the book, so there are no locks and
 * no races, and the same sequence of requests always produces the same sequence of events. That
 * determinism is what makes journaling and exact replay possible.
 *
 * <p>Prices are long integers counted in ticks, never floating point, so there is no rounding error.
 * Trades always execute at the resting (maker) order's price.
 *
 * <p>With self-trade prevention on, an incoming order never trades with a resting order from the
 * same client: the resting order is cancelled instead ("cancel resting", as on major exchanges) and
 * matching continues.
 */
public final class MatchingEngine {
    /** Returned by price queries when there is no price (empty side, or no trade yet). */
    public static final long NO_PRICE = Long.MIN_VALUE;

    private final String symbol;
    private final long minPrice;
    private final long maxPrice;
    private final BookSide bids;
    private final BookSide asks;
    private final OrderPool pool;
    private final ExecutionListener listener;
    private final boolean selfTradePrevention;
    private long[] massCancelScratch = new long[64];

    /** Every live order (resting or a pending stop), by order ID. Primitive keys: no boxing. */
    private final Long2ObjectHashMap<Order> activeOrders = new Long2ObjectHashMap<>();

    /** Pending stops by trigger price. Stops are rare compared to limit orders, so a tree is fine here. */
    private final TreeMap<Long, ArrayDeque<Order>> buyStops = new TreeMap<>();
    private final TreeMap<Long, ArrayDeque<Order>> sellStops = new TreeMap<>();
    private int pendingStopCount;

    private long sequence;
    private long tradeId;
    private long lastTradePrice = NO_PRICE;

    public MatchingEngine(String symbol, EngineConfig config, ExecutionListener listener) {
        this.symbol = symbol;
        this.minPrice = config.minPrice();
        this.maxPrice = config.maxPrice();
        this.bids = new BookSide(Side.BUY, minPrice, maxPrice);
        this.asks = new BookSide(Side.SELL, minPrice, maxPrice);
        this.pool = new OrderPool(config.orderPoolCapacity());
        this.listener = listener;
        this.selfTradePrevention = config.selfTradePrevention();
    }

    // ------------------------------------------------------------------ requests

    /**
     * Submits a new order.
     *
     * @param price     limit price in ticks; ignored for MARKET and STOP_MARKET
     * @param stopPrice trigger price in ticks; ignored unless the type is a stop
     */
    public void submit(long orderId, long clientId, Side side, OrderType type, TimeInForce timeInForce,
                       long price, long stopPrice, long quantity) {
        if (side == null || type == null || timeInForce == null) {
            listener.onRejected(orderId, RejectReason.INVALID_ORDER);
            return;
        }
        if (quantity <= 0) {
            listener.onRejected(orderId, RejectReason.INVALID_QUANTITY);
            return;
        }
        if (activeOrders.containsKey(orderId)) {
            listener.onRejected(orderId, RejectReason.DUPLICATE_ORDER_ID);
            return;
        }
        if (type.hasLimitPrice() && !inBand(price)) {
            listener.onRejected(orderId, RejectReason.PRICE_OUT_OF_BAND);
            return;
        }
        if (type.isStop() && !inBand(stopPrice)) {
            listener.onRejected(orderId, RejectReason.INVALID_STOP_PRICE);
            return;
        }
        Order order = pool.acquire();
        if (order == null) {
            listener.onRejected(orderId, RejectReason.POOL_EXHAUSTED);
            return;
        }

        order.init(orderId, clientId, side, type, timeInForce,
                type.hasLimitPrice() ? price : 0,
                type.isStop() ? stopPrice : 0,
                quantity, ++sequence);
        activeOrders.put(orderId, order);
        listener.onAccepted(orderId, clientId, side, type, order.price, quantity);

        if (type.isStop()) {
            if (!isTriggered(order)) {
                parkStop(order);
                return;
            }
            listener.onStopTriggered(orderId);
        }
        execute(order);
        processTriggeredStops();
    }

    /**
     * Cancels every resting order and pending stop belonging to one client (mass cancel), in
     * ascending order-ID order so the result is identical on replay. Used for cancel-on-disconnect.
     */
    public void cancelAll(long clientId) {
        int count = 0;
        for (Order order : activeOrders.values()) {
            if (order.clientId == clientId) {
                if (count == massCancelScratch.length) {
                    massCancelScratch = Arrays.copyOf(massCancelScratch, count * 2);
                }
                massCancelScratch[count++] = order.orderId;
            }
        }
        Arrays.sort(massCancelScratch, 0, count);
        for (int i = 0; i < count; i++) {
            Order order = activeOrders.get(massCancelScratch[i]);
            if (order.pendingStop) {
                unparkStop(order);
            } else {
                sideOf(order.side).remove(order);
            }
            finish(order, CancelReason.MASS_CANCEL);
        }
    }

    /** Cancels a resting order or a pending stop. */
    public void cancel(long orderId) {
        Order order = activeOrders.get(orderId);
        if (order == null) {
            listener.onRejected(orderId, RejectReason.UNKNOWN_ORDER);
            return;
        }
        if (order.pendingStop) {
            unparkStop(order);
        } else {
            sideOf(order.side).remove(order);
        }
        finish(order, CancelReason.USER_REQUESTED);
    }

    /**
     * Changes a resting order's price and/or remaining quantity.
     *
     * <p>Reducing the quantity at the same price keeps the order's place in the queue. Any other
     * change (new price, or more quantity) sends it to the back of the queue, the same rule real
     * exchanges use, so nobody can jump the queue by modifying. A new price that crosses the
     * spread trades immediately.
     */
    public void modify(long orderId, long newPrice, long newQuantity) {
        Order order = activeOrders.get(orderId);
        if (order == null) {
            listener.onRejected(orderId, RejectReason.UNKNOWN_ORDER);
            return;
        }
        if (order.pendingStop) {
            listener.onRejected(orderId, RejectReason.NOT_MODIFIABLE);
            return;
        }
        if (newQuantity <= 0) {
            listener.onRejected(orderId, RejectReason.INVALID_QUANTITY);
            return;
        }
        if (!inBand(newPrice)) {
            listener.onRejected(orderId, RejectReason.PRICE_OUT_OF_BAND);
            return;
        }

        if (newPrice == order.price && newQuantity <= order.remaining) {
            order.level.totalQuantity -= order.remaining - newQuantity;
            order.remaining = newQuantity;
            listener.onModified(orderId, newPrice, newQuantity);
            return;
        }

        sideOf(order.side).remove(order);
        order.price = newPrice;
        order.remaining = newQuantity;
        order.sequence = ++sequence;
        listener.onModified(orderId, newPrice, newQuantity);
        execute(order);
        processTriggeredStops();
    }

    // ------------------------------------------------------------------ matching

    /** Runs an order against the book, then rests, cancels or releases what is left of it. */
    private void execute(Order order) {
        if (order.timeInForce == TimeInForce.FOK && !canFillCompletely(order)) {
            finish(order, CancelReason.FOK_NOT_FILLABLE);
            return;
        }
        match(order);
        if (order.remaining == 0) {
            activeOrders.remove(order.orderId);
            pool.release(order);
        } else if (order.isMarket()) {
            finish(order, CancelReason.NO_LIQUIDITY);
        } else if (order.timeInForce == TimeInForce.IOC) {
            finish(order, CancelReason.IOC_REMAINDER);
        } else {
            sideOf(order.side).add(order);
        }
    }

    /** The hot path: walk the opposite side from the best price, filling makers in FIFO order. */
    private void match(Order taker) {
        BookSide opposite = sideOf(taker.side.opposite());
        boolean hasLimit = !taker.isMarket();
        while (taker.remaining > 0) {
            PriceLevel level = opposite.best();
            if (level == null || (hasLimit && !crosses(taker, level.price))) {
                return;
            }
            while (taker.remaining > 0 && !level.isEmpty()) {
                Order maker = level.head;
                if (selfTradePrevention && maker.clientId == taker.clientId) {
                    opposite.remove(maker);
                    finish(maker, CancelReason.SELF_TRADE_PREVENTION);
                    continue;
                }
                long quantity = Math.min(taker.remaining, maker.remaining);
                taker.remaining -= quantity;
                taker.filled += quantity;
                maker.remaining -= quantity;
                maker.filled += quantity;
                level.totalQuantity -= quantity;
                lastTradePrice = level.price;
                listener.onTrade(++tradeId, taker.orderId, maker.orderId, taker.side, level.price, quantity);
                if (maker.remaining == 0) {
                    opposite.remove(maker);
                    activeOrders.remove(maker.orderId);
                    pool.release(maker);
                }
            }
        }
    }

    /** Fill-or-kill pre-check: is there enough quantity at acceptable prices? Changes nothing. */
    private boolean canFillCompletely(Order order) {
        BookSide opposite = sideOf(order.side.opposite());
        long needed = order.remaining;
        for (PriceLevel level = opposite.best(); level != null; level = opposite.nextLevel(level)) {
            if (!order.isMarket() && !crosses(order, level.price)) {
                return false;
            }
            needed -= selfTradePrevention ? quantityFromOthers(level, order.clientId) : level.totalQuantity;
            if (needed <= 0) {
                return true;
            }
        }
        return false;
    }

    /** With self-trade prevention, a client's own resting orders would be cancelled, not filled. */
    private static long quantityFromOthers(PriceLevel level, long clientId) {
        long total = 0;
        for (Order o = level.head; o != null; o = o.next) {
            if (o.clientId != clientId) {
                total += o.remaining;
            }
        }
        return total;
    }

    private static boolean crosses(Order taker, long restingPrice) {
        return taker.side == Side.BUY ? restingPrice <= taker.price : restingPrice >= taker.price;
    }

    // ------------------------------------------------------------------ stops

    private boolean isTriggered(Order stop) {
        if (lastTradePrice == NO_PRICE) {
            return false;
        }
        return stop.side == Side.BUY ? lastTradePrice >= stop.stopPrice : lastTradePrice <= stop.stopPrice;
    }

    private void parkStop(Order stop) {
        stop.pendingStop = true;
        stopsFor(stop.side).computeIfAbsent(stop.stopPrice, p -> new ArrayDeque<>()).addLast(stop);
        pendingStopCount++;
    }

    private void unparkStop(Order stop) {
        TreeMap<Long, ArrayDeque<Order>> stops = stopsFor(stop.side);
        ArrayDeque<Order> queue = stops.get(stop.stopPrice);
        queue.remove(stop);
        if (queue.isEmpty()) {
            stops.remove(stop.stopPrice);
        }
        stop.pendingStop = false;
        pendingStopCount--;
    }

    /**
     * Fires every stop whose trigger the last trade price has reached. A fired stop can trade and
     * move the price far enough to trigger more stops (a cascade), so this loops until none are left.
     */
    private void processTriggeredStops() {
        Order stop;
        while ((stop = nextTriggeredStop()) != null) {
            listener.onStopTriggered(stop.orderId);
            execute(stop);
        }
    }

    private Order nextTriggeredStop() {
        if (lastTradePrice == NO_PRICE) {
            return null;
        }
        if (!buyStops.isEmpty() && buyStops.firstKey() <= lastTradePrice) {
            return pollStop(buyStops, buyStops.firstEntry());
        }
        if (!sellStops.isEmpty() && sellStops.lastKey() >= lastTradePrice) {
            return pollStop(sellStops, sellStops.lastEntry());
        }
        return null;
    }

    private Order pollStop(TreeMap<Long, ArrayDeque<Order>> stops, Map.Entry<Long, ArrayDeque<Order>> entry) {
        Order stop = entry.getValue().pollFirst();
        if (entry.getValue().isEmpty()) {
            stops.remove(entry.getKey());
        }
        stop.pendingStop = false;
        pendingStopCount--;
        return stop;
    }

    // ------------------------------------------------------------------ helpers

    private void finish(Order order, CancelReason reason) {
        activeOrders.remove(order.orderId);
        listener.onCancelled(order.orderId, order.remaining, reason);
        pool.release(order);
    }

    private BookSide sideOf(Side side) {
        return side == Side.BUY ? bids : asks;
    }

    private TreeMap<Long, ArrayDeque<Order>> stopsFor(Side side) {
        return side == Side.BUY ? buyStops : sellStops;
    }

    private boolean inBand(long price) {
        return price >= minPrice && price <= maxPrice;
    }

    // ------------------------------------------------------------------ queries (not on the hot path)

    public String symbol() {
        return symbol;
    }

    public long bestBid() {
        PriceLevel level = bids.best();
        return level == null ? NO_PRICE : level.price;
    }

    public long bestAsk() {
        PriceLevel level = asks.best();
        return level == null ? NO_PRICE : level.price;
    }

    public long lastTradePrice() {
        return lastTradePrice;
    }

    public long volumeAt(Side side, long price) {
        return inBand(price) ? sideOf(side).levelAt(price).totalQuantity : 0;
    }

    public int ordersAt(Side side, long price) {
        return inBand(price) ? sideOf(side).levelAt(price).orderCount : 0;
    }

    public int restingOrderCount() {
        return bids.orderCount() + asks.orderCount();
    }

    public int pendingStopCount() {
        return pendingStopCount;
    }

    public boolean isActive(long orderId) {
        return activeOrders.containsKey(orderId);
    }

    public int availableOrderCapacity() {
        return pool.available();
    }

    /** Up to {@code maxLevels} price levels, best first. */
    public List<LevelView> depth(Side side, int maxLevels) {
        BookSide book = sideOf(side);
        List<LevelView> result = new ArrayList<>();
        for (PriceLevel level = book.best(); level != null && result.size() < maxLevels; level = book.nextLevel(level)) {
            result.add(new LevelView(level.price, level.totalQuantity, level.orderCount));
        }
        return result;
    }

    /**
     * Copies up to {@code maxLevels} levels, best first, into caller-owned arrays and returns how
     * many were written. Allocates nothing, so market data can snapshot the book from the matching
     * thread without creating garbage.
     */
    public int depthInto(Side side, int maxLevels, long[] prices, long[] quantities) {
        BookSide book = sideOf(side);
        int count = 0;
        for (PriceLevel level = book.best(); level != null && count < maxLevels; level = book.nextLevel(level)) {
            prices[count] = level.price;
            quantities[count] = level.totalQuantity;
            count++;
        }
        return count;
    }

    /** Every resting order on one side, in the exact order it would be filled. */
    public List<OrderView> restingOrders(Side side) {
        BookSide book = sideOf(side);
        List<OrderView> result = new ArrayList<>();
        for (PriceLevel level = book.best(); level != null; level = book.nextLevel(level)) {
            for (Order order = level.head; order != null; order = order.next) {
                result.add(new OrderView(order.orderId, order.clientId, order.price, order.remaining));
            }
        }
        return result;
    }
}
