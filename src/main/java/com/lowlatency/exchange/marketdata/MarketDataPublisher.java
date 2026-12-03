package com.lowlatency.exchange.marketdata;

import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.InsufficientCapacityException;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;
import com.lowlatency.exchange.core.CancelReason;
import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.core.MatchingEngine;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.pipeline.BatchHook;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntFunction;
import java.util.function.LongSupplier;

/**
 * Publishes market data from the matching thread without ever slowing it down.
 *
 * <pre>
 *  matching thread
 *    engine events --> per-symbol tap: trades published immediately, book marked dirty
 *    end of batch  --> one depth snapshot per dirty book (conflation)
 *        |  tryNext(): never blocks; if the ring is full the update is dropped and counted
 *        v
 *  [ market data ring buffer ]  (single producer)
 *        |
 *        v
 *  market data thread --> MarketDataState (book, tape, candles, stats) --> web clients
 * </pre>
 *
 * Conflation means a burst of 1,000 orders in one batch costs one snapshot, not 1,000. A dropped
 * snapshot leaves the book dirty, so the next batch end retries it and the view self-heals.
 */
public final class MarketDataPublisher implements BatchHook, AutoCloseable {
    private final MarketDataState state;
    private final LongSupplier clock;
    private final Disruptor<MarketDataEvent> disruptor;
    private final RingBuffer<MarketDataEvent> ringBuffer;
    private final EventHandler<MarketDataEvent> consumer;
    private final boolean[] dirty;
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong published = new AtomicLong();
    private volatile boolean started;

    public MarketDataPublisher(MarketDataState state, int ringBufferSize, LongSupplier clock) {
        this.state = state;
        this.clock = clock;
        this.dirty = new boolean[state.symbolCount()];
        this.disruptor = new Disruptor<>(MarketDataEvent::new, ringBufferSize, DaemonThreadFactory.INSTANCE,
                ProducerType.SINGLE, new BlockingWaitStrategy());
        this.consumer = (event, sequence, endOfBatch) -> state.apply(event);
        disruptor.handleEventsWith(consumer);
        this.ringBuffer = disruptor.getRingBuffer();
    }

    public MarketDataPublisher(MarketDataState state) {
        this(state, 16_384, System::currentTimeMillis);
    }

    /** Starts the consumer thread. Call before the exchange starts, so the initial books arrive. */
    public void start() {
        disruptor.start();
        started = true;
    }

    /** Listener factory to combine with the gateway's, for example with {@code TeeListener.both}. */
    public IntFunction<ExecutionListener> listeners() {
        return Tap::new;
    }

    @Override
    public void onStart(MatchingEngine[] engines) {
        for (int i = 0; i < engines.length; i++) {
            dirty[i] = true;
        }
        onBatchEnd(engines);
    }

    @Override
    public void onBatchEnd(MatchingEngine[] engines) {
        for (int i = 0; i < dirty.length; i++) {
            if (dirty[i] && publishBook(engines[i], i)) {
                dirty[i] = false;
            }
        }
    }

    private boolean publishBook(MatchingEngine engine, int symbolId) {
        long slot;
        try {
            slot = ringBuffer.tryNext();
        } catch (InsufficientCapacityException e) {
            dropped.incrementAndGet();
            return false;
        }
        try {
            MarketDataEvent event = ringBuffer.get(slot);
            event.type = MarketDataEvent.BOOK;
            event.symbolId = symbolId;
            event.timeMillis = clock.getAsLong();
            event.bidLevels = engine.depthInto(Side.BUY, MarketDataEvent.DEPTH, event.bidPrices, event.bidQuantities);
            event.askLevels = engine.depthInto(Side.SELL, MarketDataEvent.DEPTH, event.askPrices, event.askQuantities);
        } finally {
            ringBuffer.publish(slot);
        }
        published.incrementAndGet();
        return true;
    }

    private void publishTrade(int symbolId, long tradeId, Side takerSide, long price, long quantity) {
        long slot;
        try {
            slot = ringBuffer.tryNext();
        } catch (InsufficientCapacityException e) {
            dropped.incrementAndGet();
            return;
        }
        try {
            ringBuffer.get(slot).setTrade(symbolId, clock.getAsLong(), tradeId, takerSide, price, quantity);
        } finally {
            ringBuffer.publish(slot);
        }
        published.incrementAndGet();
    }

    /** Updates that could not be published because the consumer had fallen a whole ring behind. */
    public long dropped() {
        return dropped.get();
    }

    public long published() {
        return published.get();
    }

    /** Waits until the consumer has applied everything published, then stops it. */
    @Override
    public void close() {
        if (!started) {
            return;
        }
        started = false;
        long target = ringBuffer.getCursor();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (disruptor.getSequenceValueFor(consumer) < target && System.nanoTime() < deadline) {
            LockSupport.parkNanos(100_000);
        }
        disruptor.halt();
    }

    /** Runs on the matching thread: notes which books changed and forwards trades. */
    private final class Tap implements ExecutionListener {
        private final int symbolId;

        Tap(int symbolId) {
            this.symbolId = symbolId;
        }

        @Override
        public void onAccepted(long orderId, long clientId, Side side, OrderType type, long price, long quantity) {
            dirty[symbolId] = true;
        }

        @Override
        public void onTrade(long tradeId, long takerOrderId, long makerOrderId, Side takerSide, long price, long quantity) {
            dirty[symbolId] = true;
            publishTrade(symbolId, tradeId, takerSide, price, quantity);
        }

        @Override
        public void onCancelled(long orderId, long remainingQuantity, CancelReason reason) {
            dirty[symbolId] = true;
        }

        @Override
        public void onModified(long orderId, long newPrice, long newQuantity) {
            dirty[symbolId] = true;
        }

        @Override
        public void onStopTriggered(long orderId) {
            dirty[symbolId] = true;
        }
    }
}
