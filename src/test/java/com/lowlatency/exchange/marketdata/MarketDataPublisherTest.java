package com.lowlatency.exchange.marketdata;

import com.lowlatency.exchange.core.EngineConfig;
import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.core.MatchingEngine;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;
import com.lowlatency.exchange.pipeline.Exchange;
import com.lowlatency.exchange.pipeline.ExchangeConfig;
import com.lowlatency.exchange.pipeline.Instrument;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.function.BooleanSupplier;

import static com.lowlatency.exchange.marketdata.MarketDataStateTest.messageOfType;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class MarketDataPublisherTest {
    static final EngineConfig ENGINE = new EngineConfig(1, 10_000, 10_000);

    @TempDir
    Path dir;

    @Test
    void depthIntoCopiesBestLevelsFirstWithoutAllocating() {
        MatchingEngine engine = new MatchingEngine("AAA", ENGINE, ExecutionListener.NO_OP);
        engine.submit(1, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 99, 0, 5);
        engine.submit(2, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 3);
        engine.submit(3, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 4);
        engine.submit(4, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 98, 0, 1);

        long[] prices = new long[2];
        long[] quantities = new long[2];
        assertEquals(2, engine.depthInto(Side.BUY, 2, prices, quantities));
        assertEquals(100, prices[0]);
        assertEquals(7, quantities[0]);
        assertEquals(99, prices[1]);
        assertEquals(0, engine.depthInto(Side.SELL, 2, prices, quantities));
    }

    @Test
    void aFullRingDropsUpdatesInsteadOfBlockingAndTheBookRecovers() throws Exception {
        MarketDataState state = new MarketDataState(List.of("AAA"));
        MarketDataPublisher publisher = new MarketDataPublisher(state, 4, () -> 0L);
        ExecutionListener tap = publisher.listeners().apply(0);
        MatchingEngine engine = new MatchingEngine("AAA", ENGINE, tap);
        MatchingEngine[] engines = {engine};

        // consumer not started yet: the 4-slot ring fills and then everything else is dropped
        for (int i = 0; i < 10; i++) {
            tap.onTrade(i + 1, 1, 2, Side.BUY, 100, 1);
        }
        assertEquals(4, publisher.published());
        assertEquals(6, publisher.dropped());

        engine.submit(1, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 5);
        publisher.onBatchEnd(engines); // dropped, so the book stays dirty
        assertEquals(7, publisher.dropped());

        publisher.start();
        try {
            await(() -> state.drainUpdates().stream().anyMatch(m -> m.startsWith("{\"type\":\"trades\"")));
            publisher.onBatchEnd(engines); // retried now that there is room
            await(() -> state.bookJson(0).contains("[[100,5]]"));
        } finally {
            publisher.close();
        }
    }

    @Test
    void conflatesOneSnapshotPerDirtyBookPerBatch() {
        MarketDataState state = new MarketDataState(List.of("AAA", "BBB"));
        MarketDataPublisher publisher = new MarketDataPublisher(state, 64, () -> 0L);
        ExecutionListener tap = publisher.listeners().apply(0);
        MatchingEngine a = new MatchingEngine("AAA", ENGINE, tap);
        MatchingEngine b = new MatchingEngine("BBB", ENGINE, publisher.listeners().apply(1));

        for (int i = 1; i <= 20; i++) {
            a.submit(i, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 100 - i, 0, 1);
        }
        publisher.onBatchEnd(new MatchingEngine[]{a, b});
        assertEquals(1, publisher.published()); // 20 orders, one book, one snapshot
        publisher.onBatchEnd(new MatchingEngine[]{a, b});
        assertEquals(1, publisher.published()); // nothing changed
    }

    @Test
    void liveExchangeFeedsBooksTradesAndRecoveredState() throws Exception {
        List<Instrument> instruments = List.of(new Instrument(0, "AAA", ENGINE));
        ExchangeConfig config = new ExchangeConfig(instruments, dir, 1 << 20, false, 1024, false);

        MarketDataState state = new MarketDataState(List.of("AAA"));
        MarketDataPublisher publisher = new MarketDataPublisher(state);
        publisher.start();
        try (Exchange exchange = new Exchange(config, publisher.listeners(), System::currentTimeMillis, publisher)) {
            exchange.start();
            exchange.submitOrder(0, 1, 1, Side.SELL, OrderType.LIMIT, TimeInForce.GTC, 101, 0, 10);
            exchange.submitOrder(0, 2, 2, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 101, 0, 4);
            exchange.submitOrder(0, 3, 2, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 99, 0, 7);
            await(() -> state.bookJson(0).equals(
                    "{\"type\":\"book\",\"symbol\":0,\"bids\":[[99,7]],\"asks\":[[101,6]]}"));
            await(() -> state.statsJson(0).contains("\"last\":101"));
        } finally {
            publisher.close();
        }

        // a restarted exchange publishes the recovered book on start, but not the old trades again
        MarketDataState after = new MarketDataState(List.of("AAA"));
        MarketDataPublisher second = new MarketDataPublisher(after);
        second.start();
        try (Exchange exchange = new Exchange(config, second.listeners(), System::currentTimeMillis, second)) {
            exchange.start();
            await(() -> after.bookJson(0).contains("[[99,7]]"));
            assertEquals("{\"type\":\"trades\",\"symbol\":0,\"trades\":[]}", messageOfType(after.snapshotMessages(), "trades"));
        } finally {
            second.close();
        }
        assertTrue(second.dropped() == 0);
    }

    static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("condition not met in time");
            }
            Thread.sleep(5);
        }
    }
}
