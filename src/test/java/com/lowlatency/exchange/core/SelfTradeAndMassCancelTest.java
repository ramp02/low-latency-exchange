package com.lowlatency.exchange.core;

import com.lowlatency.exchange.core.RecordingListener.Cancelled;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SelfTradeAndMassCancelTest {
    private static final long ALICE = 1;
    private static final long BOB = 2;

    RecordingListener events;
    MatchingEngine engine;

    @BeforeEach
    void setUp() {
        events = new RecordingListener();
        engine = new MatchingEngine("STP", new EngineConfig(1, 1_000, 1_000, true), events);
    }

    void order(long id, long client, Side side, long price, long qty) {
        engine.submit(id, client, side, OrderType.LIMIT, TimeInForce.GTC, price, 0, qty);
    }

    @Nested
    class SelfTradePrevention {

        @Test
        void ownRestingOrderIsCancelledInsteadOfTraded() {
            order(1, ALICE, Side.SELL, 100, 10);
            order(2, ALICE, Side.BUY, 100, 10);
            assertTrue(events.trades().isEmpty());
            assertTrue(events.events.contains(new Cancelled(1, 10, CancelReason.SELF_TRADE_PREVENTION)));
            assertEquals(100, engine.bestBid());
            assertEquals(MatchingEngine.NO_PRICE, engine.bestAsk());
        }

        @Test
        void matchingContinuesPastOwnOrderToOthers() {
            order(1, ALICE, Side.SELL, 100, 5);
            order(2, BOB, Side.SELL, 100, 5);
            order(3, ALICE, Side.BUY, 100, 5);
            assertEquals(List.of(new RecordingListener.Trade(3, 2, Side.BUY, 100, 5)), events.trades());
            assertFalse(engine.isActive(1));
        }

        @Test
        void otherClientsTradeNormally() {
            order(1, ALICE, Side.SELL, 100, 5);
            order(2, BOB, Side.BUY, 100, 5);
            assertEquals(1, events.trades().size());
        }

        @Test
        void fillOrKillIgnoresOwnLiquidity() {
            order(1, ALICE, Side.SELL, 100, 5);
            order(2, BOB, Side.SELL, 100, 5);
            engine.submit(3, ALICE, Side.BUY, OrderType.LIMIT, TimeInForce.FOK, 100, 0, 6);
            assertTrue(events.trades().isEmpty());
            assertEquals(new Cancelled(3, 6, CancelReason.FOK_NOT_FILLABLE), events.last());
            assertTrue(engine.isActive(1), "a killed FOK must not cancel anything");
        }

        @Test
        void fillOrKillFillsFromOthersOnly() {
            order(1, ALICE, Side.SELL, 100, 5);
            order(2, BOB, Side.SELL, 100, 5);
            engine.submit(3, ALICE, Side.BUY, OrderType.LIMIT, TimeInForce.FOK, 100, 0, 5);
            assertEquals(List.of(new RecordingListener.Trade(3, 2, Side.BUY, 100, 5)), events.trades());
        }

        @Test
        void offByDefault() {
            MatchingEngine plain = new MatchingEngine("P", new EngineConfig(1, 1_000, 100), events);
            plain.submit(1, ALICE, Side.SELL, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 5);
            plain.submit(2, ALICE, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 5);
            assertEquals(1, events.trades().size());
        }
    }

    @Nested
    class MassCancel {

        @Test
        void cancelsEveryOrderOfOneClientOnly() {
            order(1, ALICE, Side.BUY, 90, 5);
            order(2, BOB, Side.BUY, 91, 5);
            order(3, ALICE, Side.SELL, 110, 5);
            engine.submit(4, ALICE, Side.BUY, OrderType.STOP_MARKET, TimeInForce.GTC, 0, 120, 5);
            events.clear();
            engine.cancelAll(ALICE);
            assertEquals(List.of(
                    new Cancelled(1, 5, CancelReason.MASS_CANCEL),
                    new Cancelled(3, 5, CancelReason.MASS_CANCEL),
                    new Cancelled(4, 5, CancelReason.MASS_CANCEL)), events.events);
            assertEquals(1, engine.restingOrderCount());
            assertEquals(0, engine.pendingStopCount());
            assertTrue(engine.isActive(2));
        }

        @Test
        void clientWithNoOrdersIsANoOp() {
            order(1, BOB, Side.BUY, 90, 5);
            events.clear();
            engine.cancelAll(ALICE);
            assertTrue(events.events.isEmpty());
        }

        @Test
        void handlesMoreOrdersThanTheScratchBuffer() {
            for (int i = 1; i <= 500; i++) {
                order(i, ALICE, Side.BUY, 1 + i % 50, 1);
            }
            engine.cancelAll(ALICE);
            assertEquals(0, engine.restingOrderCount());
            assertEquals(500, events.ofType(Cancelled.class).size());
            List<Long> ids = events.ofType(Cancelled.class).stream().map(Cancelled::orderId).toList();
            assertEquals(ids.stream().sorted().toList(), ids, "cancelled in ascending ID order");
        }
    }
}
