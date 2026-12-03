package com.lowlatency.exchange.core;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for the building blocks underneath the matching engine. */
class ComponentTest {

    private static Order order(long id, Side side, long price, long qty) {
        Order o = new Order();
        o.init(id, 1, side, OrderType.LIMIT, TimeInForce.GTC, price, 0, qty, id);
        return o;
    }

    private static List<Long> ids(PriceLevel level) {
        List<Long> ids = new ArrayList<>();
        for (Order o = level.head; o != null; o = o.next) {
            ids.add(o.orderId);
        }
        return ids;
    }

    @Nested
    class PriceLevelTests {
        final PriceLevel level = new PriceLevel(100, 0);

        @Test
        void newLevelIsEmpty() {
            assertTrue(level.isEmpty());
            assertEquals(0, level.totalQuantity);
        }

        @Test
        void appendKeepsArrivalOrder() {
            level.append(order(1, Side.BUY, 100, 1));
            level.append(order(2, Side.BUY, 100, 2));
            level.append(order(3, Side.BUY, 100, 3));
            assertEquals(List.of(1L, 2L, 3L), ids(level));
            assertEquals(6, level.totalQuantity);
            assertEquals(3, level.orderCount);
        }

        @Test
        void removeHeadMiddleAndTail() {
            Order a = order(1, Side.BUY, 100, 1);
            Order b = order(2, Side.BUY, 100, 1);
            Order c = order(3, Side.BUY, 100, 1);
            Order d = order(4, Side.BUY, 100, 1);
            level.append(a);
            level.append(b);
            level.append(c);
            level.append(d);
            level.remove(b);
            assertEquals(List.of(1L, 3L, 4L), ids(level));
            level.remove(a);
            assertEquals(List.of(3L, 4L), ids(level));
            level.remove(d);
            assertEquals(List.of(3L), ids(level));
            assertSame(c, level.head);
            assertSame(c, level.tail);
        }

        @Test
        void removingOnlyOrderEmptiesLevel() {
            Order a = order(1, Side.BUY, 100, 5);
            level.append(a);
            level.remove(a);
            assertTrue(level.isEmpty());
            assertNull(level.tail);
            assertEquals(0, level.totalQuantity);
            assertNull(a.level);
        }

        @Test
        void removedOrderIsFullyUnlinked() {
            Order a = order(1, Side.BUY, 100, 1);
            Order b = order(2, Side.BUY, 100, 1);
            level.append(a);
            level.append(b);
            level.remove(a);
            assertNull(a.next);
            assertNull(a.prev);
            assertNull(b.prev);
        }
    }

    @Nested
    class BookSideTests {

        @Test
        void bidSideBestIsHighestPrice() {
            BookSide bids = new BookSide(Side.BUY, 1, 100);
            bids.add(order(1, Side.BUY, 10, 1));
            bids.add(order(2, Side.BUY, 50, 1));
            bids.add(order(3, Side.BUY, 30, 1));
            assertEquals(50, bids.best().price);
        }

        @Test
        void askSideBestIsLowestPrice() {
            BookSide asks = new BookSide(Side.SELL, 1, 100);
            asks.add(order(1, Side.SELL, 60, 1));
            asks.add(order(2, Side.SELL, 20, 1));
            asks.add(order(3, Side.SELL, 40, 1));
            assertEquals(20, asks.best().price);
        }

        @Test
        void iterationVisitsLevelsInPriorityOrder() {
            BookSide asks = new BookSide(Side.SELL, 1, 1_000);
            for (long p : new long[]{500, 3, 999, 64, 65, 1}) {
                asks.add(order(p, Side.SELL, p, 1));
            }
            List<Long> prices = new ArrayList<>();
            for (PriceLevel l = asks.best(); l != null; l = asks.nextLevel(l)) {
                prices.add(l.price);
            }
            assertEquals(List.of(1L, 3L, 64L, 65L, 500L, 999L), prices);
        }

        @Test
        void bestFallsBackWhenTopLevelEmpties() {
            BookSide bids = new BookSide(Side.BUY, 1, 1_000);
            Order top = order(1, Side.BUY, 900, 1);
            bids.add(top);
            bids.add(order(2, Side.BUY, 5, 1));
            bids.remove(top);
            assertEquals(5, bids.best().price);
        }

        @Test
        void emptySideHasNoBest() {
            BookSide bids = new BookSide(Side.BUY, 1, 10);
            Order o = order(1, Side.BUY, 5, 1);
            bids.add(o);
            bids.remove(o);
            assertNull(bids.best());
            assertEquals(0, bids.orderCount());
        }

        @ParameterizedTest
        @ValueSource(longs = {1, 63, 64, 65, 127, 128, 10_000})
        void handlesBitsetWordBoundaries(long price) {
            BookSide bids = new BookSide(Side.BUY, 1, 10_000);
            Order o = order(1, Side.BUY, price, 1);
            bids.add(o);
            assertEquals(price, bids.best().price);
            bids.remove(o);
            assertNull(bids.best());
        }
    }

    @Nested
    class OrderPoolTests {

        @Test
        void acquireUntilEmptyThenNull() {
            OrderPool pool = new OrderPool(3);
            Order a = pool.acquire();
            Order b = pool.acquire();
            Order c = pool.acquire();
            assertNotSame(a, b);
            assertNotSame(b, c);
            assertNull(pool.acquire());
            assertEquals(0, pool.available());
        }

        @Test
        void releasedOrdersAreResetAndReused() {
            OrderPool pool = new OrderPool(1);
            Order a = pool.acquire();
            a.init(7, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 10, 1);
            pool.release(a);
            Order again = pool.acquire();
            assertSame(a, again);
            assertEquals(0, again.orderId());
            assertNull(again.side());
        }

        @ParameterizedTest
        @ValueSource(ints = {0, -1})
        void rejectsNonPositiveCapacity(int capacity) {
            assertThrows(IllegalArgumentException.class, () -> new OrderPool(capacity));
        }
    }

    @Nested
    class EngineConfigTests {

        @Test
        void rejectsInvertedBand() {
            assertThrows(IllegalArgumentException.class, () -> new EngineConfig(100, 99, 10));
        }

        @Test
        void rejectsNegativeMinPrice() {
            assertThrows(IllegalArgumentException.class, () -> new EngineConfig(-1, 10, 10));
        }

        @Test
        void rejectsOversizedBand() {
            assertThrows(IllegalArgumentException.class, () -> new EngineConfig(0, EngineConfig.MAX_PRICE_LEVELS, 10));
        }

        @Test
        void rejectsZeroPoolCapacity() {
            assertThrows(IllegalArgumentException.class, () -> new EngineConfig(1, 10, 0));
        }

        @Test
        void acceptsSinglePriceBand() {
            EngineConfig config = new EngineConfig(5, 5, 1);
            assertEquals(5, config.minPrice());
        }
    }
}
