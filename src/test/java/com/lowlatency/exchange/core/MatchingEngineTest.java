package com.lowlatency.exchange.core;

import com.lowlatency.exchange.core.RecordingListener.Accepted;
import com.lowlatency.exchange.core.RecordingListener.Cancelled;
import com.lowlatency.exchange.core.RecordingListener.Modified;
import com.lowlatency.exchange.core.RecordingListener.Rejected;
import com.lowlatency.exchange.core.RecordingListener.StopTriggered;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static com.lowlatency.exchange.core.MatchingEngine.NO_PRICE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MatchingEngineTest extends EngineTestSupport {

    @Nested
    @DisplayName("Validation")
    class Validation {

        @ParameterizedTest
        @ValueSource(longs = {0, -1, -100, Long.MIN_VALUE})
        void rejectsNonPositiveQuantity(long quantity) {
            buy(1, 100, quantity);
            assertEquals(List.of(new Rejected(1, RejectReason.INVALID_QUANTITY)), events.events);
        }

        @ParameterizedTest
        @ValueSource(longs = {0, -5, 1_001, Long.MAX_VALUE, Long.MIN_VALUE})
        void rejectsLimitPriceOutsideBand(long price) {
            buy(1, price, 10);
            assertEquals(new Rejected(1, RejectReason.PRICE_OUT_OF_BAND), events.last());
            assertEquals(0, engine.restingOrderCount());
        }

        @ParameterizedTest
        @ValueSource(longs = {MIN_PRICE, MAX_PRICE})
        void acceptsPricesAtBandEdges(long price) {
            buy(1, price, 10);
            assertEquals(price, engine.bestBid());
        }

        @ParameterizedTest
        @ValueSource(longs = {0, 1_001, -1})
        void rejectsStopPriceOutsideBand(long stopPrice) {
            stopMarket(1, Side.BUY, stopPrice, 10);
            assertEquals(new Rejected(1, RejectReason.INVALID_STOP_PRICE), events.last());
            assertEquals(0, engine.pendingStopCount());
        }

        @Test
        void rejectsDuplicateOrderIdOfRestingOrder() {
            buy(1, 100, 10);
            sell(1, 200, 10);
            assertEquals(new Rejected(1, RejectReason.DUPLICATE_ORDER_ID), events.last());
            assertEquals(NO_PRICE, engine.bestAsk());
        }

        @Test
        void rejectsDuplicateOrderIdOfPendingStop() {
            stopMarket(1, Side.BUY, 150, 10);
            buy(1, 100, 10);
            assertEquals(new Rejected(1, RejectReason.DUPLICATE_ORDER_ID), events.last());
        }

        @Test
        void allowsReusingIdOnceOrderIsGone() {
            buy(1, 100, 10);
            sell(2, 100, 10);
            buy(1, 90, 5);
            assertEquals(90, engine.bestBid());
        }

        @Test
        void rejectsMissingFields() {
            engine.submit(1, 1, null, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 10);
            engine.submit(2, 1, Side.BUY, null, TimeInForce.GTC, 100, 0, 10);
            engine.submit(3, 1, Side.BUY, OrderType.LIMIT, null, 100, 0, 10);
            assertEquals(List.of(
                    new Rejected(1, RejectReason.INVALID_ORDER),
                    new Rejected(2, RejectReason.INVALID_ORDER),
                    new Rejected(3, RejectReason.INVALID_ORDER)), events.events);
        }

        @Test
        void marketOrderIgnoresPriceField() {
            sell(1, 100, 10);
            engine.submit(2, 1, Side.BUY, OrderType.MARKET, TimeInForce.IOC, -999, 0, 10);
            assertEquals(List.of(trade(2, 1, Side.BUY, 100, 10)), events.trades());
        }

        @Test
        void rejectedOrderLeavesBookUntouched() {
            buy(1, 100, 10);
            buy(2, 5_000, 10);
            assertEquals(1, engine.restingOrderCount());
            assertEquals(100, engine.bestBid());
        }

        @Test
        void acceptedOrderEmitsAcceptedEvent() {
            buy(1, 100, 10);
            assertEquals(List.of(new Accepted(1, 1, Side.BUY, OrderType.LIMIT, 100, 10)), events.events);
        }
    }

    @Nested
    @DisplayName("Limit orders")
    class LimitOrders {

        @Test
        void restsWhenBookIsEmpty() {
            buy(1, 100, 10);
            assertEquals(100, engine.bestBid());
            assertEquals(10, engine.volumeAt(Side.BUY, 100));
            assertTrue(events.trades().isEmpty());
        }

        @Test
        void matchingPricesTrade() {
            sell(1, 100, 10);
            buy(2, 100, 10);
            assertEquals(List.of(trade(2, 1, Side.BUY, 100, 10)), events.trades());
            assertEquals(0, engine.restingOrderCount());
        }

        @Test
        void nonCrossingPricesDoNotTrade() {
            sell(1, 101, 10);
            buy(2, 100, 10);
            assertTrue(events.trades().isEmpty());
            assertEquals(100, engine.bestBid());
            assertEquals(101, engine.bestAsk());
        }

        @Test
        void aggressiveBuyTradesAtRestingAskPrice() {
            sell(1, 100, 10);
            buy(2, 105, 10);
            assertEquals(List.of(trade(2, 1, Side.BUY, 100, 10)), events.trades());
        }

        @Test
        void aggressiveSellTradesAtRestingBidPrice() {
            buy(1, 100, 10);
            sell(2, 95, 10);
            assertEquals(List.of(trade(2, 1, Side.SELL, 100, 10)), events.trades());
        }

        @Test
        void takerRemainderRestsAfterPartialFill() {
            sell(1, 100, 4);
            buy(2, 100, 10);
            assertEquals(List.of(trade(2, 1, Side.BUY, 100, 4)), events.trades());
            assertEquals(6, engine.volumeAt(Side.BUY, 100));
            assertEquals(NO_PRICE, engine.bestAsk());
        }

        @Test
        void makerRemainderStaysAfterPartialFill() {
            sell(1, 100, 10);
            buy(2, 100, 3);
            assertEquals(7, engine.volumeAt(Side.SELL, 100));
            assertTrue(engine.isActive(1));
            assertFalse(engine.isActive(2));
        }

        @Test
        void sweepsSeveralLevelsBestPriceFirst() {
            sell(1, 102, 5);
            sell(2, 100, 5);
            sell(3, 101, 5);
            buy(4, 102, 15);
            assertEquals(List.of(
                    trade(4, 2, Side.BUY, 100, 5),
                    trade(4, 3, Side.BUY, 101, 5),
                    trade(4, 1, Side.BUY, 102, 5)), events.trades());
        }

        @Test
        void stopsSweepingAtLimitPrice() {
            sell(1, 100, 5);
            sell(2, 101, 5);
            sell(3, 102, 5);
            buy(4, 101, 20);
            assertEquals(2, events.trades().size());
            assertEquals(101, engine.bestBid());
            assertEquals(10, engine.volumeAt(Side.BUY, 101));
            assertEquals(102, engine.bestAsk());
        }

        @Test
        void bestBidIsHighestBid() {
            buy(1, 98, 1);
            buy(2, 100, 1);
            buy(3, 99, 1);
            assertEquals(100, engine.bestBid());
        }

        @Test
        void bestAskIsLowestAsk() {
            sell(1, 103, 1);
            sell(2, 101, 1);
            sell(3, 102, 1);
            assertEquals(101, engine.bestAsk());
        }

        @Test
        void volumeAggregatesAcrossOrdersAtLevel() {
            buy(1, 100, 3);
            buy(2, 100, 4);
            buy(3, 100, 5);
            assertEquals(12, engine.volumeAt(Side.BUY, 100));
            assertEquals(3, engine.ordersAt(Side.BUY, 100));
        }

        @Test
        void filledOrdersAreNoLongerActive() {
            sell(1, 100, 10);
            buy(2, 100, 10);
            assertFalse(engine.isActive(1));
            assertFalse(engine.isActive(2));
        }

        @Test
        void tradeIdsAreStrictlyIncreasing() {
            sell(1, 100, 1);
            sell(2, 100, 1);
            sell(3, 101, 1);
            buy(4, 101, 3);
            assertEquals(List.of(1L, 2L, 3L), events.tradeIds);
        }

        @Test
        void sumOfTradeQuantitiesEqualsFilledQuantity() {
            sell(1, 100, 7);
            sell(2, 101, 8);
            buy(3, 101, 12);
            long traded = events.trades().stream().mapToLong(RecordingListener.Trade::quantity).sum();
            assertEquals(12, traded);
            assertEquals(3, engine.volumeAt(Side.SELL, 101));
        }

        @ParameterizedTest
        @EnumSource(Side.class)
        void restingOrderOnEitherSideIsReportedInDepth(Side side) {
            limit(1, side, TimeInForce.GTC, 100, 10);
            assertEquals(List.of(new LevelView(100, 10, 1)), engine.depth(side, 5));
            assertTrue(engine.depth(side.opposite(), 5).isEmpty());
        }
    }

    @Nested
    @DisplayName("Price-time priority")
    class Priority {

        @Test
        void earlierOrderAtSamePriceFillsFirst() {
            sell(1, 100, 5);
            sell(2, 100, 5);
            buy(3, 100, 5);
            assertEquals(List.of(trade(3, 1, Side.BUY, 100, 5)), events.trades());
            assertTrue(engine.isActive(2));
        }

        @Test
        void betterPriceBeatsEarlierWorsePrice() {
            sell(1, 101, 5);
            sell(2, 100, 5);
            buy(3, 101, 5);
            assertEquals(List.of(trade(3, 2, Side.BUY, 100, 5)), events.trades());
        }

        @ParameterizedTest
        @ValueSource(ints = {2, 5, 20, 100})
        void queueIsFirstInFirstOut(int count) {
            for (int i = 1; i <= count; i++) {
                sell(i, 100, 1);
            }
            buy(1_000, 100, count);
            List<RecordingListener.Trade> trades = events.trades();
            assertEquals(count, trades.size());
            for (int i = 0; i < count; i++) {
                assertEquals(i + 1, trades.get(i).makerOrderId());
            }
        }

        @Test
        void partiallyFilledMakerKeepsItsPlace() {
            sell(1, 100, 10);
            sell(2, 100, 10);
            buy(3, 100, 4);
            buy(4, 100, 4);
            assertEquals(List.of(1L, 1L), events.trades().stream().map(RecordingListener.Trade::makerOrderId).toList());
        }

        @Test
        void restingOrdersListedInFillOrder() {
            buy(1, 99, 1);
            buy(2, 100, 1);
            buy(3, 100, 1);
            buy(4, 98, 1);
            List<Long> ids = engine.restingOrders(Side.BUY).stream().map(OrderView::orderId).toList();
            assertEquals(List.of(2L, 3L, 1L, 4L), ids);
        }
    }

    @Nested
    @DisplayName("Market orders")
    class MarketOrders {

        @Test
        void marketBuyTakesBestAsks() {
            sell(1, 101, 5);
            sell(2, 100, 5);
            market(3, Side.BUY, 7);
            assertEquals(List.of(trade(3, 2, Side.BUY, 100, 5), trade(3, 1, Side.BUY, 101, 2)), events.trades());
        }

        @Test
        void marketSellTakesBestBids() {
            buy(1, 99, 5);
            buy(2, 100, 5);
            market(3, Side.SELL, 6);
            assertEquals(List.of(trade(3, 2, Side.SELL, 100, 5), trade(3, 1, Side.SELL, 99, 1)), events.trades());
        }

        @Test
        void marketOrderOnEmptyBookIsCancelled() {
            market(1, Side.BUY, 10);
            assertEquals(new Cancelled(1, 10, CancelReason.NO_LIQUIDITY), events.last());
            assertFalse(engine.isActive(1));
        }

        @Test
        void marketRemainderCancelledWhenBookRunsOut() {
            sell(1, 100, 4);
            market(2, Side.BUY, 10);
            assertEquals(new Cancelled(2, 6, CancelReason.NO_LIQUIDITY), events.last());
        }

        @ParameterizedTest
        @EnumSource(TimeInForce.class)
        void marketOrderNeverRests(TimeInForce tif) {
            sell(1, 100, 1);
            engine.submit(2, 1, Side.BUY, OrderType.MARKET, tif, 0, 0, 1_000);
            assertFalse(engine.isActive(2));
            assertEquals(NO_PRICE, engine.bestBid());
        }

        @Test
        void marketOrderWalksEntireBook() {
            for (int i = 0; i < 10; i++) {
                sell(i + 1, 100 + i, 1);
            }
            market(100, Side.BUY, 10);
            assertEquals(10, events.trades().size());
            assertEquals(109, engine.lastTradePrice());
        }
    }

    @Nested
    @DisplayName("Immediate-or-cancel")
    class ImmediateOrCancel {

        @Test
        void fillsWhatItCanAndCancelsTheRest() {
            sell(1, 100, 4);
            limit(2, Side.BUY, TimeInForce.IOC, 100, 10);
            assertEquals(List.of(trade(2, 1, Side.BUY, 100, 4)), events.trades());
            assertEquals(new Cancelled(2, 6, CancelReason.IOC_REMAINDER), events.last());
            assertEquals(NO_PRICE, engine.bestBid());
        }

        @Test
        void nonCrossingIocCancelsEverything() {
            sell(1, 101, 10);
            limit(2, Side.BUY, TimeInForce.IOC, 100, 10);
            assertEquals(new Cancelled(2, 10, CancelReason.IOC_REMAINDER), events.last());
            assertEquals(1, engine.restingOrderCount());
        }

        @Test
        void fullyFilledIocEmitsNoCancel() {
            sell(1, 100, 10);
            limit(2, Side.BUY, TimeInForce.IOC, 100, 10);
            assertTrue(events.ofType(Cancelled.class).isEmpty());
        }

        @Test
        void iocRespectsLimitPrice() {
            sell(1, 100, 5);
            sell(2, 102, 5);
            limit(3, Side.BUY, TimeInForce.IOC, 101, 10);
            assertEquals(1, events.trades().size());
            assertEquals(102, engine.bestAsk());
        }
    }

    @Nested
    @DisplayName("Fill-or-kill")
    class FillOrKill {

        @Test
        void fillsCompletelyWhenEnoughLiquidity() {
            sell(1, 100, 5);
            sell(2, 101, 5);
            limit(3, Side.BUY, TimeInForce.FOK, 101, 10);
            assertEquals(2, events.trades().size());
            assertEquals(0, engine.restingOrderCount());
        }

        @Test
        void killedWithoutTradingWhenLiquidityShort() {
            sell(1, 100, 5);
            limit(2, Side.BUY, TimeInForce.FOK, 100, 6);
            assertTrue(events.trades().isEmpty());
            assertEquals(new Cancelled(2, 6, CancelReason.FOK_NOT_FILLABLE), events.last());
            assertEquals(5, engine.volumeAt(Side.SELL, 100));
        }

        @Test
        void onlyCountsLiquidityWithinLimitPrice() {
            sell(1, 100, 5);
            sell(2, 102, 100);
            limit(3, Side.BUY, TimeInForce.FOK, 101, 10);
            assertTrue(events.trades().isEmpty());
        }

        @Test
        void exactQuantityAcrossLevelsFills() {
            sell(1, 100, 3);
            sell(2, 100, 3);
            sell(3, 101, 4);
            limit(4, Side.SELL.opposite(), TimeInForce.FOK, 101, 10);
            assertEquals(3, events.trades().size());
        }

        @Test
        void marketFillOrKill() {
            buy(1, 100, 5);
            engine.submit(2, 1, Side.SELL, OrderType.MARKET, TimeInForce.FOK, 0, 0, 6);
            assertEquals(new Cancelled(2, 6, CancelReason.FOK_NOT_FILLABLE), events.last());
            engine.submit(3, 1, Side.SELL, OrderType.MARKET, TimeInForce.FOK, 0, 0, 5);
            assertEquals(1, events.trades().size());
        }

        @Test
        void sellFokOnEmptyBookIsKilled() {
            limit(1, Side.SELL, TimeInForce.FOK, 100, 1);
            assertEquals(new Cancelled(1, 1, CancelReason.FOK_NOT_FILLABLE), events.last());
        }
    }

    @Nested
    @DisplayName("Stop orders")
    class Stops {

        @Test
        void stopParksUntilTriggered() {
            stopMarket(1, Side.BUY, 105, 10);
            assertEquals(1, engine.pendingStopCount());
            assertEquals(0, engine.restingOrderCount());
            assertTrue(engine.isActive(1));
        }

        @Test
        void noTriggerBeforeFirstTrade() {
            sell(1, 100, 10);
            stopMarket(2, Side.SELL, 200, 5);
            assertEquals(1, engine.pendingStopCount());
        }

        @Test
        void buyStopFiresWhenTradeReachesStopPrice() {
            stopMarket(1, Side.BUY, 101, 5);
            sell(2, 101, 1);
            sell(3, 102, 10);
            buy(4, 101, 1);
            assertTrue(events.events.contains(new StopTriggered(1)));
            assertEquals(trade(1, 3, Side.BUY, 102, 5), events.trades().get(1));
            assertEquals(0, engine.pendingStopCount());
        }

        @Test
        void buyStopStaysParkedBelowStopPrice() {
            stopMarket(1, Side.BUY, 101, 5);
            sell(2, 100, 1);
            buy(3, 100, 1);
            assertEquals(1, engine.pendingStopCount());
        }

        @Test
        void sellStopFiresWhenTradeAtOrBelowStopPrice() {
            buy(1, 95, 10);
            stopMarket(2, Side.SELL, 99, 3);
            buy(3, 99, 1);
            sell(4, 99, 1);
            assertTrue(events.events.contains(new StopTriggered(2)));
            assertEquals(trade(2, 1, Side.SELL, 95, 3), events.trades().get(1));
        }

        @Test
        void stopLimitRestsIfItCannotFill() {
            stopLimit(1, Side.BUY, 101, 101, 5);
            sell(2, 101, 1);
            buy(3, 101, 1);
            assertEquals(101, engine.bestBid());
            assertEquals(5, engine.volumeAt(Side.BUY, 101));
        }

        @Test
        void stopAlreadyThroughPriceFiresImmediately() {
            sell(1, 110, 1);
            buy(2, 110, 1);
            sell(3, 111, 5);
            stopMarket(4, Side.BUY, 105, 5);
            assertEquals(List.of(new StopTriggered(4)), events.ofType(StopTriggered.class));
            assertEquals(trade(4, 3, Side.BUY, 111, 5), events.trades().get(1));
        }

        @Test
        void cancelPendingStop() {
            stopMarket(1, Side.BUY, 105, 5);
            engine.cancel(1);
            assertEquals(new Cancelled(1, 5, CancelReason.USER_REQUESTED), events.last());
            assertEquals(0, engine.pendingStopCount());
            assertFalse(engine.isActive(1));
        }

        @Test
        void stopsCanCascade() {
            sell(1, 101, 1);
            sell(2, 102, 1);
            sell(3, 103, 1);
            stopMarket(10, Side.BUY, 101, 1);
            stopMarket(11, Side.BUY, 102, 1);
            buy(4, 101, 1);
            assertEquals(List.of(new StopTriggered(10), new StopTriggered(11)), events.ofType(StopTriggered.class));
            assertEquals(103, engine.lastTradePrice());
        }

        @Test
        void triggeredStopMarketWithNoLiquidityIsCancelled() {
            sell(1, 100, 1);
            stopMarket(2, Side.BUY, 100, 5);
            buy(3, 100, 1);
            assertEquals(new Cancelled(2, 5, CancelReason.NO_LIQUIDITY), events.last());
        }

        @Test
        void modifyingPendingStopIsRejected() {
            stopMarket(1, Side.BUY, 105, 5);
            engine.modify(1, 106, 5);
            assertEquals(new Rejected(1, RejectReason.NOT_MODIFIABLE), events.last());
        }

        @Test
        void lowerBuyStopsFireFirst() {
            sell(1, 100, 1);
            sell(2, 120, 10);
            stopMarket(10, Side.BUY, 100, 1);
            stopMarket(11, Side.BUY, 90, 1);
            buy(3, 100, 1);
            assertEquals(List.of(new StopTriggered(11), new StopTriggered(10)), events.ofType(StopTriggered.class));
        }
    }

    @Nested
    @DisplayName("Cancel")
    class Cancel {

        @Test
        void removesRestingOrder() {
            buy(1, 100, 10);
            engine.cancel(1);
            assertEquals(new Cancelled(1, 10, CancelReason.USER_REQUESTED), events.last());
            assertEquals(NO_PRICE, engine.bestBid());
            assertEquals(0, engine.volumeAt(Side.BUY, 100));
        }

        @Test
        void unknownOrderIsRejected() {
            engine.cancel(42);
            assertEquals(new Rejected(42, RejectReason.UNKNOWN_ORDER), events.last());
        }

        @Test
        void secondCancelIsRejected() {
            buy(1, 100, 10);
            engine.cancel(1);
            engine.cancel(1);
            assertEquals(new Rejected(1, RejectReason.UNKNOWN_ORDER), events.last());
        }

        @Test
        void filledOrderCannotBeCancelled() {
            sell(1, 100, 10);
            buy(2, 100, 10);
            engine.cancel(1);
            assertEquals(new Rejected(1, RejectReason.UNKNOWN_ORDER), events.last());
        }

        @Test
        void cancelReportsOnlyUnfilledQuantity() {
            sell(1, 100, 10);
            buy(2, 100, 3);
            engine.cancel(1);
            assertEquals(new Cancelled(1, 7, CancelReason.USER_REQUESTED), events.last());
        }

        @Test
        void cancellingMiddleOfQueueKeepsOthersInOrder() {
            sell(1, 100, 1);
            sell(2, 100, 1);
            sell(3, 100, 1);
            engine.cancel(2);
            buy(4, 100, 2);
            assertEquals(List.of(1L, 3L), events.trades().stream().map(RecordingListener.Trade::makerOrderId).toList());
        }

        @Test
        void cancellingHeadAndTailOfQueue() {
            buy(1, 100, 1);
            buy(2, 100, 1);
            buy(3, 100, 1);
            engine.cancel(1);
            engine.cancel(3);
            assertEquals(List.of(new OrderView(2, 1, 100, 1)), engine.restingOrders(Side.BUY));
        }

        @Test
        void cancellingLastOrderAtBestMovesBestPrice() {
            buy(1, 100, 1);
            buy(2, 97, 1);
            engine.cancel(1);
            assertEquals(97, engine.bestBid());
            engine.cancel(2);
            assertEquals(NO_PRICE, engine.bestBid());
        }

        @Test
        void cancellingNonBestLevelLeavesBestAlone() {
            sell(1, 100, 1);
            sell(2, 105, 1);
            engine.cancel(2);
            assertEquals(100, engine.bestAsk());
        }
    }

    @Nested
    @DisplayName("Modify")
    class Modify {

        @Test
        void reducingQuantityKeepsPriority() {
            sell(1, 100, 10);
            sell(2, 100, 10);
            engine.modify(1, 100, 4);
            buy(3, 100, 4);
            assertEquals(List.of(trade(3, 1, Side.BUY, 100, 4)), events.trades());
            assertEquals(10, engine.volumeAt(Side.SELL, 100));
        }

        @Test
        void increasingQuantityLosesPriority() {
            sell(1, 100, 10);
            sell(2, 100, 10);
            engine.modify(1, 100, 11);
            buy(3, 100, 1);
            assertEquals(2, events.trades().get(0).makerOrderId());
        }

        @Test
        void changingPriceLosesPriority() {
            sell(1, 101, 5);
            sell(2, 100, 5);
            engine.modify(1, 100, 5);
            buy(3, 100, 5);
            assertEquals(2, events.trades().get(0).makerOrderId());
        }

        @Test
        void modifyToCrossingPriceTradesImmediately() {
            buy(1, 95, 5);
            sell(2, 100, 5);
            engine.modify(1, 100, 5);
            assertEquals(new Modified(1, 100, 5), events.events.get(events.events.size() - 2));
            assertEquals(trade(1, 2, Side.BUY, 100, 5), events.last());
            assertEquals(0, engine.restingOrderCount());
        }

        @Test
        void unknownOrderIsRejected() {
            engine.modify(9, 100, 5);
            assertEquals(new Rejected(9, RejectReason.UNKNOWN_ORDER), events.last());
        }

        @ParameterizedTest
        @ValueSource(longs = {0, -1})
        void nonPositiveQuantityIsRejected(long quantity) {
            buy(1, 100, 5);
            engine.modify(1, 100, quantity);
            assertEquals(new Rejected(1, RejectReason.INVALID_QUANTITY), events.last());
            assertEquals(5, engine.volumeAt(Side.BUY, 100));
        }

        @ParameterizedTest
        @ValueSource(longs = {0, 1_001})
        void priceOutsideBandIsRejected(long price) {
            buy(1, 100, 5);
            engine.modify(1, price, 5);
            assertEquals(new Rejected(1, RejectReason.PRICE_OUT_OF_BAND), events.last());
            assertEquals(100, engine.bestBid());
        }

        @Test
        void levelVolumesFollowPriceMove() {
            buy(1, 100, 5);
            buy(2, 100, 3);
            engine.modify(1, 99, 6);
            assertEquals(3, engine.volumeAt(Side.BUY, 100));
            assertEquals(6, engine.volumeAt(Side.BUY, 99));
            assertEquals(100, engine.bestBid());
        }

        @Test
        void modifiedOrderCanStillBeCancelled() {
            buy(1, 100, 5);
            engine.modify(1, 98, 2);
            engine.cancel(1);
            assertEquals(new Cancelled(1, 2, CancelReason.USER_REQUESTED), events.last());
            assertEquals(0, engine.restingOrderCount());
        }
    }

    @Nested
    @DisplayName("Book state")
    class BookState {

        @Test
        void emptyBookHasNoPrices() {
            assertEquals(NO_PRICE, engine.bestBid());
            assertEquals(NO_PRICE, engine.bestAsk());
            assertEquals(NO_PRICE, engine.lastTradePrice());
        }

        @Test
        void depthIsBestFirstForBids() {
            buy(1, 98, 1);
            buy(2, 100, 2);
            buy(3, 99, 3);
            buy(4, 100, 4);
            assertEquals(List.of(new LevelView(100, 6, 2), new LevelView(99, 3, 1), new LevelView(98, 1, 1)),
                    engine.depth(Side.BUY, 10));
        }

        @Test
        void depthIsBestFirstForAsks() {
            sell(1, 103, 1);
            sell(2, 101, 2);
            assertEquals(List.of(new LevelView(101, 2, 1), new LevelView(103, 1, 1)), engine.depth(Side.SELL, 10));
        }

        @ParameterizedTest
        @ValueSource(ints = {0, 1, 3})
        void depthIsLimitedToRequestedLevels(int maxLevels) {
            for (int i = 0; i < 5; i++) {
                buy(i + 1, 100 - i, 1);
            }
            assertEquals(maxLevels, engine.depth(Side.BUY, maxLevels).size());
        }

        @Test
        void bestPriceRecoversAcrossLargeGap() {
            sell(1, 2, 1);
            sell(2, 999, 1);
            buy(3, 2, 1);
            assertEquals(999, engine.bestAsk());
        }

        @Test
        void lastTradePriceFollowsLatestExecution() {
            sell(1, 100, 1);
            sell(2, 103, 1);
            buy(3, 100, 1);
            assertEquals(100, engine.lastTradePrice());
            buy(4, 103, 1);
            assertEquals(103, engine.lastTradePrice());
        }

        @Test
        void queriesOutsideBandReturnZero() {
            assertEquals(0, engine.volumeAt(Side.BUY, 5_000));
            assertEquals(0, engine.ordersAt(Side.SELL, -1));
        }
    }

    @Nested
    @DisplayName("Order pool")
    class Pool {

        @Test
        void ordersAreRecycledSoPoolNeverRunsOut() {
            MatchingEngine small = new MatchingEngine("SMALL", new EngineConfig(1, 100, 2), events);
            for (int i = 0; i < 10_000; i++) {
                small.submit(2L * i, 1, Side.SELL, OrderType.LIMIT, TimeInForce.GTC, 50, 0, 1);
                small.submit(2L * i + 1, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 50, 0, 1);
            }
            assertTrue(events.ofType(Rejected.class).isEmpty());
            assertEquals(2, small.availableOrderCapacity());
        }

        @Test
        void exhaustedPoolRejectsNewOrders() {
            MatchingEngine small = new MatchingEngine("SMALL", new EngineConfig(1, 100, 2), events);
            small.submit(1, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 10, 0, 1);
            small.submit(2, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 11, 0, 1);
            small.submit(3, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 12, 0, 1);
            assertEquals(new Rejected(3, RejectReason.POOL_EXHAUSTED), events.last());
            assertEquals(11, small.bestBid());
        }

        @Test
        void cancelReturnsOrderToPool() {
            int before = engine.availableOrderCapacity();
            buy(1, 100, 1);
            assertEquals(before - 1, engine.availableOrderCapacity());
            engine.cancel(1);
            assertEquals(before, engine.availableOrderCapacity());
        }

        @Test
        void rejectedFokReturnsOrderToPool() {
            int before = engine.availableOrderCapacity();
            limit(1, Side.BUY, TimeInForce.FOK, 100, 1);
            assertEquals(before, engine.availableOrderCapacity());
        }
    }
}
