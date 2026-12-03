package com.lowlatency.exchange.marketdata;

import com.lowlatency.exchange.core.Side;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MarketDataStateTest {

    final MarketDataState state = new MarketDataState(List.of("AAA", "BBB"), 2, 1_000, 3);

    @Test
    void symbolsMessageListsEverySymbol() {
        assertEquals("{\"type\":\"symbols\",\"decimals\":2,\"candleMillis\":1000,\"symbols\":"
                + "[{\"id\":0,\"name\":\"AAA\"},{\"id\":1,\"name\":\"BBB\"}]}", state.symbolsJson());
    }

    @Test
    void bookJsonHasBestLevelsFirst() {
        state.applyBook(0, new long[]{100, 99}, new long[]{5, 7}, 2, new long[]{101}, new long[]{3}, 1);
        assertEquals("{\"type\":\"book\",\"symbol\":0,\"bids\":[[100,5],[99,7]],\"asks\":[[101,3]]}", state.bookJson(0));
        assertEquals("{\"type\":\"book\",\"symbol\":1,\"bids\":[],\"asks\":[]}", state.bookJson(1));
    }

    @Test
    void statsTrackOpenHighLowLastVolumeAndVwap() {
        state.applyTrade(0, 0, 1, Side.BUY, 100, 10);
        state.applyTrade(0, 10, 2, Side.SELL, 90, 10);
        state.applyTrade(0, 20, 3, Side.BUY, 110, 20);
        assertEquals("{\"type\":\"stats\",\"symbol\":0,\"trades\":3,\"volume\":40,\"last\":110,\"open\":100,"
                + "\"high\":110,\"low\":90,\"vwap\":102.5}", state.statsJson(0));
        assertEquals("{\"type\":\"stats\",\"symbol\":1,\"trades\":0,\"volume\":0}", state.statsJson(1));
    }

    @Test
    void tradesAreBucketedIntoCandles() {
        state.applyTrade(0, 1_000, 1, Side.BUY, 100, 1);
        state.applyTrade(0, 1_500, 2, Side.BUY, 105, 2);
        state.applyTrade(0, 1_999, 3, Side.SELL, 98, 3);
        state.applyTrade(0, 2_000, 4, Side.SELL, 99, 4);

        String candles = messageOfType(state.drainUpdates(), "candles");
        assertEquals("{\"type\":\"candles\",\"symbol\":0,\"candles\":["
                + "{\"t\":1000,\"o\":100,\"h\":105,\"l\":98,\"c\":98,\"v\":6},"
                + "{\"t\":2000,\"o\":99,\"h\":99,\"l\":99,\"c\":99,\"v\":4}]}", candles);
    }

    @Test
    void onlyTheNewestCandlesAreKept() {
        for (int i = 0; i < 5; i++) {
            state.applyTrade(0, i * 1_000L, i + 1, Side.BUY, 100 + i, 1);
        }
        String snapshot = messageOfType(state.snapshotMessages(), "candles");
        assertFalse(snapshot.contains("\"t\":1000,"));
        assertTrue(snapshot.contains("\"t\":2000,") && snapshot.contains("\"t\":4000,"));
    }

    @Test
    void candleUpdatesOnlyResendWhatChanged() {
        state.applyTrade(0, 1_000, 1, Side.BUY, 100, 1);
        state.drainUpdates();
        state.applyTrade(0, 2_000, 2, Side.BUY, 101, 1);
        String candles = messageOfType(state.drainUpdates(), "candles");
        assertEquals("{\"type\":\"candles\",\"symbol\":0,\"candles\":[{\"t\":2000,\"o\":101,\"h\":101,\"l\":101,\"c\":101,\"v\":1}]}",
                candles);
    }

    @Test
    void aClockSteppingBackwardsDoesNotReorderCandles() {
        state.applyTrade(0, 5_000, 1, Side.BUY, 100, 1);
        state.applyTrade(0, 3_000, 2, Side.BUY, 90, 1);
        String candles = messageOfType(state.drainUpdates(), "candles");
        assertEquals("{\"type\":\"candles\",\"symbol\":0,\"candles\":[{\"t\":5000,\"o\":100,\"h\":100,\"l\":90,\"c\":90,\"v\":2}]}",
                candles);
    }

    @Test
    void drainReturnsEachChangeOnceAndNewestTradeFirst() {
        state.applyBook(1, new long[]{50}, new long[]{1}, 1, new long[0], new long[0], 0);
        state.applyTrade(1, 0, 7, Side.BUY, 50, 1);
        state.applyTrade(1, 0, 8, Side.SELL, 49, 2);

        List<String> first = state.drainUpdates();
        assertEquals(4, first.size()); // book, trades, candles, stats
        String trades = messageOfType(first, "trades");
        assertTrue(trades.indexOf("\"id\":8") < trades.indexOf("\"id\":7"), trades);
        assertTrue(trades.contains("\"side\":\"SELL\""));

        assertTrue(state.drainUpdates().isEmpty());
    }

    @Test
    void tapeKeepsTheLatestFiftyTrades() {
        for (int i = 1; i <= 60; i++) {
            state.applyTrade(0, i, i, Side.BUY, 100, 1);
        }
        String tape = messageOfType(state.snapshotMessages(), "trades");
        assertTrue(tape.contains("\"id\":60,") && tape.contains("\"id\":11,"));
        assertFalse(tape.contains("\"id\":10,"));
        assertEquals(MarketDataState.TAPE_SIZE, tape.split("\"id\":").length - 1);
    }

    @Test
    void snapshotCoversEverySymbol() {
        List<String> snapshot = state.snapshotMessages();
        assertEquals(1 + 2 * 4, snapshot.size());
        assertTrue(snapshot.get(0).startsWith("{\"type\":\"symbols\""));
    }

    static String messageOfType(List<String> messages, String type) {
        String prefix = "{\"type\":\"" + type + "\"";
        return messages.stream().filter(m -> m.startsWith(prefix)).findFirst()
                .orElseThrow(() -> new AssertionError("no " + type + " message in " + messages));
    }
}
