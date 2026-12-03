package com.lowlatency.exchange.core;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Randomised differential testing: thousands of random requests go through both the fast engine
 * and the naive {@link ReferenceOrderBook}. Every trade, and the best prices after every step, must
 * match exactly, as must the whole book at the end. Each seed is reproducible, so a failure can be
 * replayed and debugged.
 */
class ReferenceModelTest {
    private static final int STEPS = 2_000;

    static LongStream seeds() {
        return LongStream.rangeClosed(1, 200);
    }

    static LongStream selfTradeSeeds() {
        return LongStream.rangeClosed(1_001, 1_100);
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void engineMatchesReferenceModel(long seed) {
        run(seed, false, 1);
    }

    /** Three clients trading against each other with self-trade prevention on. */
    @ParameterizedTest(name = "seed {0}")
    @MethodSource("selfTradeSeeds")
    void engineMatchesReferenceModelWithSelfTradePrevention(long seed) {
        run(seed, true, 3);
    }

    private static void run(long seed, boolean selfTradePrevention, int clients) {
        Random random = new Random(seed);
        List<ReferenceOrderBook.Fill> engineFills = new ArrayList<>();
        ExecutionListener listener = new ExecutionListener() {
            @Override
            public void onTrade(long tradeId, long taker, long maker, Side takerSide, long price, long quantity) {
                engineFills.add(new ReferenceOrderBook.Fill(taker, maker, price, quantity));
            }
        };
        MatchingEngine engine = new MatchingEngine("FUZZ",
                new EngineConfig(1, 1_000, 100_000, selfTradePrevention), listener);
        ReferenceOrderBook reference = new ReferenceOrderBook(selfTradePrevention);
        long nextId = 1;

        for (int step = 0; step < STEPS; step++) {
            int action = random.nextInt(100);
            long client = 1 + random.nextInt(clients);
            if (action < 60) {
                Side side = random.nextBoolean() ? Side.BUY : Side.SELL;
                long price = 95 + random.nextInt(11);
                long quantity = 1 + random.nextInt(20);
                TimeInForce tif = pickTif(random);
                long id = nextId++;
                engine.submit(id, client, side, OrderType.LIMIT, tif, price, 0, quantity);
                reference.submit(id, client, side, false, tif, price, quantity);
            } else if (action < 70) {
                Side side = random.nextBoolean() ? Side.BUY : Side.SELL;
                long quantity = 1 + random.nextInt(30);
                TimeInForce tif = random.nextInt(4) == 0 ? TimeInForce.FOK : TimeInForce.IOC;
                long id = nextId++;
                engine.submit(id, client, side, OrderType.MARKET, tif, 0, 0, quantity);
                reference.submit(id, client, side, true, tif, 0, quantity);
            } else if (action < 85) {
                long id = 1 + random.nextInt((int) nextId);
                engine.cancel(id);
                reference.cancel(id);
            } else {
                long id = 1 + random.nextInt((int) nextId);
                long price = 95 + random.nextInt(11);
                long quantity = 1 + random.nextInt(20);
                engine.modify(id, price, quantity);
                reference.modify(id, price, quantity);
            }

            String where = "seed " + seed + ", step " + step;
            assertEquals(reference.fills, engineFills, where);
            assertEquals(reference.bestPrice(Side.BUY), engine.bestBid(), where);
            assertEquals(reference.bestPrice(Side.SELL), engine.bestAsk(), where);
        }

        assertEquals(reference.snapshot(Side.BUY), engine.restingOrders(Side.BUY));
        assertEquals(reference.snapshot(Side.SELL), engine.restingOrders(Side.SELL));
    }

    private static TimeInForce pickTif(Random random) {
        int r = random.nextInt(10);
        return r < 7 ? TimeInForce.GTC : r < 9 ? TimeInForce.IOC : TimeInForce.FOK;
    }
}
