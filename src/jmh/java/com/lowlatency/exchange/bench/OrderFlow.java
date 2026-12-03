package com.lowlatency.exchange.bench;

import com.lowlatency.exchange.core.Side;

import java.util.SplittableRandom;

/**
 * A realistic, endless stream of order operations that keeps the book in a steady state, so a
 * benchmark can run for any length of time without the book growing or the order pool running out.
 *
 * <ul>
 *   <li>Passive limit orders 1 to 10 ticks either side of the mid: they rest and build depth.</li>
 *   <li>Aggressive IOC orders that cross the spread by up to 3 ticks: they trade, often against
 *       several resting orders, and sweep price levels.</li>
 *   <li>Cancels: once {@code maxResting} passive orders have been placed, every new one is matched by
 *       a cancel of the oldest. If that order has already been filled, the cancel is rejected as
 *       unknown, which is also realistic (cancels racing fills happen constantly on real exchanges).</li>
 * </ul>
 *
 * Random numbers are pre-generated so the generator itself costs almost nothing and allocates nothing.
 */
public final class OrderFlow {
    public enum Kind { PASSIVE, AGGRESSIVE, CANCEL }

    public static final long MID = 10_000;

    private static final int RANDOM_SIZE = 1 << 20;

    private final int[] random = new int[RANDOM_SIZE];
    private final long[] resting;
    private final int aggressivePercent;
    private int head;
    private int count;
    private int cursor;
    private long nextOrderId = 1;

    // the current operation, read after next()
    public Kind kind;
    public long orderId;
    public Side side;
    public long price;
    public long quantity;

    public OrderFlow(long seed, int maxResting, int aggressivePercent) {
        SplittableRandom rng = new SplittableRandom(seed);
        for (int i = 0; i < RANDOM_SIZE; i++) {
            random[i] = rng.nextInt() & Integer.MAX_VALUE;
        }
        this.resting = new long[maxResting];
        this.aggressivePercent = aggressivePercent;
    }

    /** Defaults: up to 4,096 resting orders, 15% of new orders aggressive. */
    public OrderFlow(long seed) {
        this(seed, 4_096, 15);
    }

    /** Advances to the next operation. */
    public void next() {
        if (count == resting.length) {
            kind = Kind.CANCEL;
            orderId = resting[head];
            head = (head + 1) % resting.length;
            count--;
            return;
        }
        int r = random[cursor++ & (RANDOM_SIZE - 1)];
        side = (r & 1) == 0 ? Side.BUY : Side.SELL;
        orderId = nextOrderId++;
        if (r % 100 < aggressivePercent) {
            kind = Kind.AGGRESSIVE;
            long cross = 1 + (r >>> 8) % 3;
            price = side == Side.BUY ? MID + cross : MID - cross;
            quantity = 1 + (r >>> 12) % 200;
        } else {
            kind = Kind.PASSIVE;
            long away = 1 + (r >>> 8) % 10;
            price = side == Side.BUY ? MID - away : MID + away;
            quantity = 1 + (r >>> 12) % 100;
            resting[(head + count) % resting.length] = orderId;
            count++;
        }
    }

    /** Highest order ID handed out so far. */
    public long lastOrderId() {
        return nextOrderId - 1;
    }
}
