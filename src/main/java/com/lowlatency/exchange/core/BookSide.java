package com.lowlatency.exchange.core;

import java.util.BitSet;

/**
 * One side (bids or asks) of an order book.
 *
 * <p>Prices are integers (ticks) inside a fixed band, so each price maps directly to an array
 * slot: finding a level is a single array index, with no tree or hash lookup. A {@link BitSet}
 * marks which levels hold orders; when the best level empties, the next best is found by scanning
 * that bitset a 64-bit word at a time, starting from the old best price.
 */
final class BookSide {
    private static final int NONE = -1;

    final Side side;
    private final long minPrice;
    private final PriceLevel[] levels;
    private final BitSet occupied;
    private int bestIndex = NONE;
    private int orderCount;

    BookSide(Side side, long minPrice, long maxPrice) {
        this.side = side;
        this.minPrice = minPrice;
        int size = Math.toIntExact(maxPrice - minPrice + 1);
        this.levels = new PriceLevel[size];
        for (int i = 0; i < size; i++) {
            levels[i] = new PriceLevel(minPrice + i, i);
        }
        this.occupied = new BitSet(size);
    }

    PriceLevel levelAt(long price) {
        return levels[(int) (price - minPrice)];
    }

    void add(Order order) {
        PriceLevel level = levelAt(order.price);
        if (level.isEmpty()) {
            occupied.set(level.index);
            if (bestIndex == NONE || isBetter(level.index, bestIndex)) {
                bestIndex = level.index;
            }
        }
        level.append(order);
        orderCount++;
    }

    void remove(Order order) {
        PriceLevel level = order.level;
        level.remove(order);
        orderCount--;
        if (level.isEmpty()) {
            occupied.clear(level.index);
            if (level.index == bestIndex) {
                bestIndex = worseNeighbour(level.index);
            }
        }
    }

    /** The best price level (highest bid or lowest ask), or null if this side is empty. */
    PriceLevel best() {
        return bestIndex == NONE ? null : levels[bestIndex];
    }

    /** The next occupied level after {@code level} in priority order, or null if there is none. */
    PriceLevel nextLevel(PriceLevel level) {
        int index = worseNeighbour(level.index);
        return index == NONE ? null : levels[index];
    }

    int orderCount() {
        return orderCount;
    }

    private boolean isBetter(int a, int b) {
        return side == Side.BUY ? a > b : a < b;
    }

    private int worseNeighbour(int index) {
        return side == Side.BUY ? occupied.previousSetBit(index - 1) : occupied.nextSetBit(index + 1);
    }
}
