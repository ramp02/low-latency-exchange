package com.lowlatency.exchange.core;

/**
 * A fixed-size pool of {@link Order} objects, all created up front. Taking and returning orders
 * never allocates, so the matching hot path creates no garbage and never triggers a GC pause.
 */
final class OrderPool {
    private final Order[] free;
    private int size;

    OrderPool(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive: " + capacity);
        }
        free = new Order[capacity];
        for (int i = 0; i < capacity; i++) {
            free[i] = new Order();
        }
        size = capacity;
    }

    /** Returns a free order, or null if the pool is exhausted. */
    Order acquire() {
        return size == 0 ? null : free[--size];
    }

    void release(Order order) {
        order.reset();
        free[size++] = order;
    }

    int available() {
        return size;
    }
}
