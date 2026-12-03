package com.lowlatency.exchange.core;

/**
 * All orders resting at one price on one side, kept in arrival order (FIFO).
 * Levels are pre-allocated for every price in the band, so adding a new price never allocates.
 */
final class PriceLevel {
    final long price;
    /** Position of this level in its {@link BookSide}'s array. */
    final int index;

    Order head;
    Order tail;
    long totalQuantity;
    int orderCount;

    PriceLevel(long price, int index) {
        this.price = price;
        this.index = index;
    }

    boolean isEmpty() {
        return head == null;
    }

    /** Adds an order to the back of the queue. O(1). */
    void append(Order order) {
        order.level = this;
        order.prev = tail;
        order.next = null;
        if (tail == null) {
            head = order;
        } else {
            tail.next = order;
        }
        tail = order;
        totalQuantity += order.remaining;
        orderCount++;
    }

    /** Unlinks an order from anywhere in the queue. O(1). */
    void remove(Order order) {
        if (order.prev != null) {
            order.prev.next = order.next;
        } else {
            head = order.next;
        }
        if (order.next != null) {
            order.next.prev = order.prev;
        } else {
            tail = order.prev;
        }
        totalQuantity -= order.remaining;
        orderCount--;
        order.prev = null;
        order.next = null;
        order.level = null;
    }
}
