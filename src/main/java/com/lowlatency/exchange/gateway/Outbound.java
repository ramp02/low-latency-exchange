package com.lowlatency.exchange.gateway;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.util.AttributeKey;
import io.netty.util.internal.PlatformDependent;

import java.util.Queue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Sends messages from the matching thread to a client connection, batching the hand-off and the
 * flush.
 *
 * <p>The first version called {@code writeAndFlush} for every message. That is one task handed to
 * the connection's I/O thread and one socket write system call per message, and the latency
 * benchmark showed it capping a single client at a few thousand messages a second: at 50,000 orders
 * a second the responses fell further and further behind.
 *
 * <p>Now the matching thread only puts the message on a lock-free queue for that connection, and
 * schedules a drain task if one is not already waiting. The drain task, on the I/O thread, writes
 * everything queued and flushes once. Under light load that is still one flush per message, so no
 * latency is added; under heavy load one task and one system call carry many messages, so the cost
 * per message falls exactly when it matters.
 *
 * <p>No message can be stranded: the drain task clears the pending flag before it empties the queue,
 * so a message added after the queue was emptied always sees the flag clear and schedules a new
 * task. (A simpler idea, cross-thread {@code write} plus one shared flush task, is wrong: a write
 * queued after the flush task was scheduled runs after it and is never flushed.)
 */
final class Outbound {
    private static final AttributeKey<Drain> DRAIN = AttributeKey.valueOf("lowlatency.outbound");

    private Outbound() {
    }

    static void send(Channel ch, ByteBuf message) {
        Drain drain = ch.attr(DRAIN).get();
        if (drain == null) {
            Drain created = new Drain(ch);
            drain = ch.attr(DRAIN).setIfAbsent(created);
            if (drain == null) {
                drain = created;
            }
        }
        drain.queue.offer(message);
        if (drain.pending.compareAndSet(false, true)) {
            ch.eventLoop().execute(drain);
        }
    }

    private static final class Drain implements Runnable {
        final Queue<ByteBuf> queue = PlatformDependent.newMpscQueue();
        final AtomicBoolean pending = new AtomicBoolean();
        private final Channel channel;

        Drain(Channel channel) {
            this.channel = channel;
        }

        @Override
        public void run() {
            pending.set(false);
            ByteBuf message;
            boolean wrote = false;
            while ((message = queue.poll()) != null) {
                channel.write(message, channel.voidPromise()); // a closed channel releases the buffer
                wrote = true;
            }
            if (wrote) {
                channel.flush();
            }
        }
    }
}
