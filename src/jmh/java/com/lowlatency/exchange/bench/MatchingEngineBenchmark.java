package com.lowlatency.exchange.bench;

import com.lowlatency.exchange.core.CancelReason;
import com.lowlatency.exchange.core.EngineConfig;
import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.core.MatchingEngine;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.RejectReason;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.util.concurrent.TimeUnit;

/**
 * Raw matching engine speed: one engine call per benchmark invocation, on a book kept in a steady
 * state by {@link OrderFlow} (passive orders, aggressive orders that trade, cancels).
 *
 * <pre>
 *   java -jar target/benchmarks.jar MatchingEngineBenchmark -prof gc
 * </pre>
 * {@code -prof gc} reports {@code gc.alloc.rate.norm}: bytes allocated per operation, which should be ~0.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 2, jvmArgsAppend = {"-Xms1g", "-Xmx1g"})
public class MatchingEngineBenchmark {

    /** Share of new orders that cross the spread and trade. */
    @Param({"15", "50"})
    public int aggressivePercent;

    private MatchingEngine engine;
    private OrderFlow flow;
    private final CountingListener events = new CountingListener();

    @Setup(Level.Trial)
    public void setUp() {
        engine = new MatchingEngine("BENCH", new EngineConfig(1, 20_000, 16_384), events);
        flow = new OrderFlow(42, 4_096, aggressivePercent);
        for (int i = 0; i < 100_000; i++) {  // fill the book to its steady state before measuring
            step();
        }
    }

    @Benchmark
    public long mixedOrderFlow() {
        step();
        return events.trades;
    }

    private void step() {
        OrderFlow f = flow;
        f.next();
        switch (f.kind) {
            case PASSIVE -> engine.submit(f.orderId, 1, f.side, OrderType.LIMIT, TimeInForce.GTC, f.price, 0, f.quantity);
            case AGGRESSIVE -> engine.submit(f.orderId, 2, f.side, OrderType.LIMIT, TimeInForce.IOC, f.price, 0, f.quantity);
            case CANCEL -> engine.cancel(f.orderId);
        }
    }

    /** Counts events so the engine's output is consumed and cannot be optimised away. */
    static final class CountingListener implements ExecutionListener {
        long accepted;
        long trades;
        long cancelled;
        long rejected;

        @Override
        public void onAccepted(long orderId, long clientId, Side side, OrderType type, long price, long quantity) {
            accepted++;
        }

        @Override
        public void onTrade(long tradeId, long takerOrderId, long makerOrderId, Side takerSide, long price, long quantity) {
            trades++;
        }

        @Override
        public void onCancelled(long orderId, long remainingQuantity, CancelReason reason) {
            cancelled++;
        }

        @Override
        public void onRejected(long orderId, RejectReason reason) {
            rejected++;
        }
    }
}
