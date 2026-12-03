package com.lowlatency.exchange.bench;

import com.lowlatency.exchange.core.CancelReason;
import com.lowlatency.exchange.core.EngineConfig;
import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.core.MatchingEngine;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.RejectReason;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;
import com.lowlatency.exchange.gateway.Gateway;
import com.lowlatency.exchange.gateway.SessionRegistry;
import com.lowlatency.exchange.gateway.client.GatewayClient;
import com.lowlatency.exchange.gateway.client.GatewayMessage;
import com.lowlatency.exchange.pipeline.Exchange;
import com.lowlatency.exchange.pipeline.ExchangeConfig;
import com.lowlatency.exchange.pipeline.Instrument;
import org.HdrHistogram.Histogram;

import java.io.IOException;
import java.io.PrintStream;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/**
 * Latency percentiles with HdrHistogram, measured the way trading systems are judged: the tail
 * (p99, p99.9, max), not the average.
 *
 * <pre>
 *  java -cp target/benchmarks.jar com.lowlatency.exchange.bench.LatencyHarness [engine] [throughput]
 *       [pipeline RATE...] [gateway RATE...]
 * </pre>
 *
 * <b>Coordinated omission.</b> The pipeline and gateway modes send at a fixed rate and measure each
 * order from the moment it was <i>scheduled</i> to be sent, not when the sender got round to it. If
 * the system stalls, every order that should have gone out during the stall is charged the wait.
 * Measuring from the actual send time instead would hide exactly the stalls that matter.
 *
 * <p>Histograms are written as .hgrm files (microseconds) to {@code -Dout=DIR} (default
 * target/latency) for plotting.
 *
 * <p>{@code -Dspin=true} runs the gateway mode with busy-spinning pipeline threads (the pipeline
 * modes always busy-spin); the default there is the blocking wait strategy.
 */
public final class LatencyHarness {
    private static final long MAX_TRACKABLE = TimeUnit.SECONDS.toNanos(30);
    private static final Path OUT = Path.of(System.getProperty("out", "target/latency"));
    private static final int SECONDS = Integer.getInteger("seconds", 10);
    private static final int WARMUP_SECONDS = Integer.getInteger("warmup", 5);

    private static final List<String> SUMMARY = new ArrayList<>();

    public static void main(String[] args) throws Exception {
        Files.createDirectories(OUT);
        List<String> a = args.length == 0
                ? List.of("engine", "throughput", "pipeline", "100000", "500000", "1000000", "gateway", "10000", "50000")
                : List.of(args);
        System.out.printf("Java %s, %s, %d logical CPUs%n", System.getProperty("java.version"),
                System.getProperty("os.name"), Runtime.getRuntime().availableProcessors());
        String mode = null;
        for (String arg : a) {
            if (arg.chars().allMatch(Character::isDigit)) {
                int rate = Integer.parseInt(arg);
                if ("pipeline".equals(mode)) {
                    pipeline(rate);
                } else if ("gateway".equals(mode)) {
                    gateway(rate);
                }
                continue;
            }
            mode = arg;
            if (mode.equals("engine")) {
                engine();
            } else if (mode.equals("throughput")) {
                throughput();
            }
        }
        System.out.println();
        System.out.println(String.format(Locale.ROOT, "%-28s %10s %8s %8s %8s %8s %9s %9s",
                "run (latency in us)", "samples", "p50", "p90", "p99", "p99.9", "p99.99", "max"));
        SUMMARY.forEach(System.out::println);
        Files.write(OUT.resolve("summary.txt"), SUMMARY);
    }

    // ------------------------------------------------------------------ engine only

    /** Every engine call timed individually on one thread, plus bytes allocated across the run. */
    static void engine() throws IOException {
        Counting events = new Counting();
        MatchingEngine engine = new MatchingEngine("BENCH", new EngineConfig(1, 20_000, 16_384), events);
        OrderFlow flow = new OrderFlow(7);
        for (int i = 0; i < 5_000_000; i++) {
            apply(engine, flow);
        }
        Histogram histogram = new Histogram(MAX_TRACKABLE, 3);
        int operations = 20_000_000;
        com.sun.management.ThreadMXBean threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        long allocatedBefore = threads.getCurrentThreadAllocatedBytes();
        long tradesBefore = events.trades;
        long start = System.nanoTime();
        for (int i = 0; i < operations; i++) {
            long t0 = System.nanoTime();
            apply(engine, flow);
            histogram.recordValue(System.nanoTime() - t0);
        }
        long elapsed = System.nanoTime() - start;
        long allocated = threads.getCurrentThreadAllocatedBytes() - allocatedBefore;

        // the same work again without timing each call, for a clean throughput figure
        long untimedStart = System.nanoTime();
        for (int i = 0; i < operations; i++) {
            apply(engine, flow);
        }
        double untimed = operations / ((System.nanoTime() - untimedStart) / 1e9);

        System.out.printf(Locale.ROOT, "%nengine: %,d operations (%,d trades), %,.0f ops/s untimed, "
                        + "%,.0f ops/s with per-call timing, %,d bytes allocated during the timed run%n",
                operations, events.trades - tradesBefore, untimed, operations / (elapsed / 1e9), allocated);
        report("engine, single call", histogram);
    }

    static void apply(MatchingEngine engine, OrderFlow f) {
        f.next();
        switch (f.kind) {
            case PASSIVE -> engine.submit(f.orderId, 1, f.side, OrderType.LIMIT, TimeInForce.GTC, f.price, 0, f.quantity);
            case AGGRESSIVE -> engine.submit(f.orderId, 2, f.side, OrderType.LIMIT, TimeInForce.IOC, f.price, 0, f.quantity);
            case CANCEL -> engine.cancel(f.orderId);
        }
    }

    // ------------------------------------------------------------------ full pipeline

    static ExchangeConfig config(Path dir, boolean busySpin) {
        EngineConfig engine = new EngineConfig(1, 20_000, 16_384);
        return new ExchangeConfig(List.of(new Instrument(0, "BENCH", engine)), dir, 256L << 20, false, 1 << 16, busySpin);
    }

    /** Pipeline capacity: submit as fast as one thread can, then wait until everything is matched. */
    static void throughput() throws IOException {
        Path dir = Files.createTempDirectory("bench-journal");
        int operations = 10_000_000;
        OrderFlow flow = new OrderFlow(11);
        Counting events = new Counting();
        Exchange exchange = new Exchange(config(dir, true), id -> events);
        exchange.start();
        long start = System.nanoTime();
        for (int i = 0; i < operations; i++) {
            submit(exchange, flow);
        }
        exchange.close(); // waits until the matching stage has processed every command
        double seconds = (System.nanoTime() - start) / 1e9;
        long journalBytes = directorySize(dir);
        System.out.printf(Locale.ROOT, "%nthroughput: %,d commands sequenced, journaled and matched in %.2f s = "
                        + "%,.0f commands/s (%,d trades, journal %,d MB)%n",
                operations, seconds, operations / seconds, events.trades, journalBytes >> 20);
        SUMMARY.add(String.format(Locale.ROOT, "%-28s %,.0f commands/s through sequencer + journal + risk + engine",
                "pipeline throughput", operations / seconds));
        deleteRecursively(dir);
    }

    static void submit(Exchange exchange, OrderFlow f) {
        f.next();
        switch (f.kind) {
            case PASSIVE -> exchange.submitOrder(0, f.orderId, 1, f.side, OrderType.LIMIT, TimeInForce.GTC, f.price, 0, f.quantity);
            case AGGRESSIVE -> exchange.submitOrder(0, f.orderId, 2, f.side, OrderType.LIMIT, TimeInForce.IOC, f.price, 0, f.quantity);
            case CANCEL -> exchange.cancel(0, f.orderId);
        }
    }

    /**
     * Ring buffer to matched, at a fixed rate: from the time an order was scheduled to be submitted
     * until the matching thread has finished with it (journaled, risk checked, matched).
     */
    static void pipeline(int rate) throws IOException {
        Path dir = Files.createTempDirectory("bench-journal");
        int total = rate * (WARMUP_SECONDS + SECONDS);
        LatencyRecorder recorder = new LatencyRecorder(total + 2);
        Exchange exchange = new Exchange(config(dir, true), id -> recorder);
        exchange.start();

        OrderFlow flow = new OrderFlow(13);
        long interval = 1_000_000_000L / rate;
        long start = System.nanoTime() + 1_000_000;
        recorder.measureFrom = start + TimeUnit.SECONDS.toNanos(WARMUP_SECONDS);
        for (int i = 0; i < total; i++) {
            long intended = start + i * interval;
            while (System.nanoTime() < intended) {
                Thread.onSpinWait();
            }
            flow.next();
            recorder.scheduled(flow, intended);
            switch (flow.kind) {
                case PASSIVE -> exchange.submitOrder(0, flow.orderId, 1, flow.side, OrderType.LIMIT, TimeInForce.GTC,
                        flow.price, 0, flow.quantity);
                case AGGRESSIVE -> exchange.submitOrder(0, flow.orderId, 2, flow.side, OrderType.LIMIT, TimeInForce.IOC,
                        flow.price, 0, flow.quantity);
                case CANCEL -> exchange.cancel(0, flow.orderId);
            }
        }
        exchange.close();
        report(String.format(Locale.ROOT, "pipeline @ %,d/s", rate), recorder.histogram);
        deleteRecursively(dir);
    }

    /** Runs on the matching thread: one latency sample per command, keyed by order ID. */
    static final class LatencyRecorder implements ExecutionListener {
        final Histogram histogram = new Histogram(MAX_TRACKABLE, 3);
        final long[] newScheduled;
        final long[] cancelScheduled;
        volatile long measureFrom;

        LatencyRecorder(int size) {
            newScheduled = new long[size];
            cancelScheduled = new long[size];
        }

        void scheduled(OrderFlow f, long intended) {
            if (f.kind == OrderFlow.Kind.CANCEL) {
                cancelScheduled[(int) f.orderId] = intended;
            } else {
                newScheduled[(int) f.orderId] = intended;
            }
        }

        private void record(long[] scheduled, long orderId) {
            long intended = scheduled[(int) orderId];
            if (intended >= measureFrom) {
                histogram.recordValue(Math.max(0, System.nanoTime() - intended));
            }
        }

        @Override
        public void onAccepted(long orderId, long clientId, Side side, OrderType type, long price, long quantity) {
            record(newScheduled, orderId);
        }

        @Override
        public void onRejected(long orderId, RejectReason reason) {
            record(reason == RejectReason.UNKNOWN_ORDER ? cancelScheduled : newScheduled, orderId);
        }

        @Override
        public void onCancelled(long orderId, long remainingQuantity, CancelReason reason) {
            if (reason == CancelReason.USER_REQUESTED) {
                record(cancelScheduled, orderId);
            }
        }
    }

    // ------------------------------------------------------------------ over TCP

    /**
     * Wire to wire over loopback TCP: a client sends at a fixed rate through the Netty gateway, and
     * latency runs from the scheduled send time until the client has read the exchange's response.
     */
    static void gateway(int rate) throws Exception {
        Path dir = Files.createTempDirectory("bench-journal");
        SessionRegistry sessions = new SessionRegistry();
        Exchange exchange = new Exchange(config(dir, Boolean.parseBoolean(System.getProperty("spin", "false"))), Gateway.routers(sessions));
        exchange.start();
        Gateway gateway = new Gateway(exchange, sessions, 0, 1);
        gateway.start();

        int total = rate * (WARMUP_SECONDS + SECONDS);
        long[] newScheduled = new long[total + 2];
        long[] cancelScheduled = new long[total + 2];
        Histogram histogram = new Histogram(MAX_TRACKABLE, 3);
        long interval = 1_000_000_000L / rate;
        long start = System.nanoTime() + 50_000_000;
        long measureFrom = start + TimeUnit.SECONDS.toNanos(WARMUP_SECONDS);
        AtomicBoolean done = new AtomicBoolean();
        AtomicLong lastMessageAt = new AtomicLong(System.nanoTime());

        try (GatewayClient client = new GatewayClient("localhost", gateway.port())) {
            client.logon(1);
            client.read(); // logon ack
            Thread reader = new Thread(() -> {
                try {
                    while (!done.get()) {
                        GatewayMessage m = client.read(java.time.Duration.ofMillis(200));
                        long now = System.nanoTime();
                        if (m != null) {
                            lastMessageAt.lazySet(now);
                        }
                        long intended = switch (m) {
                            case null -> 0;
                            case GatewayMessage.Accepted a -> newScheduled[(int) a.clientOrderId()];
                            case GatewayMessage.Rejected r -> r.reason() == RejectReason.UNKNOWN_ORDER
                                    ? cancelScheduled[(int) r.clientOrderId()] : newScheduled[(int) r.clientOrderId()];
                            case GatewayMessage.Cancelled c -> c.reason() == CancelReason.USER_REQUESTED
                                    ? cancelScheduled[(int) c.clientOrderId()] : 0;
                            default -> 0;
                        };
                        if (intended >= measureFrom) {
                            histogram.recordValue(Math.max(0, now - intended));
                        }
                    }
                } catch (IOException e) {
                    if (!done.get()) {
                        e.printStackTrace();
                    }
                }
            }, "latency-reader");
            reader.start();

            // Like a real client that has fallen behind, send every order that is already due in one
            // write. Without this the client's own one-system-call-per-order limit (about 55,000 a
            // second on this machine) would be measured instead of the exchange.
            client.setAutoFlush(false);
            OrderFlow flow = new OrderFlow(17);
            int i = 0;
            while (i < total) {
                long now;
                while ((now = System.nanoTime()) < start + (long) i * interval) {
                    Thread.onSpinWait();
                }
                do {
                    long intended = start + (long) i * interval;
                    flow.next();
                    switch (flow.kind) {
                        case PASSIVE, AGGRESSIVE -> {
                            newScheduled[(int) flow.orderId] = intended;
                            client.newOrder(flow.orderId, 0, flow.side, OrderType.LIMIT,
                                    flow.kind == OrderFlow.Kind.PASSIVE ? TimeInForce.GTC : TimeInForce.IOC,
                                    flow.price, 0, flow.quantity);
                        }
                        case CANCEL -> {
                            cancelScheduled[(int) flow.orderId] = intended;
                            client.cancel(flow.orderId, 0);
                        }
                    }
                    i++;
                } while (i < total && start + (long) i * interval <= now);
                client.flush();
            }
            long senderLagMicros = (System.nanoTime() - (start + (long) (total - 1) * interval)) / 1_000;
            System.err.printf(Locale.ROOT, "  sender finished %,d us behind schedule%n", senderLagMicros);
            // Wait for the exchange to finish answering: when it is overloaded it can be seconds behind,
            // and stopping early would silently drop exactly the slowest responses.
            long giveUpAt = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
            while (System.nanoTime() - lastMessageAt.get() < TimeUnit.SECONDS.toNanos(1) && System.nanoTime() < giveUpAt) {
                Thread.sleep(50);
            }
            done.set(true);
            reader.join();
        } finally {
            gateway.close();
            exchange.close();
            deleteRecursively(dir);
        }
        report(String.format(Locale.ROOT, "TCP round trip @ %,d/s", rate), histogram);
    }

    // ------------------------------------------------------------------ output

    static void report(String name, Histogram h) throws IOException {
        SUMMARY.add(String.format(Locale.ROOT, "%-28s %,10d %8.2f %8.2f %8.2f %8.2f %9.2f %9.2f", name,
                h.getTotalCount(), us(h, 50), us(h, 90), us(h, 99), us(h, 99.9), us(h, 99.99), h.getMaxValue() / 1000.0));
        System.out.println(SUMMARY.get(SUMMARY.size() - 1));
        String file = name.replaceAll("[^A-Za-z0-9]+", "-").replaceAll("-+$", "") + ".hgrm";
        try (PrintStream out = new PrintStream(Files.newOutputStream(OUT.resolve(file)))) {
            h.outputPercentileDistribution(out, 1000.0); // nanoseconds recorded, microseconds written
        }
    }

    static double us(Histogram h, double percentile) {
        return h.getValueAtPercentile(percentile) / 1000.0;
    }

    static final class Counting implements ExecutionListener {
        long trades;

        @Override
        public void onTrade(long tradeId, long takerOrderId, long makerOrderId, Side takerSide, long price, long quantity) {
            trades++;
        }
    }

    static long directorySize(Path dir) throws IOException {
        try (Stream<Path> files = Files.walk(dir)) {
            return files.filter(Files::isRegularFile).mapToLong(p -> p.toFile().length()).sum();
        }
    }

    static void deleteRecursively(Path dir) throws IOException {
        try (Stream<Path> files = Files.walk(dir)) {
            for (Path p : files.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }

    private LatencyHarness() {
    }
}
