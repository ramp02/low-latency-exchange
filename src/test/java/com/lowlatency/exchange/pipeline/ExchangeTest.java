package com.lowlatency.exchange.pipeline;

import com.lowlatency.exchange.core.CancelReason;
import com.lowlatency.exchange.core.EngineConfig;
import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.core.MatchingEngine;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.RejectReason;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;
import com.lowlatency.exchange.journal.JournalFiles;
import com.lowlatency.exchange.journal.JournalReader;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.function.IntFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExchangeTest {
    private static final int SYMBOLS = 3;

    @TempDir
    Path dir;

    private ExchangeConfig config(Path journal, long segmentSize, boolean fsync) {
        List<Instrument> instruments = new ArrayList<>();
        for (int i = 0; i < SYMBOLS; i++) {
            instruments.add(new Instrument(i, "SYM" + i, new EngineConfig(1, 1_000, 100_000)));
        }
        return new ExchangeConfig(instruments, journal, segmentSize, fsync, 1024, false);
    }

    private ExchangeConfig config(long segmentSize, boolean fsync) {
        return config(dir, segmentSize, fsync);
    }

    private ExchangeConfig config() {
        return config(64L * 1024 * 1024, false);
    }

    /** Records every event from every symbol, in order, as text. */
    static final class EventLog implements IntFunction<ExecutionListener> {
        final List<String> events = Collections.synchronizedList(new ArrayList<>());

        @Override
        public ExecutionListener apply(int symbolId) {
            return new ExecutionListener() {
                @Override
                public void onAccepted(long orderId, long clientId, Side side, OrderType type, long price, long quantity) {
                    events.add(symbolId + " accepted " + orderId + " c" + clientId + " " + side + " " + type + " " + price + " " + quantity);
                }

                @Override
                public void onRejected(long orderId, RejectReason reason) {
                    events.add(symbolId + " rejected " + orderId + " " + reason);
                }

                @Override
                public void onTrade(long tradeId, long taker, long maker, Side takerSide, long price, long quantity) {
                    events.add(symbolId + " trade#" + tradeId + " " + taker + "x" + maker + " " + takerSide + " " + quantity + "@" + price);
                }

                @Override
                public void onCancelled(long orderId, long remaining, CancelReason reason) {
                    events.add(symbolId + " cancelled " + orderId + " " + remaining + " " + reason);
                }

                @Override
                public void onModified(long orderId, long price, long quantity) {
                    events.add(symbolId + " modified " + orderId + " " + price + " " + quantity);
                }

                @Override
                public void onStopTriggered(long orderId) {
                    events.add(symbolId + " stop " + orderId);
                }
            };
        }

        List<String> snapshot() {
            synchronized (events) {
                return new ArrayList<>(events);
            }
        }
    }

    private static String bookState(MatchingEngine[] engines) {
        StringBuilder sb = new StringBuilder();
        for (MatchingEngine e : engines) {
            sb.append(e.symbol()).append(" bids=").append(e.restingOrders(Side.BUY))
                    .append(" asks=").append(e.restingOrders(Side.SELL))
                    .append(" last=").append(e.lastTradePrice())
                    .append(" stops=").append(e.pendingStopCount()).append('\n');
        }
        return sb.toString();
    }

    private static MatchingEngine[] engines(Exchange exchange) {
        MatchingEngine[] engines = new MatchingEngine[SYMBOLS];
        for (int i = 0; i < SYMBOLS; i++) {
            engines[i] = exchange.engine(i);
        }
        return engines;
    }

    /** Random traffic from several threads at once: the arrival order is different on every run. */
    private static int hammer(Exchange exchange, int threads, int commandsPerThread, long seed) throws InterruptedException {
        List<Thread> workers = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final int thread = t;
            workers.add(new Thread(() -> {
                Random random = new Random(seed * 31 + thread);
                long base = (thread + 1) * 1_000_000L;
                long next = base;
                for (int i = 0; i < commandsPerThread; i++) {
                    int symbol = random.nextInt(SYMBOLS);
                    int action = random.nextInt(100);
                    Side side = random.nextBoolean() ? Side.BUY : Side.SELL;
                    if (action < 55) {
                        TimeInForce tif = random.nextInt(10) < 8 ? TimeInForce.GTC : TimeInForce.IOC;
                        exchange.submitOrder(symbol, next++, thread, side, OrderType.LIMIT, tif,
                                95 + random.nextInt(11), 0, 1 + random.nextInt(20));
                    } else if (action < 62) {
                        exchange.submitOrder(symbol, next++, thread, side, OrderType.MARKET, TimeInForce.IOC,
                                0, 0, 1 + random.nextInt(15));
                    } else if (action < 67) {
                        exchange.submitOrder(symbol, next++, thread, side, OrderType.STOP_MARKET, TimeInForce.GTC,
                                0, 95 + random.nextInt(11), 1 + random.nextInt(5));
                    } else if (action < 85) {
                        exchange.cancel(symbol, base + random.nextInt((int) (next - base + 1)));
                    } else {
                        exchange.modify(symbol, base + random.nextInt((int) (next - base + 1)),
                                95 + random.nextInt(11), 1 + random.nextInt(20));
                    }
                }
            }));
        }
        workers.forEach(Thread::start);
        for (Thread w : workers) {
            w.join();
        }
        return threads * commandsPerThread;
    }

    @Test
    void ordersTradeThroughThePipeline() throws IOException {
        EventLog log = new EventLog();
        try (Exchange exchange = new Exchange(config(), log)) {
            exchange.start();
            exchange.submitOrder(0, 1, 7, Side.SELL, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 10);
            exchange.submitOrder(0, 2, 8, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 4);
        }
        assertTrue(log.snapshot().contains("0 trade#1 2x1 BUY 4@100"), log.snapshot().toString());
    }

    @Test
    void symbolsHaveSeparateBooks() throws IOException {
        Exchange exchange = new Exchange(config(), new EventLog());
        exchange.start();
        exchange.submitOrder(0, 1, 1, Side.SELL, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 10);
        exchange.submitOrder(1, 2, 1, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 10);
        exchange.close();
        assertEquals(100, exchange.engine(0).bestAsk());
        assertEquals(100, exchange.engine(1).bestBid());
        assertEquals(MatchingEngine.NO_PRICE, exchange.engine(0).lastTradePrice());
    }

    /** Regression: closing immediately after starting used to stop the pipeline before it ran. */
    @RepeatedTest(100)
    void closingRightAfterStartLosesNothing(@TempDir Path ownDir) throws IOException {
        ExchangeConfig cfg = new ExchangeConfig(config().instruments(), ownDir, 1 << 20, false, 1024, false);
        Exchange exchange = new Exchange(cfg, new EventLog());
        exchange.start();
        exchange.submitOrder(0, 1, 1, Side.SELL, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 10);
        exchange.close();
        assertEquals(100, exchange.engine(0).bestAsk());
    }

    @Test
    void lifecycleRulesAreEnforced() throws IOException {
        Exchange exchange = new Exchange(config(), new EventLog());
        assertThrows(IllegalStateException.class, () -> exchange.cancel(0, 1));
        exchange.start();
        assertThrows(IllegalStateException.class, exchange::start);
        assertThrows(IllegalStateException.class, () -> exchange.engine(0));
        assertThrows(IllegalArgumentException.class, () -> exchange.cancel(SYMBOLS, 1));
        assertThrows(IllegalArgumentException.class, () -> exchange.cancel(-1, 1));
        exchange.close();
        assertThrows(IllegalStateException.class, () -> exchange.cancel(0, 1));
        exchange.close();
        assertNull(exchange.failure());
    }

    @Test
    void everyCommandIsJournaledWithGapFreeSequence() throws Exception {
        int sent;
        try (Exchange exchange = new Exchange(config(), new EventLog())) {
            exchange.start();
            sent = hammer(exchange, 4, 2_000, 1);
            exchange.close();
            assertEquals(sent, exchange.lastSequence());
        }
        JournalReader.Result result = JournalReader.read(dir, c -> {
        });
        assertEquals(sent, result.records());
        assertEquals(sent, result.lastSequence());
    }

    /**
     * The sequencer must never wait on a write system call. On the development laptop's hard disk,
     * Windows sometimes held a 72-byte journal write for over a second, and every order waited behind
     * it. With a zero threshold, Flight Recorder sees every FileChannel write, so none may touch the
     * journal. The canary write shows the recording would have seen them.
     */
    @Test
    void journalingMakesNoWriteSystemCalls(@TempDir Path out) throws Exception {
        Path canary = out.resolve("canary.bin");
        Path recordingFile = out.resolve("writes.jfr");
        try (Recording recording = new Recording()) {
            recording.enable("jdk.FileWrite").withThreshold(Duration.ZERO);
            recording.start();
            try (Exchange exchange = new Exchange(config(), new EventLog())) {
                exchange.start();
                hammer(exchange, 2, 1_000, 41);
            }
            try (FileChannel channel = FileChannel.open(canary, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                channel.write(ByteBuffer.wrap(new byte[64]));
            }
            recording.stop();
            recording.dump(recordingFile);
        }
        long canaryWrites = 0;
        long journalWrites = 0;
        for (RecordedEvent event : RecordingFile.readAllEvents(recordingFile)) {
            if (!event.getEventType().getName().equals("jdk.FileWrite")) {
                continue;
            }
            String path = event.getString("path");
            if (path == null) {
                continue;
            }
            if (path.endsWith(canary.getFileName().toString())) {
                canaryWrites++;
            } else if (path.contains(dir.getFileName().toString())) {
                journalWrites++;
            }
        }
        assertTrue(canaryWrites > 0, "the recording missed an ordinary FileChannel write");
        assertEquals(0, journalWrites, "write system calls on journal files");
    }

    @Test
    void sequencerStampsTimeFromTheClock() throws IOException {
        long[] now = {1_000};
        try (Exchange exchange = new Exchange(config(), new EventLog(), () -> now[0]++)) {
            exchange.start();
            exchange.cancel(0, 1);
            exchange.cancel(0, 2);
        }
        List<Long> stamps = new ArrayList<>();
        JournalReader.read(dir, c -> stamps.add(c.timestampMillis));
        assertEquals(List.of(1_000L, 1_001L), stamps);
    }

    /** The core guarantee: replaying the journal reproduces the live session event for event. */
    @ParameterizedTest(name = "seed {0}")
    @ValueSource(longs = {1, 2, 3, 4, 5, 6, 7, 8})
    void replayReproducesLiveSessionExactly(long seed) throws Exception {
        EventLog live = new EventLog();
        Exchange exchange = new Exchange(config(), live);
        exchange.start();
        hammer(exchange, 4, 2_500, seed);
        exchange.close();

        EventLog replayed = new EventLog();
        MatchingEngine[] rebuilt = Exchange.replay(config(), replayed);

        assertFalse(live.snapshot().isEmpty());
        assertEquals(live.snapshot(), replayed.snapshot());
        assertEquals(bookState(engines(exchange)), bookState(rebuilt));
    }

    @Test
    void restartRecoversTheBooksAndContinues() throws Exception {
        Exchange first = new Exchange(config(), new EventLog());
        first.start();
        int sent = hammer(first, 3, 1_500, 11);
        first.close();
        String beforeRestart = bookState(engines(first));

        EventLog secondLog = new EventLog();
        Exchange second = new Exchange(config(), secondLog);
        second.start();
        assertEquals(sent, second.recovery().records());
        assertTrue(secondLog.snapshot().isEmpty(), "recovery must not re-send old events");
        second.close();
        assertEquals(beforeRestart, bookState(engines(second)));

        Exchange third = new Exchange(config(), new EventLog());
        third.start();
        int more = hammer(third, 3, 1_500, 12);
        third.close();
        assertEquals(sent + more, third.lastSequence());
        assertEquals(bookState(engines(third)), bookState(Exchange.replay(config(), new EventLog())));
    }

    @Test
    void tornTailIsCutOffAndSequenceContinues() throws Exception {
        Exchange first = new Exchange(config(), new EventLog());
        first.start();
        int sent = hammer(first, 2, 1_000, 21);
        first.close();

        Path last = JournalFiles.segments(dir).get(JournalFiles.segments(dir).size() - 1);
        long size = Files.size(last);
        try (FileChannel ch = FileChannel.open(last, StandardOpenOption.WRITE)) {
            ch.truncate(size - 3);
        }
        String expectedAfterRecovery = bookState(Exchange.replay(config(), new EventLog()));

        Exchange second = new Exchange(config(), new EventLog());
        second.start();
        assertTrue(second.recovery().tornTail());
        assertEquals(sent - 1, second.recovery().records());
        second.close();
        assertEquals(expectedAfterRecovery, bookState(engines(second)));

        Exchange third = new Exchange(config(), new EventLog());
        third.start();
        assertFalse(third.recovery().tornTail());
        hammer(third, 2, 500, 22);
        third.close();
        JournalReader.Result result = JournalReader.read(dir, c -> {
        });
        assertEquals(sent - 1 + 1_000, result.records());
        assertFalse(result.tornTail());
    }

    /**
     * A crash (the process killed, the machine still up) leaves the journal files as they are while
     * the exchange runs: the newest segment reserved at its full size, and the next one created ahead
     * of time. Recovery must read every record from them, tidy them up and carry on.
     */
    @Test
    void recoversFromTheFilesOfARunningExchange(@TempDir Path crashed) throws Exception {
        long segmentSize = 1 << 20;
        int sent;
        String atCrash;
        try (Exchange running = new Exchange(config(segmentSize, false), new EventLog())) {
            running.start();
            sent = hammer(running, 3, 1_000, 31);
            long deadline = System.nanoTime() + 10_000_000_000L;
            while (JournalReader.read(dir, c -> {
            }).records() < sent) {
                assertTrue(System.nanoTime() < deadline, "the commands were not journaled in time");
                Thread.sleep(5);
            }
            for (Path file : JournalFiles.segments(dir)) {
                Files.write(crashed.resolve(file.getFileName()), Files.readAllBytes(file));
            }
            running.close();
            atCrash = bookState(engines(running));
        }
        assertEquals(atCrash, bookState(Exchange.replay(config(crashed, segmentSize, false), new EventLog())));

        Exchange recovered = new Exchange(config(crashed, segmentSize, false), new EventLog());
        recovered.start();
        JournalReader.Result recovery = recovered.recovery();
        assertEquals(sent, recovery.records());
        assertEquals(recovery.validBytesInLast(), Files.size(recovery.lastSegment()), "unused space is cut off");
        int more = hammer(recovered, 2, 500, 32);
        recovered.close();
        assertEquals(sent + more, recovered.lastSequence());
        JournalReader.Result result = JournalReader.read(crashed, c -> {
        });
        assertEquals(sent + more, result.records());
        assertFalse(result.tornTail());
        assertEquals(List.of(), result.emptySegments());
    }

    @Test
    void durableModeWithSmallSegments() throws Exception {
        EventLog live = new EventLog();
        Exchange exchange = new Exchange(config(2_000, true), live);
        exchange.start();
        hammer(exchange, 2, 400, 31);
        exchange.close();
        assertTrue(JournalFiles.segments(dir).size() > 10);
        EventLog replayed = new EventLog();
        MatchingEngine[] rebuilt = Exchange.replay(config(2_000, true), replayed);
        assertEquals(live.snapshot(), replayed.snapshot());
        assertEquals(bookState(engines(exchange)), bookState(rebuilt));
    }

    @Test
    void configValidation() {
        List<Instrument> one = List.of(new Instrument(0, "A", new EngineConfig(1, 10, 10)));
        assertThrows(IllegalArgumentException.class, () -> new ExchangeConfig(List.of(), dir, 1 << 20, false, 1024, false));
        assertThrows(IllegalArgumentException.class, () -> new ExchangeConfig(one, dir, 1 << 20, false, 1000, false));
        assertThrows(IllegalArgumentException.class, () -> new ExchangeConfig(
                List.of(new Instrument(1, "B", new EngineConfig(1, 10, 10))), dir, 1 << 20, false, 1024, false));
    }
}
