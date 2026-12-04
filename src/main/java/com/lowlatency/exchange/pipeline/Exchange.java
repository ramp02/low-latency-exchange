package com.lowlatency.exchange.pipeline;

import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.BusySpinWaitStrategy;
import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.ExceptionHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.WaitStrategy;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;
import com.lowlatency.exchange.command.Command;
import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.core.MatchingEngine;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;
import com.lowlatency.exchange.journal.JournalReader;
import com.lowlatency.exchange.journal.JournalWriter;
import com.lowlatency.exchange.risk.RiskTracker;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import java.util.function.LongSupplier;
import java.util.concurrent.locks.LockSupport;

/**
 * The exchange core: a two-stage pipeline joined by an LMAX Disruptor ring buffer.
 *
 * <pre>
 *  any number of client threads
 *        | submitOrder / cancel / modify  (claim a pre-allocated slot, fill it, publish)
 *        v
 *  [ ring buffer of Command slots ]
 *        |
 *        v
 *  SequencerStage: assign sequence + timestamp, append to journal, flush per batch
 *        |
 *        v
 *  MatchingStage: apply to the symbol's MatchingEngine, which emits events to listeners
 * </pre>
 *
 * On {@link #start()}, the journal is replayed first, so the books come back exactly as they were
 * before a shutdown or crash. Then the pipeline starts and new commands continue the sequence.
 */
public final class Exchange implements AutoCloseable {
    private enum State { NEW, RUNNING, CLOSED }

    private final ExchangeConfig config;
    private final MatchingEngine[] engines;
    private final GatedListener[] listeners;
    private final CommandApplier applier;
    private final LongSupplier clock;
    private final BatchHook batchHook;

    private volatile State state = State.NEW;
    private Disruptor<Command> disruptor;
    private RingBuffer<Command> ringBuffer;
    private JournalWriter journal;
    private SequencerStage sequencer;
    private EventHandler<Command> matchingStage;
    private JournalReader.Result recovery;
    private volatile Throwable failure;

    public Exchange(ExchangeConfig config, IntFunction<ExecutionListener> listenerFactory) {
        this(config, listenerFactory, System::currentTimeMillis);
    }

    public Exchange(ExchangeConfig config, IntFunction<ExecutionListener> listenerFactory, LongSupplier clock) {
        this(config, listenerFactory, clock, BatchHook.NONE);
    }

    /**
     * @param batchHook called on the matching thread once after recovery and at the end of every
     *                  batch, for consumers such as market data that want a consistent view of the books
     */
    public Exchange(ExchangeConfig config, IntFunction<ExecutionListener> listenerFactory, LongSupplier clock,
                    BatchHook batchHook) {
        this(config, listenerFactory, clock, batchHook, AuditListenerFactory.NONE);
    }

    /**
     * @param auditListeners listeners that also see events replayed during recovery, together with
     *                       each command's journal sequence and timestamp (for example a trade ledger)
     */
    public Exchange(ExchangeConfig config, IntFunction<ExecutionListener> listenerFactory, LongSupplier clock,
                    BatchHook batchHook, AuditListenerFactory auditListeners) {
        this.config = config;
        this.clock = clock;
        this.batchHook = batchHook;
        List<Instrument> instruments = config.instruments();
        CommandContext context = new CommandContext();
        this.listeners = new GatedListener[instruments.size()];
        ExecutionListener[] downstream = new ExecutionListener[instruments.size()];
        for (Instrument instrument : instruments) {
            int id = instrument.symbolId();
            listeners[id] = new GatedListener(listenerFactory.apply(id));
            downstream[id] = new TeeListener(auditListeners.create(id, context), listeners[id]);
        }
        this.applier = new CommandApplier(instruments, id -> downstream[id], context);
        this.engines = applier.engines;
    }

    /** Recovers state from the journal, then starts accepting commands. */
    public synchronized void start() throws IOException {
        if (state != State.NEW) {
            throw new IllegalStateException("exchange can only be started once");
        }
        Path directory = config.journalDirectory();

        recovery = JournalReader.read(directory, applier::apply);
        if (recovery.tornTail()) {
            try (FileChannel channel = FileChannel.open(recovery.lastSegment(), StandardOpenOption.WRITE)) {
                channel.truncate(recovery.validBytesInLast());
                channel.force(true);
            }
        }
        for (Path empty : recovery.emptySegments()) {
            Files.delete(empty); // created ahead of time and never written: writing resumes in its place
        }
        for (GatedListener listener : listeners) {
            listener.open();
        }
        batchHook.onStart(engines);

        journal = new JournalWriter(directory, recovery.nextSegmentIndex(), config.segmentSizeBytes(), config.fsync());
        sequencer = new SequencerStage(journal, clock, recovery.lastSequence());
        WaitStrategy waitStrategy = config.busySpin() ? new BusySpinWaitStrategy() : new BlockingWaitStrategy();
        disruptor = new Disruptor<>(Command::new, config.ringBufferSize(), DaemonThreadFactory.INSTANCE,
                ProducerType.MULTI, waitStrategy);
        disruptor.setDefaultExceptionHandler(new FailStop());
        matchingStage = (command, sequence, endOfBatch) -> {
            applier.apply(command);
            if (endOfBatch) {
                batchHook.onBatchEnd(engines);
            }
        };
        disruptor.handleEventsWith(sequencer).then(matchingStage);
        ringBuffer = disruptor.start();
        state = State.RUNNING;
    }

    // ------------------------------------------------------------------ commands (thread-safe)

    public void submitOrder(int symbolId, long orderId, long clientId, Side side, OrderType type,
                            TimeInForce timeInForce, long price, long stopPrice, long quantity) {
        checkAccepting(symbolId);
        long slot = ringBuffer.next();
        try {
            ringBuffer.get(slot).setNewOrder(symbolId, orderId, clientId, side, type, timeInForce, price, stopPrice, quantity);
        } finally {
            ringBuffer.publish(slot);
        }
    }

    public void cancel(int symbolId, long orderId) {
        checkAccepting(symbolId);
        long slot = ringBuffer.next();
        try {
            ringBuffer.get(slot).setCancel(symbolId, orderId);
        } finally {
            ringBuffer.publish(slot);
        }
    }

    public void modify(int symbolId, long orderId, long newPrice, long newQuantity) {
        checkAccepting(symbolId);
        long slot = ringBuffer.next();
        try {
            ringBuffer.get(slot).setModify(symbolId, orderId, newPrice, newQuantity);
        } finally {
            ringBuffer.publish(slot);
        }
    }

    /** Cancels all of a client's orders on every symbol, for example when its connection drops. */
    public void cancelAll(long clientId) {
        checkRunning();
        long slot = ringBuffer.next();
        try {
            ringBuffer.get(slot).setCancelAll(clientId);
        } finally {
            ringBuffer.publish(slot);
        }
    }

    /** Processes everything already submitted, flushes the journal and stops the pipeline. */
    @Override
    public synchronized void close() throws IOException {
        if (state != State.RUNNING) {
            state = State.CLOSED;
            return;
        }
        state = State.CLOSED;
        try {
            drain();
        } finally {
            disruptor.halt();
            journal.close();
        }
    }

    /**
     * Waits until the matching stage has processed every published command. Disruptor's own
     * shutdown() is not used because it only waits for consumer threads that are already running:
     * closing right after starting could stop the pipeline before those threads begin, silently
     * dropping commands.
     */
    private void drain() {
        long target = ringBuffer.getCursor();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (failure == null && disruptor.getSequenceValueFor(matchingStage) < target) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("timed out waiting for the pipeline to drain");
            }
            LockSupport.parkNanos(100_000);
        }
    }

    // ------------------------------------------------------------------ inspection

    /** The engine for a symbol. Only safe to read while the exchange is not running. */
    public MatchingEngine engine(int symbolId) {
        if (state == State.RUNNING) {
            throw new IllegalStateException("engines are owned by the pipeline thread while running");
        }
        return engines[symbolId];
    }

    /** What recovery found when the exchange started. */
    public JournalReader.Result recovery() {
        return recovery;
    }

    /** Sequence number of the last command journaled. Only safe to read after {@link #close()}. */
    public long lastSequence() {
        return sequencer == null ? 0 : sequencer.lastSequence();
    }

    /** The exception that stopped the pipeline, or null if it is healthy. */
    public Throwable failure() {
        return failure;
    }

    /**
     * Rebuilds the books from the journal alone, without starting a pipeline or writing anything.
     * Useful for audits and for checking that replay reproduces live results.
     */
    public static MatchingEngine[] replay(ExchangeConfig config, IntFunction<ExecutionListener> listenerFactory)
            throws IOException {
        CommandApplier applier = new CommandApplier(config.instruments(), listenerFactory);
        JournalReader.read(config.journalDirectory(), applier::apply);
        return applier.engines;
    }

    /** Risk state for a symbol. Only safe to read while the exchange is not running. */
    public RiskTracker risk(int symbolId) {
        if (state == State.RUNNING) {
            throw new IllegalStateException("risk state is owned by the pipeline thread while running");
        }
        return applier.risk[symbolId];
    }

    public int symbolCount() {
        return engines.length;
    }

    private void checkRunning() {
        if (state != State.RUNNING) {
            throw new IllegalStateException("exchange is not running");
        }
        if (failure != null) {
            throw new IllegalStateException("pipeline stopped after a failure", failure);
        }
    }

    private void checkAccepting(int symbolId) {
        checkRunning();
        if (symbolId < 0 || symbolId >= engines.length) {
            throw new IllegalArgumentException("unknown symbol id: " + symbolId);
        }
    }

    /**
     * Fail-stop: if any stage throws (for example the disk is full), record the error and stop that
     * stage. Carrying on would let the engine and the journal disagree, which is worse than stopping.
     */
    private final class FailStop implements ExceptionHandler<Command> {
        @Override
        public void handleEventException(Throwable ex, long sequence, Command event) {
            failure = ex;
            throw new IllegalStateException("pipeline stopped at ring sequence " + sequence, ex);
        }

        @Override
        public void handleOnStartException(Throwable ex) {
            failure = ex;
        }

        @Override
        public void handleOnShutdownException(Throwable ex) {
            failure = ex;
        }
    }
}
