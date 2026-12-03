package com.lowlatency.exchange.pipeline;

import com.lmax.disruptor.EventHandler;
import com.lowlatency.exchange.command.Command;
import com.lowlatency.exchange.journal.JournalWriter;

import java.util.function.LongSupplier;

/**
 * First stage of the pipeline. Gives each command its global sequence number and timestamp, then
 * writes it to the journal. The buffered batch is flushed when the ring buffer signals the end of a
 * batch.
 *
 * <p>The Disruptor only lets the next stage see a batch once this handler has returned from the
 * batch's last event, i.e. after the flush. So a command is always in the journal before the
 * matching engine acts on it (write-ahead logging), and no locks are needed to guarantee that.
 */
final class SequencerStage implements EventHandler<Command> {
    private final JournalWriter journal;
    private final LongSupplier clock;
    private long sequence;

    SequencerStage(JournalWriter journal, LongSupplier clock, long lastSequence) {
        this.journal = journal;
        this.clock = clock;
        this.sequence = lastSequence;
    }

    @Override
    public void onEvent(Command command, long ringSequence, boolean endOfBatch) {
        command.sequence = ++sequence;
        command.timestampMillis = clock.getAsLong();
        journal.append(command);
        if (endOfBatch) {
            journal.flush();
        }
    }

    long lastSequence() {
        return sequence;
    }
}
