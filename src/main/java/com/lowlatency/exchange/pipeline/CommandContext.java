package com.lowlatency.exchange.pipeline;

/**
 * The journal sequence number and timestamp of the command currently being applied. Listeners on
 * the matching thread can read it to stamp what they record with values that come from the journal,
 * so a replay produces exactly the same records as the live run.
 */
public final class CommandContext {
    private long sequence;
    private long timestampMillis;

    void set(long sequence, long timestampMillis) {
        this.sequence = sequence;
        this.timestampMillis = timestampMillis;
    }

    public long sequence() {
        return sequence;
    }

    public long timestampMillis() {
        return timestampMillis;
    }
}
