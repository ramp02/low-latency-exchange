package com.lowlatency.exchange.pipeline;

import java.nio.file.Path;
import java.util.List;

/**
 * @param instruments      symbols traded, with IDs 0..n-1
 * @param journalDirectory where the command journal lives
 * @param segmentSizeBytes size at which a new journal segment file is started
 * @param fsync            force each batch to disk before it is matched (durable, slower)
 * @param ringBufferSize   slots in the ring buffer; must be a power of two
 * @param busySpin         pipeline threads spin instead of blocking: lowest latency, but each burns a CPU core
 */
public record ExchangeConfig(List<Instrument> instruments, Path journalDirectory, long segmentSizeBytes,
                             boolean fsync, int ringBufferSize, boolean busySpin) {

    public ExchangeConfig {
        instruments = List.copyOf(instruments);
        if (instruments.isEmpty()) {
            throw new IllegalArgumentException("at least one instrument is required");
        }
        for (int i = 0; i < instruments.size(); i++) {
            if (instruments.get(i).symbolId() != i) {
                throw new IllegalArgumentException("instrument symbol IDs must be 0..n-1 in order");
            }
        }
        if (ringBufferSize <= 0 || Integer.bitCount(ringBufferSize) != 1) {
            throw new IllegalArgumentException("ringBufferSize must be a power of two: " + ringBufferSize);
        }
    }

    /** Defaults: 64 MB segments, no fsync, 64k-slot ring buffer, blocking wait. */
    public static ExchangeConfig of(List<Instrument> instruments, Path journalDirectory) {
        return new ExchangeConfig(instruments, journalDirectory, 64L * 1024 * 1024, false, 65_536, false);
    }
}
