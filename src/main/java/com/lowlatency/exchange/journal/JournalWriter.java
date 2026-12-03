package com.lowlatency.exchange.journal;

import com.lowlatency.exchange.command.Command;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32C;

/**
 * Appends commands to segment files.
 *
 * <p>Records are encoded into an in-memory buffer and written with one system call per batch
 * ({@link #flush()}), rather than one per record: "group commit". When fsync is enabled, each flush
 * also forces the data to disk, so a flushed record survives a power cut; one fsync is shared by the
 * whole batch, which is what makes durability affordable under load.
 *
 * <p>When a segment fills up, the finished segment is forced to disk and closed on a background
 * thread. Doing that inline used to stall the sequencer for about 250 ms whenever a 256 MB segment
 * rolled with fsync off (the whole segment was still in the OS page cache); the latency benchmark
 * caught it as a spike at p99.
 *
 * <p>Not thread-safe: exactly one thread (the journal stage of the pipeline) writes.
 */
public final class JournalWriter implements AutoCloseable {
    private final Path directory;
    private final long segmentSizeLimit;
    private final boolean fsync;
    private final ByteBuffer buffer = ByteBuffer.allocate(64 * 1024);
    private final CRC32C crc = new CRC32C();
    private final ExecutorService closer = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "journal-segment-closer");
        t.setDaemon(true);
        return t;
    });

    private FileChannel channel;
    private int segmentIndex;
    private long segmentBytes;

    /**
     * @param firstSegmentIndex index of the segment to create; must not already exist
     * @param segmentSizeLimit  start a new segment once a segment would grow past this many bytes
     */
    public JournalWriter(Path directory, int firstSegmentIndex, long segmentSizeLimit, boolean fsync) throws IOException {
        if (segmentSizeLimit < CommandCodec.MAX_RECORD_LENGTH) {
            throw new IllegalArgumentException("segment size limit too small: " + segmentSizeLimit);
        }
        this.directory = directory;
        this.segmentSizeLimit = segmentSizeLimit;
        this.fsync = fsync;
        Files.createDirectories(directory);
        open(firstSegmentIndex);
    }

    public void append(Command command) {
        if (segmentBytes + buffer.position() + CommandCodec.MAX_RECORD_LENGTH > segmentSizeLimit) {
            flush();
            roll();
        } else if (buffer.remaining() < CommandCodec.MAX_RECORD_LENGTH) {
            flush();
        }
        CommandCodec.encode(command, buffer, crc);
    }

    /** Writes everything buffered so far to the file (and to disk, if fsync is on). */
    public void flush() {
        if (buffer.position() == 0) {
            return;
        }
        try {
            buffer.flip();
            while (buffer.hasRemaining()) {
                segmentBytes += channel.write(buffer);
            }
            buffer.clear();
            if (fsync) {
                channel.force(false);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("journal write failed", e);
        }
    }

    public int segmentIndex() {
        return segmentIndex;
    }

    @Override
    public void close() throws IOException {
        flush();
        channel.force(false);
        channel.close();
        closer.shutdown();
        try {
            if (!closer.awaitTermination(1, TimeUnit.MINUTES)) {
                throw new IOException("timed out closing finished journal segments");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted closing finished journal segments", e);
        }
    }

    private void roll() {
        FileChannel finished = channel;
        try {
            open(segmentIndex + 1);
        } catch (IOException e) {
            throw new UncheckedIOException("journal roll failed", e);
        }
        // Everything is already written to the finished segment; forcing it to disk can take hundreds
        // of milliseconds with fsync off, so it happens off the sequencer thread.
        closer.execute(() -> {
            try (finished) {
                finished.force(false);
            } catch (IOException e) {
                System.err.println("failed to sync finished journal segment: " + e);
            }
        });
    }

    private void open(int index) throws IOException {
        segmentIndex = index;
        segmentBytes = 0;
        channel = FileChannel.open(JournalFiles.segment(directory, index),
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
    }
}
