package com.lowlatency.exchange.journal;

import com.lowlatency.exchange.command.Command;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.zip.CRC32C;

/**
 * Appends commands to segment files.
 *
 * <p>Records are encoded into an in-memory buffer and written with one system call per batch
 * ({@link #flush()}), rather than one per record: "group commit". When fsync is enabled, each flush
 * also forces the data to disk, so a flushed record survives a power cut; one fsync is shared by the
 * whole batch, which is what makes durability affordable under load.
 *
 * <p>Not thread-safe: exactly one thread (the journal stage of the pipeline) writes.
 */
public final class JournalWriter implements AutoCloseable {
    private final Path directory;
    private final long segmentSizeLimit;
    private final boolean fsync;
    private final ByteBuffer buffer = ByteBuffer.allocate(64 * 1024);
    private final CRC32C crc = new CRC32C();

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
    }

    private void roll() {
        try {
            channel.force(false);
            channel.close();
            open(segmentIndex + 1);
        } catch (IOException e) {
            throw new UncheckedIOException("journal roll failed", e);
        }
    }

    private void open(int index) throws IOException {
        segmentIndex = index;
        segmentBytes = 0;
        channel = FileChannel.open(JournalFiles.segment(directory, index),
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
    }
}
