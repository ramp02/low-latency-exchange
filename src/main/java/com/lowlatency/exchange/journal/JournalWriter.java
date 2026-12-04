package com.lowlatency.exchange.journal;

import com.lowlatency.exchange.command.Command;
import org.agrona.IoUtil;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.zip.CRC32C;

/**
 * Appends commands to segment files, which are mapped into memory.
 *
 * <p>Records are encoded into an in-memory buffer and handed over once per batch ({@link #flush()})
 * rather than once per record: "group commit". Handing a batch over is one memory copy into the
 * current segment's mapping, with no system call. Once copied, the bytes are in the operating
 * system's page cache, so they survive a crash of this process just as bytes passed to
 * {@code write} would. When fsync is enabled, each flush also forces the batch to disk, so a flushed
 * record survives a power cut; one fsync is shared by the whole batch.
 *
 * <p>Why not {@code write}: on the development laptop's hard disk, Windows sometimes held a 72-byte
 * {@code write} to the journal for over a second, on a beat of about 1.36 s, with or without other
 * load on the disk. The sequencer makes that call before any order can be matched, so the whole
 * exchange stopped with it, several times a minute under the trading bots. A copy into mapped memory
 * does not wait for the disk.
 *
 * <p>Everything that does wait for the disk runs on one background thread: creating the next segment
 * ahead of time (at its full size, mapped, and with every page faulted in, so the sequencer never
 * takes a page fault), forcing new records to disk about once a second when fsync is off (as the
 * operating system's own write-back did for {@code write}), and finishing a full segment (forced,
 * unmapped and cut to the bytes written). {@link #close()} finishes the last segment and removes the
 * spare one, so a cleanly closed journal holds exactly its records. After a crash, a segment can end
 * in zeros and the spare can be all zeros; {@link JournalReader} reads zeros as unused space.
 *
 * <p>Not thread-safe: exactly one thread (the journal stage of the pipeline) appends and flushes.
 */
public final class JournalWriter implements AutoCloseable {
    /** With fsync off, how often the background thread forces new records to disk. */
    static final long FORCE_INTERVAL_MILLIS = 1_000;
    private static final int PAGE_SIZE = 4096;

    private final Path directory;
    private final int segmentSize;
    private final boolean fsync;
    private final ByteBuffer buffer = ByteBuffer.allocate(64 * 1024);
    private final CRC32C crc = new CRC32C();
    private final ScheduledExecutorService background = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "journal-segments");
        t.setDaemon(true);
        return t;
    });
    /** The periodic force, when fsync is off. */
    private final Future<?> forcing;

    /** The segment being written. Only the journal thread uses this field. */
    private Segment segment;
    /** The same segment, published to the background thread for its periodic force. */
    private volatile Segment active;
    private Future<Segment> next;
    private boolean closed;

    /**
     * @param firstSegmentIndex index of the segment to create; must not already exist
     * @param segmentSizeLimit  size of each segment file; a batch that would not fit starts the next one
     */
    public JournalWriter(Path directory, int firstSegmentIndex, long segmentSizeLimit, boolean fsync) throws IOException {
        if (segmentSizeLimit < CommandCodec.MAX_RECORD_LENGTH) {
            throw new IllegalArgumentException("segment size limit too small: " + segmentSizeLimit);
        }
        if (segmentSizeLimit > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("segment size limit too large to map: " + segmentSizeLimit);
        }
        this.directory = directory;
        this.segmentSize = (int) segmentSizeLimit;
        this.fsync = fsync;
        Files.createDirectories(directory);
        segment = Segment.create(directory, firstSegmentIndex, segmentSize);
        active = segment;
        prepareNext();
        forcing = fsync ? null : background.scheduleWithFixedDelay(this::forceActive,
                FORCE_INTERVAL_MILLIS, FORCE_INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
    }

    public void append(Command command) {
        ensureOpen();
        if (segment.position + buffer.position() + CommandCodec.MAX_RECORD_LENGTH > segmentSize) {
            flush();
            roll();
        } else if (buffer.remaining() < CommandCodec.MAX_RECORD_LENGTH) {
            flush();
        }
        CommandCodec.encode(command, buffer, crc);
    }

    /** Copies everything buffered so far into the segment (and forces it to disk, if fsync is on). */
    public void flush() {
        ensureOpen();
        int length = buffer.position();
        if (length == 0) {
            return;
        }
        Segment s = segment;
        int at = s.position;
        s.map.put(at, buffer, 0, length);
        s.position = at + length;
        s.written = at + length;
        buffer.clear();
        if (fsync) {
            s.map.force(at, length);
        }
    }

    public int segmentIndex() {
        return segment.index;
    }

    /** Flushes, then finishes the last segment and removes the spare one. Closing twice does nothing. */
    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        try {
            flush();
        } finally {
            closed = true;
            finishAll();
        }
    }

    private void finishAll() throws IOException {
        if (forcing != null) {
            forcing.cancel(false); // it must never run once the last segment is unmapped
        }
        Segment last = segment;
        Future<Segment> spare = next;
        Future<?> finished = background.submit(() -> {
            try {
                last.finish();
            } finally {
                discard(spare);
            }
            return null;
        });
        background.shutdown();
        try {
            finished.get(1, TimeUnit.MINUTES);
            if (!background.awaitTermination(1, TimeUnit.MINUTES)) {
                throw new IOException("timed out closing the journal");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted closing the journal", e);
        } catch (ExecutionException e) {
            throw asIOException(e.getCause());
        } catch (TimeoutException e) {
            throw new IOException("timed out closing the journal", e);
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("journal is closed");
        }
    }

    private void roll() {
        Segment finished = segment;
        try {
            segment = next.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted waiting for the next journal segment", e);
        } catch (ExecutionException e) {
            throw new UncheckedIOException("journal roll failed", asIOException(e.getCause()));
        }
        active = segment;
        prepareNext();
        background.execute(() -> {
            try {
                finished.finish();
            } catch (IOException | RuntimeException e) {
                System.err.println("failed to finish journal segment " + finished.file + ": " + e);
            }
        });
    }

    private void prepareNext() {
        int index = segment.index + 1;
        next = background.submit(() -> Segment.create(directory, index, segmentSize));
    }

    /**
     * Runs on the background thread. A segment is only ever unmapped on this same thread, after the
     * journal thread has moved on from it, so the segment read here is still mapped.
     */
    private void forceActive() {
        Segment s = active;
        int upTo = s.written;
        if (upTo > s.forced) {
            try {
                s.map.force(s.forced, upTo - s.forced);
                s.forced = upTo;
            } catch (RuntimeException e) {
                // keep the schedule alive: the next run tries again, and finishing the segment forces it all
                System.err.println("failed to force journal segment " + s.file + " to disk: " + e);
            }
        }
    }

    /** Waits until the background thread has done everything asked of it so far. For tests. */
    void awaitBackgroundTasks() throws InterruptedException, ExecutionException {
        background.submit(() -> {
        }).get();
    }

    /** Removes the spare segment created ahead of time but never used. */
    private static void discard(Future<Segment> spare) throws IOException {
        Segment unused;
        try {
            unused = spare.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        } catch (ExecutionException e) {
            return; // it was never created, so there is nothing to remove
        }
        unused.delete();
    }

    private static IOException asIOException(Throwable cause) {
        return cause instanceof IOException io ? io : new IOException(cause);
    }

    /** One segment file, reserved at its full size and mapped into memory. */
    private static final class Segment {
        final int index;
        final Path file;
        final FileChannel channel;
        final MappedByteBuffer map;
        /** Bytes written so far; only the journal thread changes it. */
        int position;
        /** Bytes written so far, for the background thread. */
        volatile int written;
        /** Bytes the background thread has forced to disk. */
        int forced;

        private Segment(int index, Path file, FileChannel channel, MappedByteBuffer map) {
            this.index = index;
            this.file = file;
            this.channel = channel;
            this.map = map;
        }

        static Segment create(Path directory, int index, int size) throws IOException {
            Path file = JournalFiles.segment(directory, index);
            FileChannel channel = FileChannel.open(file, StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.READ, StandardOpenOption.WRITE);
            try {
                MappedByteBuffer map = channel.map(FileChannel.MapMode.READ_WRITE, 0, size);
                // Fault every page in now, so the journal thread never waits for one. Reading is
                // enough: a new file reads as zeros, and nothing is marked dirty.
                int sum = 0;
                for (int page = 0; page < size; page += PAGE_SIZE) {
                    sum += map.get(page);
                }
                if (sum != 0) {
                    throw new IOException("new journal segment is not empty: " + file);
                }
                return new Segment(index, file, channel, map);
            } catch (IOException | RuntimeException e) {
                channel.close();
                throw e;
            }
        }

        /** Forces everything to disk, unmaps the file and cuts off the space that was never used. */
        void finish() throws IOException {
            try (channel) {
                map.force();
                IoUtil.unmap(map); // a mapped file cannot be cut shorter on Windows
                channel.truncate(position);
                channel.force(true);
            }
        }

        void delete() throws IOException {
            try (channel) {
                IoUtil.unmap(map);
            }
            Files.deleteIfExists(file);
        }
    }
}
