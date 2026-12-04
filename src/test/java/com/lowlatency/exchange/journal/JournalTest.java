package com.lowlatency.exchange.journal;

import com.lowlatency.exchange.command.Command;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JournalTest {

    @TempDir
    Path dir;

    private static Command newOrder(long seq, long orderId) {
        Command c = new Command();
        c.setNewOrder(1, orderId, 42, Side.BUY, OrderType.STOP_LIMIT, TimeInForce.IOC, 101, 99, 7);
        c.sequence = seq;
        c.timestampMillis = 1_700_000_000_000L + seq;
        return c;
    }

    private static Command cancel(long seq, long orderId) {
        Command c = new Command();
        c.setCancel(2, orderId);
        c.sequence = seq;
        c.timestampMillis = seq;
        return c;
    }

    private static Command modify(long seq, long orderId) {
        Command c = new Command();
        c.setModify(3, orderId, 250, 12);
        c.sequence = seq;
        c.timestampMillis = seq;
        return c;
    }

    private void write(long segmentSize, Command... commands) throws IOException {
        try (JournalWriter writer = new JournalWriter(dir, 0, segmentSize, false)) {
            for (Command c : commands) {
                writer.append(c);
            }
        }
    }

    private List<String> readAll() throws IOException {
        List<String> out = new ArrayList<>();
        JournalReader.read(dir, c -> out.add(c.toString() + " t=" + c.timestampMillis));
        return out;
    }

    private static String describe(Command c) {
        return c + " t=" + c.timestampMillis;
    }

    private Command[] sequentialOrders(int count) {
        Command[] commands = new Command[count];
        for (int i = 0; i < count; i++) {
            commands[i] = newOrder(i + 1, 1000 + i);
        }
        return commands;
    }

    @Test
    void roundTripsEveryCommandType() throws IOException {
        Command a = newOrder(1, 10);
        Command b = cancel(2, 11);
        Command c = modify(3, 12);
        Command d = new Command();
        d.setCancelAll(77);
        d.sequence = 4;
        write(1 << 20, a, b, c, d);
        assertEquals(List.of(describe(a), describe(b), describe(c), describe(d)), readAll());
    }

    @Test
    void roundTripsMissingEnumFields() throws IOException {
        Command c = new Command();
        c.setNewOrder(0, 5, 1, null, null, null, 100, 0, 1);
        c.sequence = 1;
        write(1 << 20, c);
        List<Command> read = new ArrayList<>();
        JournalReader.read(dir, cmd -> {
            Command copy = new Command();
            copy.copyFrom(cmd);
            read.add(copy);
        });
        assertNull(read.get(0).side);
        assertNull(read.get(0).orderType);
        assertNull(read.get(0).timeInForce);
        assertEquals(100, read.get(0).price);
    }

    @Test
    void emptyOrMissingDirectoryReadsNothing() throws IOException {
        JournalReader.Result result = JournalReader.read(dir.resolve("missing"), c -> {
        });
        assertEquals(0, result.records());
        assertEquals(0, result.nextSegmentIndex());
        assertFalse(result.tornTail());
        assertEquals(List.of(), result.emptySegments());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 10, 1_000, 20_000})
    void readsBackEverythingWritten(int count) throws IOException {
        write(64L * 1024 * 1024, sequentialOrders(count));
        JournalReader.Result result = JournalReader.read(dir, c -> {
        });
        assertEquals(count, result.records());
        assertEquals(count, result.lastSequence());
        assertFalse(result.tornTail());
    }

    @Test
    void rollsSegmentsAndReadsThemInOrder() throws IOException {
        Command[] commands = sequentialOrders(100);
        write(500, commands);
        List<Path> segments = JournalFiles.segments(dir);
        assertTrue(segments.size() > 5, "expected several segments, got " + segments.size());
        for (Path segment : segments) {
            assertTrue(Files.size(segment) <= 500);
        }
        List<String> expected = new ArrayList<>();
        for (Command c : commands) {
            expected.add(describe(c));
        }
        assertEquals(expected, readAll());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 5, 20, 71})
    void tornFinalRecordIsDetectedAndExcluded(int bytesLost) throws IOException {
        write(1 << 20, sequentialOrders(10));
        Path segment = JournalFiles.segment(dir, 0);
        long fullSize = Files.size(segment);
        try (FileChannel ch = FileChannel.open(segment, StandardOpenOption.WRITE)) {
            ch.truncate(fullSize - bytesLost);
        }
        JournalReader.Result result = JournalReader.read(dir, c -> {
        });
        assertEquals(9, result.records());
        assertTrue(result.tornTail());
        assertEquals(fullSize - CommandCodec.MAX_RECORD_LENGTH, result.validBytesInLast());
    }

    @Test
    void flippedBitInLastRecordFailsChecksum() throws IOException {
        write(1 << 20, sequentialOrders(3));
        Path segment = JournalFiles.segment(dir, 0);
        byte[] bytes = Files.readAllBytes(segment);
        bytes[bytes.length - 3] ^= 0x10;
        Files.write(segment, bytes);
        JournalReader.Result result = JournalReader.read(dir, c -> {
        });
        assertEquals(2, result.records());
        assertTrue(result.tornTail());
    }

    @Test
    void garbageLengthFieldIsTreatedAsTorn() throws IOException {
        write(1 << 20, sequentialOrders(2));
        try (FileChannel ch = FileChannel.open(JournalFiles.segment(dir, 0), StandardOpenOption.APPEND)) {
            ch.write(ByteBuffer.wrap(new byte[]{0x7f, 0x7f, 0x7f, 0x7f, 0, 0, 0, 0, 1, 2, 3}));
        }
        JournalReader.Result result = JournalReader.read(dir, c -> {
        });
        assertEquals(2, result.records());
        assertTrue(result.tornTail());
    }

    @Test
    void damageInOlderSegmentIsCorruption() throws IOException {
        write(500, sequentialOrders(50));
        Path first = JournalFiles.segment(dir, 0);
        byte[] bytes = Files.readAllBytes(first);
        bytes[bytes.length - 3] ^= 0x01;
        Files.write(first, bytes);
        assertThrows(CorruptJournalException.class, () -> JournalReader.read(dir, c -> {
        }));
    }

    @Test
    void sequenceGapIsCorruption() throws IOException {
        write(1 << 20, newOrder(1, 1), newOrder(2, 2), newOrder(4, 4));
        assertThrows(CorruptJournalException.class, () -> JournalReader.read(dir, c -> {
        }));
    }

    private static void appendBytes(Path file, byte[] bytes) throws IOException {
        Files.write(file, bytes, StandardOpenOption.APPEND);
    }

    @Test
    void aCrashLeavesEveryFlushedRecordReadable() throws Exception {
        int segmentSize = 4096; // 56 records each
        Command[] commands = sequentialOrders(200);
        List<String> expected = new ArrayList<>();
        for (Command c : commands) {
            expected.add(describe(c));
        }
        try (JournalWriter writer = new JournalWriter(dir, 0, segmentSize, false)) {
            for (Command c : commands) {
                writer.append(c);
                writer.flush();
            }
            writer.awaitBackgroundTasks();
            assertEquals(3, writer.segmentIndex());

            // The files as a crash would leave them: the writer is still open.
            JournalReader.Result crashed = JournalReader.read(dir, c -> {
            });
            assertEquals(200, crashed.records());
            assertEquals(JournalFiles.segment(dir, 3), crashed.lastSegment());
            assertEquals(segmentSize, Files.size(crashed.lastSegment()), "the active segment is reserved in full");
            assertEquals(32L * CommandCodec.MAX_RECORD_LENGTH, crashed.validBytesInLast());
            assertTrue(crashed.tornTail(), "the unused space must be cut off");
            assertEquals(List.of(JournalFiles.segment(dir, 4)), crashed.emptySegments());
            assertEquals(expected, readAll());
        }
        // Closed cleanly, the journal holds exactly its records: no unused space and no spare segment.
        JournalReader.Result closed = JournalReader.read(dir, c -> {
        });
        assertEquals(200, closed.records());
        assertFalse(closed.tornTail());
        assertEquals(List.of(), closed.emptySegments());
        assertEquals(4, JournalFiles.segments(dir).size());
        assertEquals(expected, readAll());
    }

    @Test
    void zerosAfterTheRecordsAreUnusedSpace() throws IOException {
        write(500, sequentialOrders(50));
        List<Path> segments = JournalFiles.segments(dir);
        Path newest = segments.get(segments.size() - 1);
        long newestSize = Files.size(newest);
        appendBytes(segments.get(0), new byte[300]); // an older segment, never cut to size
        appendBytes(newest, new byte[4096]);         // the segment being written, reserved in full
        Path spare = JournalFiles.segment(dir, segments.size());
        Files.write(spare, new byte[4096]);          // the next segment, created ahead of time
        JournalReader.Result result = JournalReader.read(dir, c -> {
        });
        assertEquals(50, result.records());
        assertEquals(newest, result.lastSegment());
        assertEquals(newestSize, result.validBytesInLast());
        assertTrue(result.tornTail());
        assertEquals(List.of(spare), result.emptySegments());
    }

    @Test
    void aRecordTornBeforeTheSpareSegmentIsATornTail() throws IOException {
        write(1 << 20, sequentialOrders(3));
        Path first = JournalFiles.segment(dir, 0);
        long valid = Files.size(first);
        appendBytes(first, Arrays.copyOf(Files.readAllBytes(first), 40)); // part of a record, then the crash
        appendBytes(first, new byte[1000]);
        Path spare = JournalFiles.segment(dir, 1);
        Files.write(spare, new byte[1000]);
        JournalReader.Result result = JournalReader.read(dir, c -> {
        });
        assertEquals(3, result.records());
        assertTrue(result.tornTail());
        assertEquals(first, result.lastSegment());
        assertEquals(valid, result.validBytesInLast());
        assertEquals(List.of(spare), result.emptySegments());
    }

    @Test
    void zerosFollowedByMoreRecordsAreDamage() throws IOException {
        write(500, sequentialOrders(50));
        Path first = JournalFiles.segment(dir, 0);
        byte[] bytes = Files.readAllBytes(first);
        Arrays.fill(bytes, CommandCodec.MAX_RECORD_LENGTH, 2 * CommandCodec.MAX_RECORD_LENGTH, (byte) 0);
        Files.write(first, bytes);
        assertThrows(CorruptJournalException.class, () -> JournalReader.read(dir, c -> {
        }));
    }

    @Test
    void segmentsHoldingOnlyZerosAreEmpty() throws IOException {
        Files.createDirectories(dir);
        Files.write(JournalFiles.segment(dir, 0), new byte[4096]);
        Files.write(JournalFiles.segment(dir, 1), new byte[0]);
        JournalReader.Result result = JournalReader.read(dir, c -> {
        });
        assertEquals(0, result.records());
        assertNull(result.lastSegment());
        assertFalse(result.tornTail());
        assertEquals(0, result.nextSegmentIndex());
        assertEquals(List.of(JournalFiles.segment(dir, 0), JournalFiles.segment(dir, 1)), result.emptySegments());
    }

    @Test
    void closedWriterRefusesMoreRecords() throws IOException {
        JournalWriter writer = new JournalWriter(dir, 0, 1 << 20, false);
        writer.append(newOrder(1, 1));
        writer.close();
        writer.close(); // a second close does nothing
        assertThrows(IllegalStateException.class, () -> writer.append(newOrder(2, 2)));
        assertThrows(IllegalStateException.class, writer::flush);
        assertEquals(1, JournalReader.read(dir, c -> {
        }).records());
    }

    @Test
    void writerNeverOverwritesAnExistingSegment() throws IOException {
        write(1 << 20, sequentialOrders(1));
        assertThrows(FileAlreadyExistsException.class, () -> new JournalWriter(dir, 0, 1 << 20, false));
    }

    @Test
    void rejectsSegmentLimitSmallerThanARecord() {
        assertThrows(IllegalArgumentException.class, () -> new JournalWriter(dir, 0, 10, false));
    }

    @Test
    void fsyncModeWritesReadableJournal() throws IOException {
        try (JournalWriter writer = new JournalWriter(dir, 0, 1 << 20, true)) {
            for (Command c : sequentialOrders(50)) {
                writer.append(c);
                writer.flush();
            }
        }
        assertEquals(50, JournalReader.read(dir, c -> {
        }).records());
    }

    @Test
    void segmentNamesSortInWriteOrder() {
        assertEquals("journal-000007.log", JournalFiles.segment(dir, 7).getFileName().toString());
        assertEquals(123, JournalFiles.indexOf(JournalFiles.segment(dir, 123)));
        assertThrows(IllegalArgumentException.class, () -> JournalFiles.indexOf(dir.resolve("other.txt")));
    }
}
