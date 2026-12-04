package com.lowlatency.exchange.journal;

import com.lowlatency.exchange.command.Command;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.zip.CRC32C;

/**
 * Reads the journal back, in order, validating every record.
 *
 * <p>A crash can leave the <em>last</em> record half-written. That torn tail is expected: reading
 * stops there and reports where the valid data ends, so recovery can cut it off. Damage anywhere
 * else (a bad record followed by more data, or a gap in sequence numbers) means the history cannot
 * be trusted, and reading fails with {@link CorruptJournalException}.
 *
 * <p>Zeros are not damage. {@link JournalWriter} reserves each segment at its full size, cuts off the
 * unused end only when the segment is finished, and creates the next segment ahead of time. So after
 * a crash, a segment can end in zeros, and the newest segments can hold nothing but zeros. Zeros
 * after a segment's records are its unused end. Segments holding nothing but zeros, after the last
 * one holding records, are reported as {@link Result#emptySegments()} for recovery to remove. Records
 * that are really missing are still caught: the next record's sequence number would not follow on.
 */
public final class JournalReader {

    /**
     * @param records          number of valid records read
     * @param lastSequence     sequence number of the last valid record (0 if none)
     * @param lastSegment      the newest segment holding records, or null if there is none
     * @param validBytesInLast how many bytes of that segment hold valid records
     * @param tornTail         true if that segment holds more bytes after its valid records: a record cut
     *                         short by a crash, or space reserved but never used. Recovery cuts them off.
     * @param emptySegments    newer segments holding nothing but zeros (or nothing at all), oldest first,
     *                         which recovery removes before writing resumes
     */
    public record Result(long records, long lastSequence, Path lastSegment, long validBytesInLast, boolean tornTail,
                         List<Path> emptySegments) {
        /** The index of the segment to write next, once the empty segments are removed. */
        public int nextSegmentIndex() {
            return lastSegment == null ? 0 : JournalFiles.indexOf(lastSegment) + 1;
        }
    }

    private JournalReader() {
    }

    /** Reads every valid record. The same {@link Command} instance is reused for each callback. */
    public static Result read(Path directory, Consumer<Command> consumer) throws IOException {
        Command command = new Command();
        CRC32C crc = new CRC32C();
        long records = 0;
        long lastSequence = 0;
        Path last = null;
        int validBytes = 0;
        boolean tail = false;
        boolean damaged = false;
        List<Path> empty = new ArrayList<>();

        for (Path segment : JournalFiles.segments(directory)) {
            byte[] bytes = Files.readAllBytes(segment);
            if (zerosFrom(bytes, 0)) {
                empty.add(segment);
                continue;
            }
            if (damaged) {
                throw new CorruptJournalException("damaged record in %s at byte %d, but newer segments exist"
                        .formatted(last.getFileName(), validBytes));
            }
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            int valid = 0;
            while (buffer.hasRemaining()) {
                int start = buffer.position();
                if (!readRecord(buffer, crc, command)) {
                    break;
                }
                if (command.sequence != lastSequence + 1) {
                    throw new CorruptJournalException("sequence gap in %s at byte %d: expected %d, found %d"
                            .formatted(segment.getFileName(), start, lastSequence + 1, command.sequence));
                }
                lastSequence = command.sequence;
                valid = buffer.position();
                records++;
                consumer.accept(command);
            }
            last = segment;
            validBytes = valid;
            tail = bytes.length > valid;
            damaged = !zerosFrom(bytes, valid); // zeros after the records are unused space, not damage
            empty.clear();
        }
        return new Result(records, lastSequence, last, validBytes, tail, List.copyOf(empty));
    }

    private static boolean zerosFrom(byte[] bytes, int from) {
        for (int i = from; i < bytes.length; i++) {
            if (bytes[i] != 0) {
                return false;
            }
        }
        return true;
    }

    private static boolean readRecord(ByteBuffer buffer, CRC32C crc, Command out) {
        if (buffer.remaining() < CommandCodec.HEADER_LENGTH) {
            return false;
        }
        int bodyLength = buffer.getInt();
        int expectedCrc = buffer.getInt();
        if (bodyLength <= 0 || bodyLength > CommandCodec.MAX_BODY_LENGTH || buffer.remaining() < bodyLength) {
            return false;
        }
        int bodyStart = buffer.position();
        crc.reset();
        crc.update(buffer.array(), bodyStart, bodyLength);
        if ((int) crc.getValue() != expectedCrc) {
            return false;
        }
        if (!CommandCodec.decodeBody(buffer, bodyLength, out)) {
            return false;
        }
        buffer.position(bodyStart + bodyLength);
        return true;
    }
}
