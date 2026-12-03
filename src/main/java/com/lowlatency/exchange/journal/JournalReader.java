package com.lowlatency.exchange.journal;

import com.lowlatency.exchange.command.Command;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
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
 */
public final class JournalReader {

    /**
     * @param records            number of valid records read
     * @param lastSequence       sequence number of the last valid record (0 if none)
     * @param lastSegment        the newest segment file, or null if there are none
     * @param validBytesInLast   how many bytes of the newest segment hold valid records
     * @param tornTail           true if the newest segment ends with an incomplete or corrupt record
     */
    public record Result(long records, long lastSequence, Path lastSegment, long validBytesInLast, boolean tornTail) {
        public int nextSegmentIndex() {
            return lastSegment == null ? 0 : JournalFiles.indexOf(lastSegment) + 1;
        }
    }

    private JournalReader() {
    }

    /** Reads every valid record. The same {@link Command} instance is reused for each callback. */
    public static Result read(Path directory, Consumer<Command> consumer) throws IOException {
        List<Path> segments = JournalFiles.segments(directory);
        Command command = new Command();
        CRC32C crc = new CRC32C();
        long records = 0;
        long lastSequence = 0;
        long validBytes = 0;
        boolean torn = false;

        for (int i = 0; i < segments.size(); i++) {
            Path segment = segments.get(i);
            boolean isLast = i == segments.size() - 1;
            ByteBuffer buffer = ByteBuffer.wrap(Files.readAllBytes(segment));
            validBytes = 0;
            torn = false;

            while (buffer.hasRemaining()) {
                int start = buffer.position();
                if (!readRecord(buffer, crc, command)) {
                    torn = true;
                    break;
                }
                if (command.sequence != lastSequence + 1) {
                    throw new CorruptJournalException("sequence gap in %s at byte %d: expected %d, found %d"
                            .formatted(segment.getFileName(), start, lastSequence + 1, command.sequence));
                }
                lastSequence = command.sequence;
                validBytes = buffer.position();
                records++;
                consumer.accept(command);
            }

            if (torn && !isLast) {
                throw new CorruptJournalException("damaged record in %s at byte %d, but newer segments exist"
                        .formatted(segment.getFileName(), validBytes));
            }
        }
        Path last = segments.isEmpty() ? null : segments.get(segments.size() - 1);
        return new Result(records, lastSequence, last, validBytes, torn);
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
