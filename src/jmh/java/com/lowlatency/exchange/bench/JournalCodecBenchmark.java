package com.lowlatency.exchange.bench;

import com.lowlatency.exchange.command.Command;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;
import com.lowlatency.exchange.journal.CommandCodec;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32C;

/** Cost of turning one command into a checksummed journal record (the sequencer's per-command work). */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class JournalCodecBenchmark {
    private final Command command = new Command();
    private final ByteBuffer buffer = ByteBuffer.allocate(64 * 1024); // heap, like JournalWriter (CRC32C reads the backing array)
    private final CRC32C crc = new CRC32C();

    @Setup
    public void setUp() {
        command.setNewOrder(0, 123_456_789L, 42, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 10_050, 0, 300);
        command.sequence = 1;
        command.timestampMillis = System.currentTimeMillis();
    }

    @Benchmark
    public int encodeNewOrder() {
        if (buffer.remaining() < CommandCodec.MAX_RECORD_LENGTH) {
            buffer.clear();
        }
        command.sequence++;
        CommandCodec.encode(command, buffer, crc);
        return buffer.position();
    }
}
