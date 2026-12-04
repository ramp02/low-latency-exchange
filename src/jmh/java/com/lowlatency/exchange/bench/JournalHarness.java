package com.lowlatency.exchange.bench;

import com.lowlatency.exchange.command.Command;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;
import com.lowlatency.exchange.journal.JournalWriter;
import org.HdrHistogram.Histogram;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

/**
 * How long the journal takes to take one batch, on a real disk: the exchange's own
 * {@link JournalWriter}, one small batch at a time at a fixed rate, timed from when each batch was
 * due (so a stall is charged to every batch it delays, as in {@link LatencyHarness}).
 *
 * <pre>
 *  java -cp target/benchmarks.jar com.lowlatency.exchange.bench.JournalHarness [directory] [load]
 *       -Dseconds=60 -Drate=500
 * </pre>
 *
 * The pipeline benchmarks journal into a temporary folder, which on the development laptop is on
 * its SSD, with nothing else using the disk. That is how they missed a stall the trading bots found:
 * with the journal on the laptop's hard disk, a 72-byte write sometimes blocked the sequencer, and
 * so every order, for over a second. Point this at the disk the exchange will really use. With
 * {@code load}, a second thread also writes 4 KB pages to the same folder at about 3 MB/s and forces
 * them to disk every 1,000 pages, roughly what the SQLite trade ledger's WAL checkpoints do.
 */
public final class JournalHarness {
    private static final long MAX_TRACKABLE = TimeUnit.SECONDS.toNanos(30);
    private static final Path OUT = Path.of(System.getProperty("out", "target/latency"));

    public static void main(String[] args) throws Exception {
        Path parent = Path.of(args.length > 0 ? args[0] : System.getProperty("java.io.tmpdir"));
        boolean load = args.length > 1 && args[1].equals("load");
        int seconds = Integer.getInteger("seconds", 60);
        int rate = Integer.getInteger("rate", 500);
        Files.createDirectories(OUT);
        Path dir = Files.createTempDirectory(parent, "journal-harness");
        AtomicBoolean stop = new AtomicBoolean();
        Thread loader = null;
        if (load) {
            loader = new Thread(() -> diskLoad(dir.resolve("load.bin"), stop), "disk-load");
            loader.setDaemon(true);
            loader.start();
        }

        Histogram histogram = new Histogram(MAX_TRACKABLE, 3);
        long over10ms = 0;
        long over100ms = 0;
        long interval = 1_000_000_000L / rate;
        int total = rate * seconds;
        Command command = new Command();
        try (JournalWriter writer = new JournalWriter(dir, 0, 64L << 20, false)) {
            long start = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100);
            for (int i = 0; i < total; i++) {
                long intended = start + i * interval;
                // Spin rather than park: on Windows a park can oversleep by milliseconds, and that
                // would be charged to the journal.
                while (System.nanoTime() < intended) {
                    Thread.onSpinWait();
                }
                command.setNewOrder(0, i + 1, 7, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 10_000, 0, 1);
                command.sequence = i + 1;
                command.timestampMillis = System.currentTimeMillis();
                writer.append(command);
                writer.flush();
                long latency = System.nanoTime() - intended;
                histogram.recordValue(Math.min(latency, MAX_TRACKABLE));
                if (latency > 10_000_000) {
                    over10ms++;
                }
                if (latency > 100_000_000) {
                    over100ms++;
                }
            }
        } finally {
            stop.set(true);
            if (loader != null) {
                loader.join(TimeUnit.SECONDS.toMillis(30));
            }
            LatencyHarness.deleteRecursively(dir);
        }
        String name = String.format(Locale.ROOT, "journal %,d batches/s%s", rate, load ? " with disk load" : "");
        System.out.printf(Locale.ROOT, "%s in %s: p50 %.1f us, p99 %.1f us, p99.9 %.1f us, max %.1f ms; "
                        + "%d batches over 10 ms, %d over 100 ms, in %d s%n",
                name, parent.toAbsolutePath(), us(histogram, 50), us(histogram, 99), us(histogram, 99.9),
                histogram.getMaxValue() / 1e6, over10ms, over100ms, seconds);
        String file = name.replaceAll("[^A-Za-z0-9]+", "-").replaceAll("-+$", "") + ".hgrm";
        try (PrintStream out = new PrintStream(Files.newOutputStream(OUT.resolve(file)))) {
            histogram.outputPercentileDistribution(out, 1000.0);
        }
    }

    private static double us(Histogram h, double percentile) {
        return h.getValueAtPercentile(percentile) / 1000.0;
    }

    /** About 3 MB/s of 4 KB page writes, some rewriting earlier pages, forced to disk every 1,000 pages. */
    private static void diskLoad(Path file, AtomicBoolean stop) {
        ByteBuffer page = ByteBuffer.allocateDirect(4096);
        Random random = new Random(1);
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            long next = System.nanoTime();
            long pages = 0;
            long appended = 0;
            while (!stop.get()) {
                page.clear();
                long at = pages % 4 == 0 && appended > 0 ? random.nextLong(appended) : appended++;
                channel.write(page, at * 4096);
                if (++pages % 1_000 == 0) {
                    channel.force(true);
                }
                next += 1_350_000;
                long wait = next - System.nanoTime();
                if (wait > 0) {
                    LockSupport.parkNanos(wait);
                }
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private JournalHarness() {
    }
}
