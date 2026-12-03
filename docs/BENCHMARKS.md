# Benchmarks

All numbers below come from one laptop, not a tuned server. They are reproducible with the
commands at the end, and the raw histograms are in [`docs/benchmarks/`](benchmarks).

| | |
|---|---|
| CPU | Intel Core i5-9300H, 4 cores / 8 threads, 2.4 GHz base |
| Memory | 24 GB |
| OS | Windows 11, no core isolation, normal desktop processes running |
| JVM | Java 25, `-Xms2g -Xmx2g -XX:+AlwaysPreTouch` |
| Journal | written to a local SSD, fsync off (the default; see *Caveats*) |

![Latency percentiles](latency.png)

## Headline numbers

| What | Result |
|---|---|
| Matching engine throughput (JMH) | **13.2 million operations/s** (15% aggressive orders), 12.1 million/s (50% aggressive) |
| Engine allocation per operation (JMH `-prof gc`) | **0 bytes** (reported as about 10⁻⁴ B/op, i.e. JMH noise), 0 GCs |
| One engine call, latency | p50 0.1 µs, p99 0.3 µs, p99.99 1.1 µs |
| Journal record encode + CRC32C (JMH) | 28 ns per command, 0 bytes allocated |
| Full pipeline throughput (sequencer + journal + risk + engine) | 2.3 to 3.9 million commands/s, depending on the run |
| Full pipeline latency at 500,000 orders/s | p50 **9.1 µs**, p90 27 µs |
| Wire to wire over TCP at 50,000 orders/s | p50 **296 µs**, p90 551 µs, p99 1.0 ms |

## 1. Matching engine (JMH)

[`MatchingEngineBenchmark`](../src/jmh/java/com/lowlatency/exchange/bench/MatchingEngineBenchmark.java)
calls the engine directly with an endless, realistic order flow
([`OrderFlow`](../src/jmh/java/com/lowlatency/exchange/bench/OrderFlow.java)): passive limit orders
that build depth, aggressive IOC orders that cross the spread by up to 3 ticks and sweep levels, and
cancels that keep the book at a steady 4,096 resting orders. Random numbers are pre-generated, so the
generator costs almost nothing. The book is filled to its steady state before measuring.

```
Benchmark                                       (aggressivePercent)   Mode  Cnt         Score        Error  Units
MatchingEngineBenchmark.mixedOrderFlow                           15  thrpt   10  13207046 ±  433407  ops/s
MatchingEngineBenchmark.mixedOrderFlow:gc.alloc.rate.norm        15  thrpt   10      ≈ 10⁻⁴            B/op
MatchingEngineBenchmark.mixedOrderFlow                           50  thrpt   10  12052255 ±  539083  ops/s
MatchingEngineBenchmark.mixedOrderFlow:gc.alloc.rate.norm        50  thrpt   10      ≈ 10⁻⁴            B/op
JournalCodecBenchmark.encodeNewOrder                                  avgt   10        28.3 ±     1.5  ns/op
JournalCodecBenchmark.encodeNewOrder:gc.alloc.rate.norm               avgt   10      ≈ 10⁻⁴            B/op
```

Zero allocation is the point of the object pool, the intrusive lists and the primitive-keyed maps:
with nothing to collect, the garbage collector never runs and never pauses matching.

## 2. Latency under load (HdrHistogram)

[`LatencyHarness`](../src/jmh/java/com/lowlatency/exchange/bench/LatencyHarness.java) sends orders at a
**fixed rate** and records every one in an HdrHistogram.

**Coordinated omission is corrected.** Each order's latency is measured from the time it was
*scheduled* to be sent, not the time the sender actually sent it. If the system stalls for 10 ms,
every order that should have gone out during those 10 ms is charged for the wait, as a real client
would experience it. A naive benchmark that waits for each response before sending the next order
hides exactly these stalls.

Each run has 5 s of warm-up (not recorded) and 10 s of measurement.

| Run (latency in µs) | samples | p50 | p90 | p99 | p99.9 | p99.99 | max |
|---|---:|---:|---:|---:|---:|---:|---:|
| engine, single call | 20,000,000 | 0.10 | 0.10 | 0.30 | 0.50 | 1.10 | 861 |
| pipeline @ 100,000/s | 1,000,000 | 5.6 | 19.2 | 3,738 | 31,851 | 39,387 | 40,305 |
| pipeline @ 250,000/s | 2,500,000 | 8.7 | 14.8 | 114 | 1,558 | 6,246 | 7,152 |
| pipeline @ 500,000/s | 5,000,000 | 9.1 | 26.6 | 335 | 3,854 | 6,504 | 7,328 |
| pipeline @ 1,000,000/s | 10,000,000 | 10.7 | 68.0 | 6,496 | 35,160 | 38,863 | 39,256 |
| TCP round trip @ 10,000/s | 100,000 | 184 | 245 | 443 | 6,357 | 7,533 | 7,733 |
| TCP round trip @ 25,000/s | 250,000 | 206 | 288 | 411 | 1,109 | 6,500 | 7,057 |
| TCP round trip @ 50,000/s | 500,000 | 296 | 551 | 1,037 | 8,724 | 14,787 | 15,761 |

- **pipeline**: orders published straight into the ring buffer, timed until the matching engine has
  produced the result. This covers sequencing, the journal write, the risk check and matching.
- **TCP round trip**: a client on the same machine sends over the binary protocol through the Netty
  gateway, and the time runs until it has read the exchange's response off its socket.

## 3. Problems the benchmarks found

Benchmarking was worth it: it found two real problems that 647 passing tests did not.

**A 250 ms stall every 256 MB of journal.** The first pipeline runs at 500,000 orders/s had a p99 of
162 ms and a max of 252 ms. The histogram showed the stalls were rare and periodic, which pointed to
the journal rolling to a new segment file: `roll()` called `force()` on the sequencer thread, making
it wait while Windows wrote up to 256 MB of cached pages to disk. Nothing needs to wait for that
(with fsync on, every batch is already forced as it is written), so the finished segment is now
synced and closed on a background thread. After the fix, the same run measured p99 0.14 ms and max
12 ms.

**The gateway flushed every message separately.** The first TCP runs could not sustain 50,000
orders/s: responses fell further and further behind (p50 of 5.5 seconds). Two causes:

1. The gateway called Netty's `writeAndFlush` for every response from the matching thread: one task
   handed to the I/O thread and one socket system call per message. Now the matching thread puts
   messages on a lock-free queue per connection and schedules a single drain task only if one is not
   already waiting; the drain writes everything queued and flushes once
   ([`Outbound`](../src/main/java/com/lowlatency/exchange/gateway/Outbound.java)). Under light load
   that is still one flush per message, so nothing is delayed; under heavy load one system call
   carries many messages. (A first attempt that queued writes with Netty directly and shared one
   flush task lost messages in the gateway tests: a write queued after the flush task was scheduled
   ran after it and was never flushed. The drain-queue version cannot strand a message, and the
   comment in the code explains why.)
2. The benchmark client itself made one system call per order, which tops out at about 55,000 a second
   on this machine, so above that it was measuring itself. It now sends every order that is already
   due in one write, as a real client that has fallen behind would.

After both fixes, 50,000 orders/s is sustained with a p50 of 296 µs, and the median at 10,000/s fell
from 313 µs to 184 µs.

## Caveats

- **This is a laptop running Windows.** The p50 and p90 columns are stable from run to run. The
  p99 and beyond are not: the same rate can show a p99 of 0.1 ms in one run and several milliseconds
  in the next. The pipeline uses three busy-spinning threads (sequencer, matching, and the harness's
  sender) on 4 physical cores shared with the OS and everything else running, so any time the OS
  takes a core away it shows up in the tail. Serious latency numbers need Linux with isolated,
  pinned cores (`isolcpus`, thread affinity) and turbo boost and power saving disabled.
- **Timer resolution.** `System.nanoTime()` on Windows ticks every 100 ns, so the engine's 0.1 µs
  values are at the limit of what can be measured; the true figure may be lower.
- **fsync is off.** With it on, every batch waits for the SSD, adding tens to hundreds of
  microseconds depending on the drive. Group commit keeps throughput high either way, because one
  fsync covers a whole batch.
- **The TCP path saturates between 60,000 and 70,000 orders/s on one connection.** Profiling with
  Java Flight Recorder showed the exchange's own threads mostly idle, waiting for input; the limit is
  the single Netty I/O thread doing socket reads, writes and wake-ups through the Windows loopback
  stack. Next steps would be Netty's native epoll transport on Linux and spreading clients over
  several I/O threads.
- Client and exchange share the same machine, so they compete for the same cores.

## Reproduce

```bash
./mvnw -P bench package                       # builds target/benchmarks.jar as well
java -jar target/benchmarks.jar -prof gc      # JMH: engine throughput, allocation, codec

java -Xms2g -Xmx2g -XX:+AlwaysPreTouch -Dspin=true \
     -cp target/benchmarks.jar com.lowlatency.exchange.bench.LatencyHarness \
     engine throughput pipeline 100000 250000 500000 1000000 gateway 10000 25000 50000

python scripts/plot_latency.py target/latency docs/latency.png
```

Options: `-Dseconds=10` (measurement), `-Dwarmup=5`, `-Dout=target/latency`, `-Dspin=true` (busy-spin
pipeline threads in the gateway runs).
