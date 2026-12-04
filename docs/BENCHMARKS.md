# Benchmarks

All numbers below come from one laptop, not a tuned server. They are reproducible with the
commands at the end, and the raw histograms are in [`docs/benchmarks/`](benchmarks).

| | |
|---|---|
| CPU | Intel Core i5-9300H, 4 cores / 8 threads, 2.4 GHz base |
| Memory | 24 GB |
| OS | Windows 11, no core isolation, normal desktop processes running |
| JVM | Java 25, `-Xms2g -Xmx2g -XX:+AlwaysPreTouch` |
| Journal | written to a local SSD, fsync off (the default; see *Caveats*); section 4 also uses the laptop's hard disk |

![Latency percentiles](latency.png)

## Headline numbers

| What | Result |
|---|---|
| Matching engine throughput (JMH) | **13.2 million operations/s** (15% aggressive orders), 12.1 million/s (50% aggressive) |
| Engine allocation per operation (JMH `-prof gc`) | **0 bytes** (reported as about 10⁻⁴ B/op, i.e. JMH noise), 0 GCs |
| One engine call, latency | p50 0.1 µs, p99 0.3 µs, p99.99 1.1 µs |
| Journal record encode + CRC32C (JMH) | 28 ns per command, 0 bytes allocated |
| Full pipeline throughput (sequencer + journal + risk + engine) | 2.3 to 3.9 million commands/s, depending on the run |
| Full pipeline latency at 500,000 orders/s | p50 **0.7 µs**, p90 1.2 µs (median 9.9 µs before the journal was memory-mapped, section 4) |
| Wire to wire over TCP at 50,000 orders/s | p50 **296 µs**, p90 551 µs, p99 1.0 ms |
| Journal batch on the laptop's hard disk, 500/s for 60 s | p50 0.7 µs, p99 19 µs, max 5.5 ms (before the fix, with `write`: p99 492 ms, max 953 ms) |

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
| pipeline @ 100,000/s | 1,000,000 | 0.7 | 1.0 | 35 | 360 | 1,118 | 1,589 |
| pipeline @ 250,000/s | 2,500,000 | 0.7 | 0.9 | 29 | 233 | 591 | 1,153 |
| pipeline @ 500,000/s | 5,000,000 | 0.7 | 1.2 | 119 | 932 | 1,850 | 2,396 |
| pipeline @ 1,000,000/s | 10,000,000 | 0.6 | 1.8 | 92 | 402 | 1,204 | 1,611 |
| TCP round trip @ 10,000/s | 100,000 | 184 | 245 | 443 | 6,357 | 7,533 | 7,733 |
| TCP round trip @ 25,000/s | 250,000 | 206 | 288 | 411 | 1,109 | 6,500 | 7,057 |
| TCP round trip @ 50,000/s | 500,000 | 296 | 551 | 1,037 | 8,724 | 14,787 | 15,761 |

- **pipeline**: orders published straight into the ring buffer, timed until the matching engine has
  produced the result. This covers sequencing, the journal write, the risk check and matching.
- **TCP round trip**: a client on the same machine sends over the binary protocol through the Netty
  gateway, and the time runs until it has read the exchange's response off its socket.

The pipeline rows were measured after the journal became memory-mapped (section 4); before that
they were p50 5.6 to 10.7 µs, with p99 from 114 µs to 6.5 ms. The engine and TCP rows are from the
earlier run: the engine never touches the journal, and the TCP round trip is dominated by the
network path, so they were not re-run.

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

## 4. A pause the trading bots found

Every run above journals into a temporary folder on the laptop's SSD, for 15 seconds, with nothing
else running. The [trading bots](../bots) run the real server for minutes, with the SQLite ledger on
and the journal on the laptop's hard disk (a 1 TB Seagate laptop drive, NTFS). There, the exchange
stopped for 0.4 to 1.8 s several times a minute: nothing was matched, the market data feed went
silent, and orders sent during a pause were answered only when it ended.

**Finding it.** A probe client sent a 1-lot IOC order every 50 ms and timed each round trip. The gaps
in the probe matched gaps in the sequencer's own timestamps in the journal, so the exchange stopped
at or before the sequencer, which stamps and journals each command before anything is matched.
`-Xlog:gc,safepoint` ruled out the garbage collector (every pause under 25 ms, none during a stall).
Java Flight Recorder showed the sequencer thread inside `FileChannel.write` for the whole of each
stall, writing 72 to 144 bytes to the journal, while every other exchange thread was idle. The slow
writes came on a beat of about 1.36 s.

**Isolating it.** A small program doing nothing but 500 journal-sized (72-byte) writes a second, for
45 s each. "Ledger-like load" is a second thread writing 4 KB pages to the same disk at about 3 MB/s
and forcing them every 1,000 pages, roughly what SQLite's WAL checkpoints do.

| Disk | How | Other load | Writes over 100 ms | Slowest |
|---|---|---|---:|---:|
| Hard disk | `write`, appending | none (two runs) | 12, then 3 | 680 ms |
| Hard disk | `write`, appending | ledger-like | 1 | 151 ms |
| Hard disk | `write` into a file preallocated to 64 MB | none | 2 | 188 ms |
| Hard disk | `write` into a file preallocated to 64 MB | ledger-like | 12 | 1,431 ms |
| Hard disk | copy into a memory-mapped file | none | 0 | 1.0 ms |
| Hard disk | copy into a memory-mapped file | ledger-like | 0 | 4.0 ms |
| Hard disk | copy into a mapped file, another thread forcing it to disk every second | none, then ledger-like | 0 | 1.1 ms |
| SSD | `write`, appending | none | 0 | 6.1 ms |
| SSD | `write` into a file preallocated to 64 MB | none | 0 | 2.0 ms |

So the trigger is outside the exchange: Windows' write path to that hard disk sometimes holds a
`write` for over a second, with or without other load on the disk (naming the exact kernel lock would
need administrator-level tracing). The exchange's weakness was making that system call on the
sequencer thread, where every order waits for it.

**The fix.** The journal now maps each segment into memory. Handing a batch to the journal is one
memory copy into the mapping, with no system call. A background thread does everything that waits
for the disk: it creates the next segment ahead of time at its full size and touches every page, so
the sequencer never takes a page fault; it forces new data to disk once a second when fsync is off;
and it finishes full segments (force, unmap, trim to the bytes written). Durability is unchanged:
copied bytes are in the OS page cache and survive a crash of the process, as bytes passed to `write`
did, and with fsync on every batch is still forced before it is matched. Because a crash can now
leave reserved space and a spare segment full of zeros, the reader treats zeros after the records
as unused space, and recovery trims them and removes the spare.

**Before and after: the journal alone.** `JournalHarness` drives the exchange's own `JournalWriter`
on the hard disk with 500 one-command batches a second for 60 s (30,000 batches), each timed from
when it was due, so a stall is charged to every batch it delays:

| Journal (latency per batch) | p50 | p99 | p99.9 | max | batches over 10 ms | over 100 ms |
|---|---:|---:|---:|---:|---:|---:|
| `write`, before | 9.2 µs | 492 ms | 894 ms | 953 ms | 1,067 | 774 |
| `write`, before, ledger-like load | 9.4 µs | 181 ms | 307 ms | 359 ms | 1,467 | 751 |
| memory-mapped, after | 0.7 µs | 19 µs | 253 µs | 5.5 ms | 0 | 0 |
| memory-mapped, after, ledger-like load | 0.8 µs | 31 µs | 1.7 ms | 11.9 ms | 1 | 0 |

**Before and after: the whole exchange under the bots.** The same 12 bots (same seed) for 5 minutes,
measured over 4 of them, with the ledger on, Flight Recorder recording, and the probe. The middle
column is the control: the old code with only the journal moved to the SSD.

| 12 bots, 4 measured minutes | before | before, journal on the SSD | after |
|---|---:|---:|---:|
| Commands / trades per second | 529 / 180 | 536 / 184 | 533 / 185 |
| Probe round trip (4,800 probes): p50 | 1.29 ms | 1.34 ms | 1.29 ms |
| p99 | 471.5 ms | 2.1 ms | 2.2 ms |
| p99.9 | 720.9 ms | 3.4 ms | 3.3 ms |
| max | 857.1 ms | 39.8 ms | 13.7 ms |
| probes over 100 ms | 239 | 0 | 0 |
| Gaps in the sequencer's timestamps over 100 ms | 42 | 0 | 0 |
| over 400 ms | 13 | 0 | 0 |
| longest | 872 ms | 81 ms | 54 ms |
| Gaps between trades on the market data feed over 400 ms | 14 | 0 | 0 |
| Journal writes over 100 ms (Flight Recorder) | 54, slowest 894 ms | 0, slowest 23 ms | none: no `write` calls |

The longest gaps left in the last two columns are quiet moments in the bots' traffic, not stalls:
the probe sends every 50 ms, and no probe waited longer than 40 ms. In all three runs the ledger
matched every bot's own fill count and P&L summed to zero. Each run ends by killing the server, so
the "after" run also tested crash recovery on real traffic: a copy of the journal it left behind (a
64 MB segment holding 9.8 MB of records, and an all-zero spare) recovered all 159,716 commands, and
replaying it gave exactly the 56,475 trades in the ledger.

**Faster on the SSD too.** Measured as in section 2, in back-to-back runs of the old and new code,
the pipeline's median latency fell from 6.4 to 0.7 µs at 100,000 orders/s, from 9.9 to 0.7 µs at
500,000/s and from 11.2 to 0.6 µs at 1,000,000/s. Every batch had been waiting for a `write` system
call of several microseconds before it could be matched, even on a fast disk. Throughput did not
change (2.65 million commands/s before, 2.67 million after).

**Keeping it fixed.** `ExchangeTest.journalingMakesNoWriteSystemCalls` runs the exchange under Flight
Recorder with the `jdk.FileWrite` threshold at zero and fails if any write system call touches a
journal file. It failed on the old journal (17 writes) and passes on the new one. CI runs on Linux,
which does not have this stall, so the test guards the mechanism rather than the symptom.
[`JournalHarness`](../src/jmh/java/com/lowlatency/exchange/bench/JournalHarness.java) times the
journal on whichever disk it is pointed at.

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

# the journal on a real disk: 500 batches/s for 60 s, optionally with ledger-like load on the same disk
java -cp target/benchmarks.jar com.lowlatency.exchange.bench.JournalHarness D:/some/folder [load]
```

Options: `-Dseconds=10` (measurement), `-Dwarmup=5`, `-Dout=target/latency`, `-Dspin=true` (busy-spin
pipeline threads in the gateway runs). `JournalHarness` takes `-Dseconds=60` and `-Drate=500`.
