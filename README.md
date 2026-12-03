# Low-Latency Exchange

An electronic stock exchange built from scratch in Java: a single-threaded, allocation-free
matching engine behind an LMAX Disruptor pipeline, with a write-ahead journal that lets the
exchange rebuild its exact state after a crash.

> **Status:** Stage 2 of 6 complete: matching engine, sequencer, journal and crash recovery.
> Next: TCP gateway with a binary protocol and pre-trade risk checks.

## What works today

**Matching engine**
- **Order types:** limit, market, stop-market, stop-limit
- **Time in force:** GTC (rests on the book), IOC (fill what you can, cancel the rest), FOK (all or nothing)
- **Cancel and modify:** reducing quantity keeps queue position; changing price or adding quantity loses it
- **Stop cascades:** a triggered stop can move the price and trigger further stops
- **Many symbols:** each instrument has its own independent book

**Pipeline and durability**
- **Lock-free hand-off:** any number of client threads publish into a pre-allocated ring buffer
- **Sequencer:** every command gets one global, gap-free sequence number and a timestamp
- **Write-ahead journal:** commands hit the journal before the engine sees them; batches are written with one system call (group commit), with optional fsync
- **Crash recovery:** on start, the journal is replayed to rebuild every book exactly; a half-written final record is detected by checksum and cut off
- **Deterministic replay:** replaying the journal reproduces the live session event for event

## Architecture

```
 client threads (any number)
      |  submitOrder / cancel / modify: claim slot, fill in place, publish (no locks, no allocation)
      v
 +------------------------- Disruptor ring buffer ---------------------------+
 |  pre-allocated Command slots                                              |
 +---------------------------------------------------------------------------+
      |
      v
 SequencerStage   assign sequence + timestamp -> append to journal -> flush at end of batch
      |           (the next stage only sees a batch after the flush: write-ahead for free)
      v
 MatchingStage    route by symbol -> MatchingEngine -> events to listeners
      |
      v
 journal-000000.log, journal-000001.log, ...   [len][crc32c][seq][time][type][symbol][fields]
```

Inside each matching engine:

```
 bids: BookSide              asks: BookSide
   PriceLevel[] by tick        PriceLevel[] by tick
   + BitSet of occupied        + BitSet of occupied
 each PriceLevel = intrusive FIFO linked list of orders
 orderId -> Order via a primitive-keyed hash map; Order objects come from a pool
```

| Decision | Why |
|---|---|
| **Single-threaded engine** | No locks, no contention, fully deterministic, so the same input always gives the same output. This is the LMAX approach. |
| **Disruptor ring buffer** | Pre-allocated slots and sequence counters instead of a locked queue; producers never allocate. |
| **Journal before matching** | If the process dies, every command the engine acted on is on disk, so nothing is lost or double-applied. |
| **Group commit** | One write (and one fsync, if enabled) per batch instead of per command keeps durability affordable under load. |
| **CRC32C per record** | Torn writes from a crash and disk corruption are detected rather than replayed as garbage. |
| **Fail-stop on errors** | If journaling fails, the pipeline stops; carrying on would let the book and the journal disagree. |
| **Prices are `long` ticks** | Floating-point prices cause rounding errors, which is unacceptable for money. |
| **Array of price levels indexed by tick** | Finding a price level is one array access, rather than an O(log n) tree lookup. |
| **Intrusive doubly linked lists** | O(1) add, O(1) cancel from anywhere in the queue, and no list-node allocations. |
| **Object pool for orders** | No garbage on the hot path, so no GC pauses spiking latency. |

## Testing

**472 tests**, all passing:

- **Matching engine (335):** scenario and component tests for every rule, plus 200 randomised
  differential runs (400,000 requests) checked against a deliberately simple
  [reference order book](src/test/java/com/lowlatency/exchange/core/ReferenceOrderBook.java)
- **Journal (20):** round trips, segment rolling, torn final records, flipped bits, sequence gaps,
  corruption in older segments
- **Pipeline (117):**
  - 4 threads send 10,000 random commands at once, then the journal is replayed into fresh engines,
    and every event and every book must match the live run (8 seeds)
  - restart recovery, torn-tail recovery with the sequence continuing correctly, fsync mode with
    many small segments
  - a race-condition regression test repeated 100 times

## Build and run

Requires JDK 21 or newer.

```bash
./mvnw test          # macOS / Linux
mvnw.cmd test        # Windows
```

## Roadmap

| Stage | | |
|---|---|---|
| 1 | Order book + matching engine | ✅ |
| 2 | Sequencer, write-ahead journal, crash recovery, deterministic replay | ✅ |
| 3 | TCP gateway, binary protocol, risk checks | |
| 4 | Market data feed + live web dashboard | |
| 5 | Python trading bots + leaderboard; SQL trade ledger | |
| 6 | JMH benchmarks, latency histograms, demo | |
