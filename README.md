# Low-Latency Exchange

An electronic stock exchange built from scratch in Java: a single-threaded, allocation-free
matching engine behind an LMAX Disruptor pipeline, a write-ahead journal for crash recovery,
pre-trade risk checks, a Netty TCP gateway speaking a compact binary protocol, a live market
data feed with a web dashboard, a SQL trade ledger, and a population of Python trading bots that
compete on a live P&L leaderboard.

**13.2 million orders/s** through the matching engine with **zero allocation** per order, a full
pipeline (sequencing, journal, risk, matching) at **0.7 µs median latency under 500,000 orders/s**, and
**296 µs median wire to wire over TCP at 50,000 orders/s**, all measured with JMH and
coordinated-omission-corrected HdrHistogram on a 4-core laptop. [Benchmarks and caveats](docs/BENCHMARKS.md).

A machine-learning client, [quantlab](https://github.com/ramp02/quant-research-platform), records
this exchange's market data, learns to predict the next 5 seconds from it, and trades the
predictions live against the exchange over its binary protocol.

![Live dashboard with 12 bots trading](docs/demo.gif)

## What works today

**Trading**
- **Order types:** limit, market, stop-market, stop-limit
- **Time in force:** GTC (rests on the book), IOC (fill what you can, cancel the rest), FOK (all or nothing)
- **Cancel and modify:** reducing quantity keeps queue position; changing price or adding quantity loses it
- **Self-trade prevention:** a client's incoming order cancels its own resting orders instead of trading with them
- **Many symbols:** each instrument has its own independent book

**Risk (checked before every order reaches the book)**
- Maximum quantity and maximum notional (price x quantity) per order
- Price collar: limit prices too far from the last trade are refused (fat-finger protection)
- Position limits per client, counting open orders as if they all fill

**Network**
- [Binary order-entry protocol](docs/PROTOCOL.md) over TCP, usable from any language
- Logon with one session per client, strict validation, malformed input closes the connection
- Cancel-on-disconnect: a dropped connection cancels all of that client's orders
- Client order IDs are per client, mapped to global IDs with no lookup table

**Market data**
- Live feed over WebSocket: top 10 levels per side, trade tape, 5 second OHLCV candles, session stats (open, high, low, VWAP, volume)
- Published from the matching thread through a second ring buffer that never blocks it: if the feed falls behind, updates are dropped and counted, never queued without limit
- Conflation: one book snapshot per symbol per matching batch, however many orders the batch held
- Web dashboard (no frameworks, no CDN): candlestick and volume chart, order book ladder with depth bars, depth chart, trade tape
- REST endpoints: `/api/symbols`, `/api/book/{id}`, `/api/stats`

**Trade ledger (SQL)**
- Every trade written to SQLite (`trades`), with both client IDs and the journal sequence and timestamp of the order that caused it
- Per-client positions, cash and volume kept up to date with `INSERT ... ON CONFLICT DO UPDATE` in the same transaction as each trade
- Leaderboard query: CTEs, a join to each symbol's last trade price, and `RANK()` as a window function
- Derived from the journal, never the other way round: delete the database and the next start rebuilds it exactly
- Endpoints: `/api/leaderboard`, `/api/trades?client=ID`, `/api/ledger/symbols`

**Trading bots (Python, standard library only)**
- [Client library](bots/tradingbots): binary protocol, order and position tracking, and a hand-written WebSocket client for market data
- Five strategies trading three symbols at once:

  | Bot | Idea |
  |---|---|
  | Market maker | Quotes both sides around a smoothed price, skews quotes against its inventory, earns the spread |
  | Fundamental | Sees a hidden "fair value" random walk; trades when the market is far enough from it |
  | Momentum | EMA crossover on trade prices; follows trends |
  | Mean reversion | Z-score of the price against its recent average; fades large moves |
  | Noise | Random orders, like the uninformed flow in real markets |

- `run_bots.py` starts 12 of them, each with its own TCP session, and checks at the end that every bot's own fill count matches the ledger and that P&L sums to zero across participants

**Durability**
- Write-ahead journal in memory-mapped segments, with CRC32C per record, group commit and optional fsync
- Crash recovery: the journal is replayed on start, rebuilding books *and* risk state exactly
- Deterministic replay: the journal reproduces a live session event for event

## Performance

![Latency percentiles](docs/latency.png)

| What | Result |
|---|---|
| Matching engine, JMH | **13.2M ops/s** (12.1M with 50% aggressive orders), **0 bytes allocated per op**, 0 GCs |
| One engine call | p50 0.1 µs, p99 0.3 µs, p99.99 1.1 µs |
| Journal encode + CRC32C, JMH | 28 ns per command |
| Full pipeline throughput | 2.3 to 3.9M commands/s (sequencer + journal + risk + engine) |
| Full pipeline @ 500k orders/s | p50 0.7 µs, p90 1.2 µs (median 9.9 µs before the journal was memory-mapped) |
| TCP round trip @ 50k orders/s | p50 296 µs, p90 551 µs, p99 1.0 ms |
| Journal batch on the laptop's hard disk, 500/s for 60 s | p50 0.7 µs, p99 19 µs, max 5.5 ms (with `write` before the fix: p99 492 ms, max 953 ms) |

Load is offered at a fixed rate and every order is timed from when it was *scheduled* to be sent,
so stalls are charged to every order they delay (no coordinated omission). The tails (p99 and up)
on this Windows laptop are dominated by OS scheduling jitter and vary between runs; the
[benchmark write-up](docs/BENCHMARKS.md) has the full tables, raw histograms and caveats.

**What benchmarking and the trading bots found.** Three real problems that every test had passed:
- A **250 ms stall every 256 MB of journal**: rolling to a new segment fsynced the old one on the
  sequencer thread. Moved to a background thread: p99 at 500k orders/s went from 162 ms to 0.14 ms.
- The gateway **flushed every response separately** (one cross-thread task and one system call per
  message), so one connection could not sustain 50k orders/s. Responses now go through a lock-free
  queue per connection, drained and flushed once per batch: from falling seconds behind to a
  296 µs median.
- **Pauses of up to 1.8 s, several times a minute, under the 12 trading bots.** With the journal on
  the laptop's hard disk, Windows sometimes held a 72-byte journal `write` for over a second, and the
  sequencer makes that call before anything is matched. Java Flight Recorder pointed at the call; a
  small test program showed it happens on the hard disk and not the SSD. The journal now copies each
  batch into a memory-mapped segment that is already faulted in (no system call), and a background
  thread does everything that waits for the disk. Under the same bot load, a probe order's p99 round
  trip went from 472 ms to 2.2 ms and its worst from 857 ms to 14 ms; round trips over 100 ms went
  from 239 in four minutes to none. The same change took the pipeline's median latency on the SSD
  from 9.9 µs to 0.7 µs, because every batch had been waiting for a system call.
  [The investigation](docs/BENCHMARKS.md#4-a-pause-the-trading-bots-found).

## Architecture

```
 clients (any language)         [len][type][fields] over TCP
      |
      v
 Netty I/O threads      frame decoding, logon, validation, cancel-on-disconnect
      |  publish: claim a pre-allocated slot, fill it, publish (no locks, no allocation)
      v
 +------------------------- Disruptor ring buffer ---------------------------+
 +---------------------------------------------------------------------------+
      |
      v
 SequencerStage   sequence + timestamp -> journal -> flush at end of batch
      |           (the next stage only sees a batch after the flush: write-ahead for free)
      v
 MatchingStage    risk check -> MatchingEngine per symbol -> events
      |
      v
 OutboundRouter   encode, find the owner's connection, queue it (lock-free); the I/O thread
      +           drains the queue and flushes once, so busy periods share one system call
      +
 MarketDataPublisher   trades now, dirty books snapshotted at end of batch
      |  tryNext(): never blocks the matching thread; full ring = drop + count
      v
 [ market data ring buffer ] -> MarketDataState (book, tape, candles, stats)
      |
      v
 MarketDataServer (Netty HTTP + WebSocket)   snapshot on connect, then one batched frame every 50 ms
      +
 TradeLedger      also sees trades replayed during recovery; skips what it already has
      |  next(): back-pressure instead of dropping, a ledger must be complete
      v
 [ ledger ring buffer ] -> writer thread: one SQLite transaction per batch (trades + positions)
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
| **Risk on the matching thread** | Risk state depends only on the command stream, so replay rebuilds it exactly with no separate persistence, and checks never race with fills. |
| **Disruptor ring buffer** | Pre-allocated slots and sequence counters instead of a locked queue; producers never allocate. |
| **Journal before matching** | If the process dies, every command the engine acted on is on disk, so nothing is lost or double-applied. |
| **Group commit** | One copy into the journal (and one fsync, if enabled) per batch instead of per command keeps durability affordable under load. |
| **Memory-mapped journal, disk work in the background** | A `write` to the laptop's hard disk sometimes blocked for over a second, and every order waited behind it. Copying a batch into a segment that is already mapped and faulted in never waits for the disk; creating, forcing and trimming segments happen on a background thread. |
| **`clientId << 32 \| clientOrderId`** | Global order IDs without a mapping table; the owner of any event is found with one shift. |
| **Mass cancel journaled before the session is released** | A client that reconnects can never have new orders sequenced ahead of the cancel of its old ones. |
| **Market data never back-pressures matching** | Trading must not slow down because a browser is slow. A separate ring with `tryNext()` means the worst case is a dropped update, and a dropped book snapshot is retried at the next batch end. |
| **Conflate books, push on a timer** | A busy book changes thousands of times a second; a screen needs about 20 frames. Snapshotting once per batch and pushing every 50 ms keeps the feed cheap at any load. |
| **Ledger back-pressures, market data drops** | A dashboard that skips a frame is fine; a ledger missing a trade is wrong. So the ledger blocks if it ever falls a whole ring (64k trades) behind, which batched SQLite inserts never let happen in practice. |
| **Ledger derived from the journal** | The journal is the single source of truth. The ledger listens to replay too and skips trade IDs it already has, so a crash, a lost database or a schema change just means rebuilding it. |
| **Positions maintained incrementally** | The leaderboard reads a small `positions` table instead of scanning every trade. A test re-aggregates all trades in SQL and checks the two always agree. |
| **Batch the gateway's writes** | One `writeAndFlush` per message cost a thread hand-off and a system call each. A per-connection queue drained by one task means the cost is per batch under load, while a lone message is still sent immediately. |
| **Prices are `long` ticks** | Floating-point prices cause rounding errors, which is unacceptable for money. |
| **Array of price levels indexed by tick** | Finding a price level is one array access, rather than an O(log n) tree lookup. |
| **Intrusive doubly linked lists + object pool** | O(1) cancel and no garbage on the hot path, so no GC pauses spiking latency. |

## Testing

**667 Java tests and 32 Python tests**, all passing, run on every push by GitHub Actions:

- **Matching engine (444):** every rule and edge case, plus 300 randomised differential runs
  (600,000 requests) against a deliberately simple
  [reference order book](src/test/java/com/lowlatency/exchange/core/ReferenceOrderBook.java),
  100 of them with three clients and self-trade prevention on
- **Journal (26):** round trips, segment rolling, torn writes, flipped bits, sequence gaps, and the
  files a crash leaves behind (reserved space and a spare segment, read while the writer is still open)
- **Pipeline (119):** multi-threaded live sessions replayed and compared event for event, restart,
  torn-tail recovery and recovery from the files of a running exchange, a race-condition regression
  test repeated 100 times, and a Java Flight Recorder test that fails if journaling makes a single
  write system call
- **Risk (26):** every limit, exposure tracking through fills, cancels and modifies, and risk state
  rebuilt correctly after a restart
- **Gateway (18):** real TCP clients: trading between clients, all rejection paths, session rules,
  malformed input, cancel-on-disconnect, and 8 concurrent clients sending 4,000 orders; logons
  over 127.0.0.1 and ::1, and a connection through the machine's own network address refused
- **Market data (18):** candles, stats, tape and JSON output; a full ring dropping updates without
  blocking and then recovering; conflation; recovered books published on restart without replaying
  old trades; end to end: orders in over TCP, trades and books out over a real WebSocket and HTTP;
  and the dashboard reachable over both loopback addresses but not from the network
- **Listening addresses and command line (7):** loopback only by default, `--bind` honoured, a bind
  failing on its second address letting go of the first, and bad arguments refused with a usage line
- **Ledger (9):** P&L, ranks and positions checked against hand calculations; 5,000 random orders with
  positions re-aggregated from the trades table in SQL; restarts that add nothing twice; a deleted
  database rebuilt row for row from the journal; HTTP endpoints and input validation
- **Python (32):** protocol bytes against the spec, framing, the WebSocket client (RFC test vector,
  fragments, pings), order tracking, each strategy's decisions, and a live test that runs the real
  server jar, trades with all 12 bots, kills the server, restarts it, deletes the ledger, restarts
  again, and checks the leaderboard is identical each time

## Build and run

Requires JDK 21 or newer.

```bash
./mvnw test                                # run the tests (mvnw.cmd on Windows)
./mvnw package -DskipTests                 # build target/exchange-server.jar
java -jar target/exchange-server.jar 9000 journal 8080 ledger.db
python bots/run_bots.py --seconds 120     # in a second terminal: 12 bots trade for two minutes
```

The server takes orders on port 9000 with three symbols (0 = ALPHA, 1 = BETA, 2 = GAMMA), serves
the dashboard and leaderboard at http://localhost:8080 and keeps the trade ledger in `ledger.db`.
Restart it with the same journal directory and every book comes back as it was.

Only programs on the same machine can connect: the server listens on 127.0.0.1 and ::1, not on the
network. Logon has no password and nothing is encrypted, so anyone who could reach the order port
could trade; add `--bind 0.0.0.0` (every IPv4 interface) only on a network you trust.

Python tests: `python -m unittest discover -s bots/tests -t bots` (the live test needs the jar built).

Benchmarks (see [docs/BENCHMARKS.md](docs/BENCHMARKS.md)):

```bash
./mvnw -P bench package                       # also builds target/benchmarks.jar
java -jar target/benchmarks.jar -prof gc      # JMH: engine throughput and allocation
java -cp target/benchmarks.jar com.lowlatency.exchange.bench.LatencyHarness   # HdrHistogram latency runs
```

Minimal Python client:

```python
import socket, struct

s = socket.create_connection(("localhost", 9000))
s.sendall(struct.pack(">Hbq", 9, 1, 7))                                    # LOGON as client 7
s.sendall(struct.pack(">Hbqibbbqqq", 40, 2, 1, 0, 0, 0, 0, 100, 0, 10))    # buy 10 @ 100
```

## Roadmap

| Stage | | |
|---|---|---|
| 1 | Order book + matching engine | ✅ |
| 2 | Sequencer, write-ahead journal, crash recovery, deterministic replay | ✅ |
| 3 | TCP gateway, binary protocol, pre-trade risk, self-trade prevention | ✅ |
| 4 | Market data feed + live web dashboard | ✅ |
| 5 | Python trading bots + leaderboard; SQL trade ledger | ✅ |
| 6 | JMH benchmarks, latency histograms, demo | ✅ |

## Licence

[MIT](LICENSE)
