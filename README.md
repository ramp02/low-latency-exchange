# Low-Latency Exchange

An electronic stock exchange built from scratch in Java: a single-threaded, allocation-free
matching engine behind an LMAX Disruptor pipeline, a write-ahead journal for crash recovery,
pre-trade risk checks, a Netty TCP gateway speaking a compact binary protocol, and a live market
data feed with a web dashboard.

> **Status:** Stage 4 of 6 complete: matching engine, journal and recovery, risk checks, TCP gateway,
> market data and dashboard. Next: Python trading bots, a leaderboard and a SQL trade ledger.

![Live dashboard](docs/dashboard.png)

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

**Durability**
- Write-ahead journal with CRC32C per record, group commit and optional fsync
- Crash recovery: the journal is replayed on start, rebuilding books *and* risk state exactly
- Deterministic replay: the journal reproduces a live session event for event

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
 OutboundRouter   encode, find the owner's connection, hand the write to its I/O thread
      +
 MarketDataPublisher   trades now, dirty books snapshotted at end of batch
      |  tryNext(): never blocks the matching thread; full ring = drop + count
      v
 [ market data ring buffer ] -> MarketDataState (book, tape, candles, stats)
      |
      v
 MarketDataServer (Netty HTTP + WebSocket)   snapshot on connect, then one batched frame every 50 ms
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
| **Group commit** | One write (and one fsync, if enabled) per batch instead of per command keeps durability affordable under load. |
| **`clientId << 32 \| clientOrderId`** | Global order IDs without a mapping table; the owner of any event is found with one shift. |
| **Mass cancel journaled before the session is released** | A client that reconnects can never have new orders sequenced ahead of the cancel of its old ones. |
| **Market data never back-pressures matching** | Trading must not slow down because a browser is slow. A separate ring with `tryNext()` means the worst case is a dropped update, and a dropped book snapshot is retried at the next batch end. |
| **Conflate books, push on a timer** | A busy book changes thousands of times a second; a screen needs about 20 frames. Snapshotting once per batch and pushing every 50 ms keeps the feed cheap at any load. |
| **Prices are `long` ticks** | Floating-point prices cause rounding errors, which is unacceptable for money. |
| **Array of price levels indexed by tick** | Finding a price level is one array access, rather than an O(log n) tree lookup. |
| **Intrusive doubly linked lists + object pool** | O(1) cancel and no garbage on the hot path, so no GC pauses spiking latency. |

## Testing

**638 tests**, all passing:

- **Matching engine (444):** every rule and edge case, plus 300 randomised differential runs
  (600,000 requests) against a deliberately simple
  [reference order book](src/test/java/com/lowlatency/exchange/core/ReferenceOrderBook.java),
  100 of them with three clients and self-trade prevention on
- **Journal (20):** round trips, segment rolling, torn writes, flipped bits, sequence gaps
- **Pipeline (117):** multi-threaded live sessions replayed and compared event for event, restart
  and torn-tail recovery, and a race-condition regression test repeated 100 times
- **Risk (26):** every limit, exposure tracking through fills, cancels and modifies, and risk state
  rebuilt correctly after a restart
- **Gateway (15):** real TCP clients: trading between clients, all rejection paths, session rules,
  malformed input, cancel-on-disconnect, and 8 concurrent clients sending 4,000 orders
- **Market data (16):** candles, stats, tape and JSON output; a full ring dropping updates without
  blocking and then recovering; conflation; recovered books published on restart without replaying
  old trades; and end to end: orders in over TCP, trades and books out over a real WebSocket and HTTP

## Build and run

Requires JDK 21 or newer.

```bash
./mvnw test                                # run the tests (mvnw.cmd on Windows)
./mvnw package -DskipTests                 # build target/exchange-server.jar
java -jar target/exchange-server.jar 9000 journal 8080
```

The server takes orders on port 9000 with three symbols (0 = ALPHA, 1 = BETA, 2 = GAMMA) and serves
the dashboard at http://localhost:8080. Restart it with the same journal directory and every book
comes back as it was.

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
| 5 | Python trading bots + leaderboard; SQL trade ledger | |
| 6 | JMH benchmarks, latency histograms, demo | |
