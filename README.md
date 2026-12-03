# Low-Latency Exchange

An electronic stock exchange built from scratch in Java: a single-threaded, allocation-free
matching engine with price-time priority, designed the way real exchange cores are built.

> **Status:** Stage 1 of 6 complete: the order book and matching engine.
> Next: sequencer, event journal and deterministic replay.

## What works today

- **Order types:** limit, market, stop-market, stop-limit
- **Time in force:** GTC (rests on the book), IOC (fill what you can, cancel the rest), FOK (all or nothing)
- **Cancel and modify:** reducing quantity keeps queue position; changing price or adding quantity loses it
- **Stop cascades:** a triggered stop can move the price and trigger further stops
- **Validation:** price bands, quantity checks, duplicate IDs, unknown orders, pool capacity
- **Market data queries:** best bid/ask, depth by level, resting orders in fill order

## Design

```
submit / cancel / modify
          |
          v
 +--------------------------------------------------+
 |  MatchingEngine  (one thread, no locks)          |
 |                                                  |
 |   bids: BookSide            asks: BookSide       |
 |   PriceLevel[] by tick      PriceLevel[] by tick |
 |   + BitSet of occupied      + BitSet of occupied |
 |                                                  |
 |   each PriceLevel = intrusive FIFO linked list   |
 |   orderId -> Order: primitive-keyed hash map     |
 |   Order objects come from a pre-allocated pool   |
 +--------------------------------------------------+
          |
          v
 ExecutionListener: accepted, rejected, trade, cancelled, modified, stop triggered
```

| Decision | Why |
|---|---|
| **Single-threaded engine** | No locks, no contention, fully deterministic, so the same input always gives the same output. This is the LMAX approach. |
| **Prices are `long` ticks** | Floating-point prices cause rounding errors, which is unacceptable for money. |
| **Array of price levels indexed by tick** | Finding a price level is one array access, rather than an O(log n) tree lookup. |
| **BitSet of occupied levels** | When the best level empties, the next one is found by scanning 64 prices per CPU word. |
| **Intrusive doubly linked lists** | O(1) add, O(1) cancel from anywhere in the queue, and no list-node allocations. |
| **Object pool for orders** | No garbage on the hot path, so no GC pauses spiking latency. |
| **Primitive callbacks** | Reporting events allocates nothing. |

## Testing

**335 tests**, all passing:

- **135 scenario and component tests:** matching, priority, every order type, stops, cancel and modify edge cases, and the internal data structures
- **200 randomised differential tests:** each seed sends 2,000 random orders, cancels and modifies through both the engine and a deliberately simple [reference order book](src/test/java/com/lowlatency/exchange/core/ReferenceOrderBook.java). Every trade and the best prices after every step must match exactly. That's 400,000 requests per run, and every seed is reproducible.

## Build and run

Requires JDK 21 or newer.

```bash
./mvnw test          # macOS / Linux
mvnw.cmd test        # Windows
```

## Roadmap

| Stage | | |
|---|---|---|
| 1 | Order book + matching engine + tests | ✅ |
| 2 | Sequencer, event journal, deterministic replay | |
| 3 | TCP gateway, binary protocol, risk checks | |
| 4 | Market data feed + live web dashboard | |
| 5 | Python trading bots + leaderboard; SQL trade ledger | |
| 6 | JMH benchmarks, latency histograms, demo | |
