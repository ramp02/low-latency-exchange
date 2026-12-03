# Order Entry Protocol

Binary protocol over TCP. Any language that can open a socket and pack big-endian integers can
trade on the exchange.

## Framing

Every message, in both directions, is one frame:

```
+----------------+--------------+-------------------+
| length: uint16 | type: uint8  | fields            |
+----------------+--------------+-------------------+
```

- `length` counts the type byte plus the fields (not itself). Maximum 256.
- All integers are **big-endian**. `int` = 4 bytes, `long` = 8 bytes, `byte` = 1 byte.
- Prices are integer **ticks**, never floating point.

## Session rules

1. The first message on a connection must be `LOGON`. Anything else closes the connection.
2. A client ID may have only one live connection.
3. Malformed frames, wrong lengths and unknown message types close the connection.
4. **Cancel-on-disconnect:** when a connection closes for any reason, every open order of that
   client, on every symbol, is cancelled.
5. Client order IDs belong to the client: two clients may both use ID `1`. Valid range is
   `1 .. 4,294,967,295`.

## Enumerations

| Field | Values |
|---|---|
| side | 0 = BUY, 1 = SELL |
| orderType | 0 = LIMIT, 1 = MARKET, 2 = STOP_MARKET, 3 = STOP_LIMIT |
| timeInForce | 0 = GTC, 1 = IOC, 2 = FOK |
| liquidity | 0 = maker (your order was resting), 1 = taker (your order was incoming) |

## Client to exchange

### LOGON (type 1), 9 bytes
| Field | Type | |
|---|---|---|
| clientId | long | 1 .. 2,147,483,647 |

### NEW_ORDER (type 2), 40 bytes
| Field | Type | |
|---|---|---|
| clientOrderId | long | |
| symbolId | int | |
| side | byte | |
| orderType | byte | |
| timeInForce | byte | |
| price | long | ignored for MARKET and STOP_MARKET |
| stopPrice | long | used only by stop orders |
| quantity | long | |

### CANCEL (type 3), 13 bytes
| Field | Type |
|---|---|
| clientOrderId | long |
| symbolId | int |

### MODIFY (type 4), 29 bytes
| Field | Type | |
|---|---|---|
| clientOrderId | long | |
| symbolId | int | |
| newPrice | long | |
| newQuantity | long | remaining quantity after the change |

Reducing quantity at the same price keeps queue position. Any other change moves the order to the
back of the queue, and a new price that crosses the spread trades immediately.

## Exchange to client

### LOGON_ACK (type 101)
`clientId: long`

### LOGON_REJECTED (type 102)
`reason: byte` (1 = invalid client ID, 2 = client already connected elsewhere, 3 = already logged on). The connection is then closed.

### ORDER_ACCEPTED (type 103)
`clientOrderId: long, symbolId: int, side: byte, orderType: byte, price: long, quantity: long`

### ORDER_REJECTED (type 104)
`clientOrderId: long, symbolId: int, reason: byte`

| reason | meaning |
|---|---|
| 0 | INVALID_ORDER (missing or unknown side, type or time in force) |
| 1 | INVALID_QUANTITY |
| 2 | PRICE_OUT_OF_BAND |
| 3 | INVALID_STOP_PRICE |
| 4 | DUPLICATE_ORDER_ID |
| 5 | UNKNOWN_ORDER |
| 6 | NOT_MODIFIABLE (pending stops cannot be modified) |
| 7 | POOL_EXHAUSTED |
| 8 | RISK_MAX_QUANTITY |
| 9 | RISK_MAX_NOTIONAL |
| 10 | RISK_PRICE_COLLAR |
| 11 | RISK_POSITION_LIMIT |
| 12 | UNKNOWN_SYMBOL |
| 13 | INVALID_CLIENT_ORDER_ID |

### FILL (type 105)
`clientOrderId: long, symbolId: int, tradeId: long, side: byte, price: long, quantity: long, liquidity: byte`

Both sides of a trade receive a FILL with the same `tradeId`.

### ORDER_CANCELLED (type 106)
`clientOrderId: long, symbolId: int, remainingQuantity: long, reason: byte`

| reason | meaning |
|---|---|
| 0 | USER_REQUESTED |
| 1 | IOC_REMAINDER |
| 2 | FOK_NOT_FILLABLE |
| 3 | NO_LIQUIDITY (market order ran out of opposite orders) |
| 4 | SELF_TRADE_PREVENTION (your resting order would have traded with your own incoming order) |
| 5 | MASS_CANCEL |

### ORDER_MODIFIED (type 107)
`clientOrderId: long, symbolId: int, price: long, quantity: long`

### STOP_TRIGGERED (type 108)
`clientOrderId: long, symbolId: int`

## Example

Client 7 buys 10 at 100 on symbol 0 (hex, spaces added for readability):

```
00 28                     length 40
02                        NEW_ORDER
00 00 00 00 00 00 00 01   clientOrderId 1
00 00 00 00               symbolId 0
00 00 00                  BUY, LIMIT, GTC
00 00 00 00 00 00 00 64   price 100
00 00 00 00 00 00 00 00   stopPrice 0
00 00 00 00 00 00 00 0a   quantity 10
```

In Python: `struct.pack(">Hbqibbbqqq", 40, 2, 1, 0, 0, 0, 0, 100, 0, 10)`

## Market data (WebSocket)

Market data is published separately from order entry, as JSON over a WebSocket at
`ws://host:8080/ws`. It is read-only: anything a client sends is ignored.

Every frame is a JSON array of messages. The first frame after connecting is a full snapshot (the
symbol list, then book, trades, candles and stats for every symbol). After that, one frame is sent
every 50 ms holding everything that changed since the previous one.

| `type` | Fields | Notes |
|---|---|---|
| `symbols` | `decimals`, `candleMillis`, `symbols: [{id, name}]` | Prices are integer ticks; divide by 10^`decimals` to display |
| `book` | `symbol`, `bids: [[price, qty], ...]`, `asks: [[price, qty], ...]` | Top 10 levels per side, best first. Replaces the previous book |
| `trades` | `symbol`, `trades: [{id, time, side, price, qty}, ...]` | Newest first. `side` is the aggressor's side. De-duplicate by `id` |
| `candles` | `symbol`, `candles: [{t, o, h, l, c, v}, ...]` | `t` is the bucket start in epoch ms. Upsert by `t` |
| `stats` | `symbol`, `trades`, `volume`, and once traded: `last`, `open`, `high`, `low`, `vwap` | Since the server started |

A message in the snapshot may be repeated in the next update; the de-duplication rules above make
that harmless. If a client's connection cannot keep up, updates are skipped for it rather than
queued, and the next book message brings it back in line.

HTTP endpoints return the same JSON: `GET /api/symbols`, `GET /api/book/{symbolId}`, and
`GET /api/stats` (stats for every symbol plus `droppedUpdates` and `clients`).

## Trade ledger (HTTP)

| Endpoint | Returns |
|---|---|
| `GET /api/leaderboard?limit=20` | `leaderboard: [{rank, client, name, pnl, exposure, volume, fills}]`, P&L marked to each symbol's last trade |
| `GET /api/trades?client=7&limit=50` | that client's fills, newest first: `{symbol, id, time, side, price, qty, liquidity}` |
| `GET /api/ledger/symbols` | per symbol: `trades`, `volume`, `notional`, `buyVolume`, and once traded `vwap`, `low`, `high` |
| `POST /api/participants?id=7&name=MM-1` | sets the name shown on the leaderboard (1 to 32 printable characters) |

Money values (`pnl`, `exposure`, `notional`) are ticks x quantity, so divide by 10^`decimals` like prices.
