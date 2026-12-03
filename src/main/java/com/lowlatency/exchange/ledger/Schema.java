package com.lowlatency.exchange.ledger;

import java.util.List;

/**
 * Ledger tables. Plain SQL that also runs on PostgreSQL apart from the SQLite pragmas set on connect.
 *
 * <pre>
 *  symbols        symbol_id -> name
 *  participants   client_id -> display name (optional, set over HTTP by bots)
 *  trades         one row per execution, keyed by (symbol_id, trade_id), stamped with the journal
 *                 sequence and timestamp of the order that caused it
 *  positions      running position, cash and volume per (client, symbol), updated in the same
 *                 transaction as the trade insert, so it always equals an aggregate over trades
 * </pre>
 *
 * Money columns are integers: prices are ticks, cash is ticks x quantity.
 */
final class Schema {
    private Schema() {
    }

    static final List<String> STATEMENTS = List.of(
            """
            CREATE TABLE IF NOT EXISTS symbols (
                symbol_id   INTEGER PRIMARY KEY,
                name        TEXT    NOT NULL
            )""",
            """
            CREATE TABLE IF NOT EXISTS participants (
                client_id   INTEGER PRIMARY KEY,
                name        TEXT    NOT NULL
            )""",
            """
            CREATE TABLE IF NOT EXISTS trades (
                symbol_id     INTEGER NOT NULL REFERENCES symbols(symbol_id),
                trade_id      INTEGER NOT NULL,
                sequence      INTEGER NOT NULL,
                executed_at   INTEGER NOT NULL,
                price         INTEGER NOT NULL CHECK (price > 0),
                quantity      INTEGER NOT NULL CHECK (quantity > 0),
                buyer_id      INTEGER NOT NULL,
                seller_id     INTEGER NOT NULL,
                buy_order_id  INTEGER NOT NULL,
                sell_order_id INTEGER NOT NULL,
                aggressor     TEXT    NOT NULL CHECK (aggressor IN ('BUY', 'SELL')),
                PRIMARY KEY (symbol_id, trade_id)
            )""",
            "CREATE INDEX IF NOT EXISTS trades_by_buyer ON trades(buyer_id, executed_at)",
            "CREATE INDEX IF NOT EXISTS trades_by_seller ON trades(seller_id, executed_at)",
            "CREATE INDEX IF NOT EXISTS trades_by_time ON trades(executed_at)",
            """
            CREATE TABLE IF NOT EXISTS positions (
                client_id   INTEGER NOT NULL,
                symbol_id   INTEGER NOT NULL REFERENCES symbols(symbol_id),
                position    INTEGER NOT NULL,
                cash        INTEGER NOT NULL,
                volume      INTEGER NOT NULL,
                fills       INTEGER NOT NULL,
                PRIMARY KEY (client_id, symbol_id)
            )""");
}
