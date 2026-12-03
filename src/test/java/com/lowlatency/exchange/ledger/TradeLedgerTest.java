package com.lowlatency.exchange.ledger;

import com.lowlatency.exchange.core.EngineConfig;
import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;
import com.lowlatency.exchange.gateway.OrderIds;
import com.lowlatency.exchange.ledger.LedgerQueries.LeaderboardRow;
import com.lowlatency.exchange.marketdata.MarketDataServer;
import com.lowlatency.exchange.marketdata.MarketDataState;
import com.lowlatency.exchange.pipeline.BatchHook;
import com.lowlatency.exchange.pipeline.Exchange;
import com.lowlatency.exchange.pipeline.ExchangeConfig;
import com.lowlatency.exchange.pipeline.Instrument;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TradeLedgerTest {
    static final EngineConfig ENGINE = new EngineConfig(1, 10_000, 100_000, true);
    static final List<Instrument> INSTRUMENTS = List.of(new Instrument(0, "AAA", ENGINE), new Instrument(1, "BBB", ENGINE));
    static final List<String> NAMES = List.of("AAA", "BBB");

    @TempDir
    Path dir;

    final AtomicLong clock = new AtomicLong(1_000_000);

    Path journal() {
        return dir.resolve("journal");
    }

    Path db() {
        return dir.resolve("ledger.db");
    }

    /** Runs an exchange session against the ledger file, then closes both. */
    TradeLedger session(SessionBody body) throws Exception {
        TradeLedger ledger = TradeLedger.open(db(), NAMES);
        ExchangeConfig config = new ExchangeConfig(INSTRUMENTS, journal(), 1 << 20, false, 1024, false);
        // each command sequenced gets a time 1 second after the previous one
        try (Exchange exchange = new Exchange(config, id -> ExecutionListener.NO_OP, () -> clock.addAndGet(1_000),
                BatchHook.NONE, ledger.listeners())) {
            exchange.start();
            body.run(exchange);
        }
        ledger.awaitWritten(10, TimeUnit.SECONDS);
        assertNull(ledger.failure());
        return ledger;
    }

    interface SessionBody {
        void run(Exchange exchange) throws Exception;
    }

    static void limit(Exchange ex, int symbol, long client, long clientOrderId, Side side, long price, long qty) {
        ex.submitOrder(symbol, OrderIds.internal(client, clientOrderId), client, side, OrderType.LIMIT,
                TimeInForce.GTC, price, 0, qty);
    }

    /** c1 buys 10 @ 100 from c2, then c3 lifts 5 @ 110 from c2. Last price 110. */
    void threeClientSession(Exchange ex) {
        limit(ex, 0, 2, 1, Side.SELL, 100, 10);
        limit(ex, 0, 1, 1, Side.BUY, 100, 10);
        limit(ex, 0, 2, 2, Side.SELL, 110, 5);
        limit(ex, 0, 3, 1, Side.BUY, 110, 5);
    }

    @Test
    void recordsEachTradeWithBothSidesAndTheJournalTimestamp() throws Exception {
        try (TradeLedger ledger = session(this::threeClientSession)) {
            List<List<Object>> rows = query("SELECT trade_id, sequence, executed_at, price, quantity, buyer_id, seller_id, "
                    + "buy_order_id, sell_order_id, aggressor FROM trades ORDER BY trade_id");
            assertEquals(2, rows.size());
            assertEquals(List.of(1L, 2L, 1_002_000L, 100L, 10L, 1L, 2L,
                    OrderIds.internal(1, 1), OrderIds.internal(2, 1), "BUY"), rows.get(0));
            assertEquals(List.of(2L, 4L, 1_004_000L, 110L, 5L, 3L, 2L,
                    OrderIds.internal(3, 1), OrderIds.internal(2, 2), "BUY"), rows.get(1));
        }
    }

    @Test
    void leaderboardMarksPositionsToTheLastTrade() throws Exception {
        try (TradeLedger ledger = session(this::threeClientSession)) {
            ledger.queries().setParticipantName(1, "Maker \"One\"");
            List<LeaderboardRow> board = ledger.queries().leaderboard(10);
            // c1: -1000 + 10 x 110 = +100   c3: -550 + 5 x 110 = 0   c2: +1550 - 15 x 110 = -100
            assertEquals(List.of(
                    new LeaderboardRow(1, 1, "Maker \"One\"", 100, 1_100, 10, 1),
                    new LeaderboardRow(2, 3, "client 3", 0, 550, 5, 1),
                    new LeaderboardRow(3, 2, "client 2", -100, 1_650, 15, 2)), board);
            assertTrue(ledger.queries().leaderboardJson(1).contains("\"name\":\"Maker \\\"One\\\"\""));
            assertEquals(0, ledger.queries().positionMismatches());
        }
    }

    @Test
    void tiedClientsShareARank() throws Exception {
        try (TradeLedger ledger = session(ex -> {
            limit(ex, 0, 1, 1, Side.SELL, 100, 1);
            limit(ex, 0, 2, 1, Side.BUY, 100, 1);
        })) {
            List<LeaderboardRow> board = ledger.queries().leaderboard(10);
            assertEquals(1, board.get(0).rank());
            assertEquals(1, board.get(1).rank());
        }
    }

    @Test
    void clientTradesShowSideAndLiquidityFromThatClientsView() throws Exception {
        try (TradeLedger ledger = session(this::threeClientSession)) {
            String json = ledger.queries().clientTradesJson(2, 10);
            assertEquals("{\"client\":2,\"trades\":["
                    + "{\"symbol\":0,\"id\":2,\"time\":1004000,\"side\":\"SELL\",\"price\":110,\"qty\":5,\"liquidity\":\"maker\"},"
                    + "{\"symbol\":0,\"id\":1,\"time\":1002000,\"side\":\"SELL\",\"price\":100,\"qty\":10,\"liquidity\":\"maker\"}]}",
                    json);
            assertTrue(ledger.queries().clientTradesJson(1, 10).contains("\"side\":\"BUY\",\"price\":100,\"qty\":10,\"liquidity\":\"taker\""));
        }
    }

    @Test
    void symbolSummaryAggregatesPerSymbol() throws Exception {
        try (TradeLedger ledger = session(this::threeClientSession)) {
            assertEquals("{\"symbols\":["
                    + "{\"symbol\":0,\"name\":\"AAA\",\"trades\":2,\"volume\":15,\"notional\":1550,\"buyVolume\":15,"
                    + "\"vwap\":103.33,\"low\":100,\"high\":110},"
                    + "{\"symbol\":1,\"name\":\"BBB\",\"trades\":0,\"volume\":0,\"notional\":0,\"buyVolume\":0}]}",
                    ledger.queries().symbolSummaryJson());
        }
    }

    @Test
    void randomTradingKeepsPositionsEqualToAFullAggregate() throws Exception {
        Random random = new Random(42);
        try (TradeLedger ledger = session(ex -> {
            for (int i = 1; i <= 5_000; i++) {
                long client = 1 + random.nextInt(6);
                limit(ex, random.nextInt(2), client, i, random.nextBoolean() ? Side.BUY : Side.SELL,
                        95 + random.nextInt(11), 1 + random.nextInt(20));
            }
        })) {
            assertTrue(ledger.queries().tradeCount() > 1_000, "expected plenty of trades");
            assertEquals(0, ledger.queries().positionMismatches());
            // P&L is zero-sum: every tick one client makes, another loses
            long total = ledger.queries().leaderboard(100).stream().mapToLong(LeaderboardRow::pnl).sum();
            assertEquals(0, total);
        }
    }

    @Test
    void restartingDoesNotDuplicateTradesAndKeepsAppending() throws Exception {
        session(this::threeClientSession).close();
        try (TradeLedger ledger = session(ex -> {
            limit(ex, 0, 4, 1, Side.SELL, 120, 1);
            limit(ex, 0, 1, 2, Side.BUY, 120, 1);
        })) {
            assertEquals(2, ledger.lastStoredTradeIdAtOpen(0));
            assertEquals(3, ledger.queries().tradeCount());
            assertEquals(0, ledger.queries().positionMismatches());
        }
    }

    @Test
    void aDeletedLedgerIsRebuiltIdenticallyFromTheJournal() throws Exception {
        Random random = new Random(7);
        List<List<Object>> original;
        try (TradeLedger ledger = session(ex -> {
            for (int i = 1; i <= 2_000; i++) {
                limit(ex, random.nextInt(2), 1 + random.nextInt(4), i,
                        random.nextBoolean() ? Side.BUY : Side.SELL, 98 + random.nextInt(5), 1 + random.nextInt(9));
            }
        })) {
            original = query("SELECT * FROM trades ORDER BY symbol_id, trade_id");
        }
        assertFalse(original.isEmpty());
        Files.delete(db());
        Files.deleteIfExists(dir.resolve("ledger.db-wal"));
        Files.deleteIfExists(dir.resolve("ledger.db-shm"));

        clock.set(0); // the rebuilt rows must carry journal timestamps, not the new clock
        try (TradeLedger rebuilt = session(ex -> {
        })) {
            assertEquals(0, rebuilt.lastStoredTradeIdAtOpen(0));
            assertEquals(original, query("SELECT * FROM trades ORDER BY symbol_id, trade_id"));
            assertEquals(0, rebuilt.queries().positionMismatches());
        }
    }

    @Test
    void httpEndpointsServeTheLeaderboardAndValidateInput() throws Exception {
        try (TradeLedger ledger = session(this::threeClientSession)) {
            MarketDataServer server = new MarketDataServer(new MarketDataState(NAMES), () -> 0, 0);
            LedgerApi.register(server, ledger.queries());
            server.start();
            try {
                HttpClient http = HttpClient.newHttpClient();
                String base = "http://localhost:" + server.port();

                HttpResponse<String> named = http.send(HttpRequest.newBuilder(URI.create(base + "/api/participants?id=3&name=Momentum-1"))
                        .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(200, named.statusCode());

                String board = http.send(HttpRequest.newBuilder(URI.create(base + "/api/leaderboard?limit=2")).build(),
                        HttpResponse.BodyHandlers.ofString()).body();
                assertEquals("{\"leaderboard\":["
                        + "{\"rank\":1,\"client\":1,\"name\":\"client 1\",\"pnl\":100,\"exposure\":1100,\"volume\":10,\"fills\":1},"
                        + "{\"rank\":2,\"client\":3,\"name\":\"Momentum-1\",\"pnl\":0,\"exposure\":550,\"volume\":5,\"fills\":1}]}", board);

                assertEquals(400, status(http, base + "/api/participants?id=3&name=", "POST"));
                assertEquals(400, status(http, base + "/api/participants?id=-1&name=x", "POST"));
                assertEquals(405, status(http, base + "/api/participants?id=3&name=x", "GET"));
                assertEquals(400, status(http, base + "/api/trades?client=abc", "GET"));
                assertEquals(200, status(http, base + "/api/trades?client=2", "GET"));
                assertEquals(200, status(http, base + "/api/ledger/symbols", "GET"));
            } finally {
                server.close();
            }
        }
    }

    static int status(HttpClient http, String url, String method) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url));
        request = method.equals("POST") ? request.POST(HttpRequest.BodyPublishers.noBody()) : request.GET();
        return http.send(request.build(), HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    List<List<Object>> query(String sql) throws Exception {
        List<List<Object>> rows = new ArrayList<>();
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db());
             Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            int columns = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                List<Object> row = new ArrayList<>();
                for (int i = 1; i <= columns; i++) {
                    Object value = rs.getObject(i);
                    row.add(value instanceof Integer n ? Long.valueOf(n) : value);
                }
                rows.add(row);
            }
        }
        return rows;
    }
}
