package com.lowlatency.exchange.ledger;

import com.lowlatency.exchange.util.Json;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * Read side of the ledger, on its own connection. In WAL mode SQLite lets these queries run while
 * the writer thread is inserting, each seeing a consistent snapshot.
 *
 * <p>Methods are synchronized because a JDBC connection is not safe to share between threads; the
 * web server calls them from its I/O threads, a few times a second at most.
 */
public final class LedgerQueries implements AutoCloseable {

    /**
     * P&amp;L per client, marked to market at each symbol's last trade price.
     * <pre>
     *   P&amp;L = cash + position x last price      (cash: + for sells, - for buys)
     * </pre>
     * Ranked with a window function so tied clients share a rank.
     */
    static final String LEADERBOARD = """
            WITH last_price AS (
                SELECT t.symbol_id, t.price
                FROM trades t
                JOIN (SELECT symbol_id, MAX(trade_id) AS trade_id FROM trades GROUP BY symbol_id) latest
                  ON latest.symbol_id = t.symbol_id AND latest.trade_id = t.trade_id
            ),
            marked AS (
                SELECT p.client_id,
                       p.cash + p.position * lp.price AS pnl,
                       ABS(p.position * lp.price)     AS exposure,
                       p.volume,
                       p.fills
                FROM positions p
                JOIN last_price lp ON lp.symbol_id = p.symbol_id
            ),
            totals AS (
                SELECT client_id, SUM(pnl) AS pnl, SUM(exposure) AS exposure,
                       SUM(volume) AS volume, SUM(fills) AS fills
                FROM marked
                GROUP BY client_id
            )
            SELECT RANK() OVER (ORDER BY t.pnl DESC)          AS rank,
                   t.client_id,
                   COALESCE(pa.name, 'client ' || t.client_id) AS name,
                   t.pnl, t.exposure, t.volume, t.fills
            FROM totals t
            LEFT JOIN participants pa ON pa.client_id = t.client_id
            ORDER BY rank, t.client_id
            LIMIT ?""";

    /** Activity per symbol: trade count, volume, VWAP and the price range. */
    static final String SYMBOL_SUMMARY = """
            SELECT s.symbol_id, s.name,
                   COUNT(t.trade_id)                                   AS trades,
                   COALESCE(SUM(t.quantity), 0)                        AS volume,
                   COALESCE(SUM(t.price * t.quantity), 0)              AS notional,
                   ROUND(1.0 * SUM(t.price * t.quantity) / SUM(t.quantity), 2) AS vwap,
                   MIN(t.price) AS low, MAX(t.price) AS high,
                   SUM(CASE WHEN t.aggressor = 'BUY' THEN t.quantity ELSE 0 END) AS buy_volume
            FROM symbols s
            LEFT JOIN trades t ON t.symbol_id = s.symbol_id
            GROUP BY s.symbol_id, s.name
            ORDER BY s.symbol_id""";

    /** A client's fills, newest first, seen from that client's side. */
    static final String CLIENT_TRADES = """
            SELECT t.symbol_id, t.trade_id, t.executed_at, t.price, t.quantity,
                   CASE WHEN t.buyer_id = ?1 THEN 'BUY' ELSE 'SELL' END AS side,
                   CASE WHEN (t.buyer_id = ?1) = (t.aggressor = 'BUY') THEN 'taker' ELSE 'maker' END AS liquidity
            FROM trades t
            WHERE t.buyer_id = ?1 OR t.seller_id = ?1
            ORDER BY t.executed_at DESC, t.symbol_id, t.trade_id DESC
            LIMIT ?2""";

    /** Rows where the running positions table disagrees with a full aggregate over trades. Should be 0. */
    static final String POSITION_MISMATCHES = """
            WITH legs AS (
                SELECT buyer_id AS client_id, symbol_id, quantity AS qty, -price * quantity AS cash, quantity AS vol
                FROM trades
                UNION ALL
                SELECT seller_id, symbol_id, -quantity, price * quantity, quantity
                FROM trades
            ),
            expected AS (
                SELECT client_id, symbol_id, SUM(qty) AS position, SUM(cash) AS cash,
                       SUM(vol) AS volume, COUNT(*) AS fills
                FROM legs
                GROUP BY client_id, symbol_id
            )
            SELECT COUNT(*) FROM expected e
            LEFT JOIN positions p ON p.client_id = e.client_id AND p.symbol_id = e.symbol_id
            WHERE p.client_id IS NULL OR p.position <> e.position OR p.cash <> e.cash
               OR p.volume <> e.volume OR p.fills <> e.fills""";

    public record LeaderboardRow(int rank, long clientId, String name, long pnl, long exposure, long volume, long fills) {
    }

    private final Connection connection;

    LedgerQueries(Connection connection) throws SQLException {
        this.connection = connection;
        try (Statement st = connection.createStatement()) {
            st.execute("PRAGMA busy_timeout=5000");
        }
    }

    public synchronized List<LeaderboardRow> leaderboard(int limit) throws SQLException {
        List<LeaderboardRow> rows = new ArrayList<>();
        try (PreparedStatement ps = connection.prepareStatement(LEADERBOARD)) {
            ps.setInt(1, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rows.add(new LeaderboardRow(rs.getInt("rank"), rs.getLong("client_id"), rs.getString("name"),
                            rs.getLong("pnl"), rs.getLong("exposure"), rs.getLong("volume"), rs.getLong("fills")));
                }
            }
        }
        return rows;
    }

    public String leaderboardJson(int limit) throws SQLException {
        StringBuilder b = new StringBuilder("{\"leaderboard\":[");
        List<LeaderboardRow> rows = leaderboard(limit);
        for (int i = 0; i < rows.size(); i++) {
            LeaderboardRow r = rows.get(i);
            if (i > 0) {
                b.append(',');
            }
            b.append("{\"rank\":").append(r.rank()).append(",\"client\":").append(r.clientId())
                    .append(",\"name\":").append(Json.quote(r.name())).append(",\"pnl\":").append(r.pnl())
                    .append(",\"exposure\":").append(r.exposure()).append(",\"volume\":").append(r.volume())
                    .append(",\"fills\":").append(r.fills()).append('}');
        }
        return b.append("]}").toString();
    }

    public synchronized String symbolSummaryJson() throws SQLException {
        StringBuilder b = new StringBuilder("{\"symbols\":[");
        try (Statement st = connection.createStatement(); ResultSet rs = st.executeQuery(SYMBOL_SUMMARY)) {
            boolean first = true;
            while (rs.next()) {
                if (!first) {
                    b.append(',');
                }
                first = false;
                b.append("{\"symbol\":").append(rs.getInt("symbol_id"))
                        .append(",\"name\":").append(Json.quote(rs.getString("name")))
                        .append(",\"trades\":").append(rs.getLong("trades"))
                        .append(",\"volume\":").append(rs.getLong("volume"))
                        .append(",\"notional\":").append(rs.getLong("notional"))
                        .append(",\"buyVolume\":").append(rs.getLong("buy_volume"));
                if (rs.getLong("trades") > 0) {
                    b.append(",\"vwap\":").append(rs.getDouble("vwap"))
                            .append(",\"low\":").append(rs.getLong("low"))
                            .append(",\"high\":").append(rs.getLong("high"));
                }
                b.append('}');
            }
        }
        return b.append("]}").toString();
    }

    public synchronized String clientTradesJson(long clientId, int limit) throws SQLException {
        StringBuilder b = new StringBuilder("{\"client\":").append(clientId).append(",\"trades\":[");
        try (PreparedStatement ps = connection.prepareStatement(CLIENT_TRADES)) {
            ps.setLong(1, clientId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                boolean first = true;
                while (rs.next()) {
                    if (!first) {
                        b.append(',');
                    }
                    first = false;
                    b.append("{\"symbol\":").append(rs.getInt("symbol_id"))
                            .append(",\"id\":").append(rs.getLong("trade_id"))
                            .append(",\"time\":").append(rs.getLong("executed_at"))
                            .append(",\"side\":\"").append(rs.getString("side"))
                            .append("\",\"price\":").append(rs.getLong("price"))
                            .append(",\"qty\":").append(rs.getLong("quantity"))
                            .append(",\"liquidity\":\"").append(rs.getString("liquidity")).append("\"}");
                }
            }
        }
        return b.append("]}").toString();
    }

    public synchronized long tradeCount() throws SQLException {
        try (Statement st = connection.createStatement(); ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM trades")) {
            return rs.next() ? rs.getLong(1) : 0;
        }
    }

    /** Consistency check: 0 when the incrementally maintained positions match the trades table exactly. */
    public synchronized long positionMismatches() throws SQLException {
        try (Statement st = connection.createStatement(); ResultSet rs = st.executeQuery(POSITION_MISMATCHES)) {
            return rs.next() ? rs.getLong(1) : -1;
        }
    }

    /** Sets the name shown on the leaderboard. */
    public synchronized void setParticipantName(long clientId, String name) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(
                "INSERT INTO participants(client_id, name) VALUES (?, ?) "
                        + "ON CONFLICT(client_id) DO UPDATE SET name = excluded.name")) {
            ps.setLong(1, clientId);
            ps.setString(2, name);
            ps.executeUpdate();
        }
    }

    @Override
    public synchronized void close() throws SQLException {
        connection.close();
    }
}
