package com.lowlatency.exchange.ledger;

import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;
import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.gateway.OrderIds;
import com.lowlatency.exchange.pipeline.AuditListenerFactory;
import com.lowlatency.exchange.pipeline.CommandContext;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * Records every trade in a SQL database (SQLite) and keeps per-client positions and cash up to date,
 * which is what the P&amp;L leaderboard is computed from.
 *
 * <pre>
 *  matching thread
 *    onTrade --> skip if already stored --> claim slot in the ledger ring (blocks if full)
 *        v
 *  [ ledger ring buffer ]  (single producer)
 *        v
 *  ledger writer thread: one transaction per batch
 *    INSERT OR IGNORE INTO trades ...;  UPSERT positions for buyer and seller
 * </pre>
 *
 * <p>Market data drops updates rather than slow matching down; the ledger does the opposite and
 * applies back-pressure, because a ledger with missing trades is wrong, not just stale. In practice
 * the ring holds 64k trades and batched SQLite inserts keep far ahead of the matching rate.
 *
 * <p>The ledger is derived from the journal, never the other way round. It is registered as an
 * audit listener, so it also sees trades replayed during recovery: anything at or below the highest
 * trade ID already stored for a symbol is skipped, and anything newer is written. Delete the
 * database file and the next start rebuilds it completely from the journal.
 */
public final class TradeLedger implements AutoCloseable {
    private static final int RING_SIZE = 65_536;

    private final Connection writeConnection;
    private final LedgerQueries queries;
    private final long[] lastStoredTradeId;
    private final Disruptor<LedgerEvent> disruptor;
    private final RingBuffer<LedgerEvent> ringBuffer;
    private final Writer writer;
    private volatile Throwable failure;
    private boolean closed;

    private TradeLedger(Path databaseFile, List<String> symbols) throws SQLException {
        String url = "jdbc:sqlite:" + databaseFile.toAbsolutePath();
        writeConnection = DriverManager.getConnection(url);
        try (Statement st = writeConnection.createStatement()) {
            st.execute("PRAGMA journal_mode=WAL");      // readers never block the writer
            st.execute("PRAGMA synchronous=NORMAL");    // the journal, not the ledger, is the durable record
            st.execute("PRAGMA busy_timeout=5000");
            for (String ddl : Schema.STATEMENTS) {
                st.execute(ddl);
            }
        }
        writeConnection.setAutoCommit(false);
        try (PreparedStatement ps = writeConnection.prepareStatement(
                "INSERT INTO symbols(symbol_id, name) VALUES (?, ?) "
                        + "ON CONFLICT(symbol_id) DO UPDATE SET name = excluded.name")) {
            for (int i = 0; i < symbols.size(); i++) {
                ps.setInt(1, i);
                ps.setString(2, symbols.get(i));
                ps.executeUpdate();
            }
        }
        writeConnection.commit();

        lastStoredTradeId = new long[symbols.size()];
        try (Statement st = writeConnection.createStatement();
             ResultSet rs = st.executeQuery("SELECT symbol_id, MAX(trade_id) FROM trades GROUP BY symbol_id")) {
            while (rs.next()) {
                int symbol = rs.getInt(1);
                if (symbol < lastStoredTradeId.length) {
                    lastStoredTradeId[symbol] = rs.getLong(2);
                }
            }
        }
        writeConnection.commit();

        queries = new LedgerQueries(DriverManager.getConnection(url));
        writer = new Writer();
        disruptor = new Disruptor<>(LedgerEvent::new, RING_SIZE, DaemonThreadFactory.INSTANCE,
                ProducerType.SINGLE, new BlockingWaitStrategy());
        disruptor.handleEventsWith(writer);
        ringBuffer = disruptor.start();
    }

    /** Opens (or creates) the ledger database and starts its writer thread. */
    public static TradeLedger open(Path databaseFile, List<String> symbols) throws SQLException {
        return new TradeLedger(databaseFile, symbols);
    }

    /** Pass to the exchange as its audit listener factory. */
    public AuditListenerFactory listeners() {
        return Tap::new;
    }

    public LedgerQueries queries() {
        return queries;
    }

    /** The error that stopped the writer, or null. */
    public Throwable failure() {
        return failure;
    }

    /** Highest trade ID stored for a symbol when the ledger was opened. */
    public long lastStoredTradeIdAtOpen(int symbolId) {
        return lastStoredTradeId[symbolId];
    }

    /** Waits until every trade handed to the ledger so far has been committed. */
    public void awaitWritten(long timeout, TimeUnit unit) {
        long target = ringBuffer.getCursor();
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        while (failure == null && disruptor.getSequenceValueFor(writer) < target) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("ledger did not catch up in time");
            }
            LockSupport.parkNanos(200_000);
        }
    }

    @Override
    public synchronized void close() throws SQLException {
        if (closed) {
            return;
        }
        closed = true;
        try {
            awaitWritten(30, TimeUnit.SECONDS);
        } finally {
            disruptor.halt();
            writer.closeStatements();
            writeConnection.close();
            queries.close();
        }
    }

    // ------------------------------------------------------------------ matching thread side

    /** Runs on the matching thread. Only trades are recorded. */
    private final class Tap implements ExecutionListener {
        private final int symbolId;
        private final CommandContext context;

        Tap(int symbolId, CommandContext context) {
            this.symbolId = symbolId;
            this.context = context;
        }

        @Override
        public void onTrade(long tradeId, long takerOrderId, long makerOrderId, Side takerSide, long price, long quantity) {
            if (tradeId <= lastStoredTradeId[symbolId]) {
                return; // replayed during recovery and already in the database
            }
            long buyOrder = takerSide == Side.BUY ? takerOrderId : makerOrderId;
            long sellOrder = takerSide == Side.BUY ? makerOrderId : takerOrderId;
            long slot = ringBuffer.next();
            try {
                LedgerEvent e = ringBuffer.get(slot);
                e.symbolId = symbolId;
                e.tradeId = tradeId;
                e.sequence = context.sequence();
                e.timestampMillis = context.timestampMillis();
                e.price = price;
                e.quantity = quantity;
                e.buyOrderId = buyOrder;
                e.sellOrderId = sellOrder;
                e.aggressor = takerSide;
            } finally {
                ringBuffer.publish(slot);
            }
        }
    }

    static final class LedgerEvent {
        int symbolId;
        long tradeId;
        long sequence;
        long timestampMillis;
        long price;
        long quantity;
        long buyOrderId;
        long sellOrderId;
        Side aggressor;
    }

    // ------------------------------------------------------------------ writer thread side

    private final class Writer implements EventHandler<LedgerEvent> {
        private PreparedStatement insertTrade;
        private PreparedStatement upsertPosition;

        @Override
        public void onEvent(LedgerEvent e, long sequence, boolean endOfBatch) throws SQLException {
            if (failure != null) {
                return;
            }
            try {
                if (insertTrade == null) {
                    prepare();
                }
                long buyer = OrderIds.clientOf(e.buyOrderId);
                long seller = OrderIds.clientOf(e.sellOrderId);
                insertTrade.setInt(1, e.symbolId);
                insertTrade.setLong(2, e.tradeId);
                insertTrade.setLong(3, e.sequence);
                insertTrade.setLong(4, e.timestampMillis);
                insertTrade.setLong(5, e.price);
                insertTrade.setLong(6, e.quantity);
                insertTrade.setLong(7, buyer);
                insertTrade.setLong(8, seller);
                insertTrade.setLong(9, e.buyOrderId);
                insertTrade.setLong(10, e.sellOrderId);
                insertTrade.setString(11, e.aggressor.name());
                if (insertTrade.executeUpdate() == 1) {
                    long notional = e.price * e.quantity;
                    position(buyer, e.symbolId, e.quantity, -notional, e.quantity);
                    position(seller, e.symbolId, -e.quantity, notional, e.quantity);
                }
                // group commit: one transaction per batch, capped so a long batch still commits regularly
                if (endOfBatch || (sequence & 1023) == 1023) {
                    writeConnection.commit();
                }
            } catch (SQLException | RuntimeException ex) {
                failure = ex;
                throw ex;
            }
        }

        private void position(long client, int symbol, long quantityDelta, long cashDelta, long volume)
                throws SQLException {
            upsertPosition.setLong(1, client);
            upsertPosition.setInt(2, symbol);
            upsertPosition.setLong(3, quantityDelta);
            upsertPosition.setLong(4, cashDelta);
            upsertPosition.setLong(5, volume);
            upsertPosition.executeUpdate();
        }

        private void prepare() throws SQLException {
            insertTrade = writeConnection.prepareStatement(
                    "INSERT OR IGNORE INTO trades(symbol_id, trade_id, sequence, executed_at, price, quantity, "
                            + "buyer_id, seller_id, buy_order_id, sell_order_id, aggressor) "
                            + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
            upsertPosition = writeConnection.prepareStatement(
                    "INSERT INTO positions(client_id, symbol_id, position, cash, volume, fills) "
                            + "VALUES (?, ?, ?, ?, ?, 1) "
                            + "ON CONFLICT(client_id, symbol_id) DO UPDATE SET "
                            + "position = position + excluded.position, cash = cash + excluded.cash, "
                            + "volume = volume + excluded.volume, fills = fills + 1");
        }

        void closeStatements() throws SQLException {
            if (insertTrade != null) {
                insertTrade.close();
                upsertPosition.close();
            }
        }
    }
}
