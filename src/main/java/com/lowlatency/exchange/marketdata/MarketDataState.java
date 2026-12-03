package com.lowlatency.exchange.marketdata;

import com.lowlatency.exchange.core.Side;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

/**
 * The market data view that web clients see: per symbol, the top of the book, a tape of recent
 * trades, OHLCV candles and session statistics.
 *
 * <p>Written by the market data thread ({@link #apply}) and read by the web server, so each symbol
 * is guarded by its own lock. Nothing here is on the matching thread, so allocation is fine.
 *
 * <p>Messages are JSON, built by hand to keep the dependency list short:
 * <pre>
 *  {"type":"book","symbol":0,"bids":[[price,qty],...],"asks":[[price,qty],...]}
 *  {"type":"trades","symbol":0,"trades":[{"id":7,"time":...,"side":"BUY","price":100,"qty":5},...]}
 *  {"type":"candles","symbol":0,"candles":[{"t":...,"o":..,"h":..,"l":..,"c":..,"v":..},...]}
 *  {"type":"stats","symbol":0,"last":..,"open":..,"high":..,"low":..,"volume":..,"trades":..,"vwap":..}
 * </pre>
 * Prices are integer ticks; the symbol list says how many decimals to display.
 */
public final class MarketDataState {
    public static final int TAPE_SIZE = 50;

    private final List<String> symbols;
    private final int priceDecimals;
    private final long candleMillis;
    private final int maxCandles;
    private final SymbolState[] states;

    public MarketDataState(List<String> symbols, int priceDecimals, long candleMillis, int maxCandles) {
        this.symbols = List.copyOf(symbols);
        this.priceDecimals = priceDecimals;
        this.candleMillis = candleMillis;
        this.maxCandles = maxCandles;
        this.states = new SymbolState[symbols.size()];
        for (int i = 0; i < states.length; i++) {
            states[i] = new SymbolState(i);
        }
    }

    /** Defaults: 2 price decimals, 5 second candles, last 120 kept (10 minutes). */
    public MarketDataState(List<String> symbols) {
        this(symbols, 2, 5_000, 120);
    }

    public int symbolCount() {
        return states.length;
    }

    // ------------------------------------------------------------------ updates

    /** Applies one event from the market data ring buffer. */
    public void apply(MarketDataEvent event) {
        if (event.type == MarketDataEvent.TRADE) {
            applyTrade(event.symbolId, event.timeMillis, event.tradeId, event.takerSide, event.price, event.quantity);
        } else if (event.type == MarketDataEvent.BOOK) {
            applyBook(event.symbolId, event.bidPrices, event.bidQuantities, event.bidLevels,
                    event.askPrices, event.askQuantities, event.askLevels);
        }
    }

    public void applyBook(int symbolId, long[] bidPrices, long[] bidQuantities, int bidLevels,
                          long[] askPrices, long[] askQuantities, int askLevels) {
        SymbolState s = states[symbolId];
        synchronized (s) {
            s.bidLevels = Math.min(bidLevels, MarketDataEvent.DEPTH);
            s.askLevels = Math.min(askLevels, MarketDataEvent.DEPTH);
            System.arraycopy(bidPrices, 0, s.bidPrices, 0, s.bidLevels);
            System.arraycopy(bidQuantities, 0, s.bidQuantities, 0, s.bidLevels);
            System.arraycopy(askPrices, 0, s.askPrices, 0, s.askLevels);
            System.arraycopy(askQuantities, 0, s.askQuantities, 0, s.askLevels);
            s.bookDirty = true;
        }
    }

    public void applyTrade(int symbolId, long timeMillis, long tradeId, Side takerSide, long price, long quantity) {
        SymbolState s = states[symbolId];
        synchronized (s) {
            Trade trade = new Trade(tradeId, timeMillis, takerSide, price, quantity);
            s.tape.addFirst(trade);
            if (s.tape.size() > TAPE_SIZE) {
                s.tape.removeLast();
            }
            s.pendingTrades.add(trade);
            if (s.pendingTrades.size() > TAPE_SIZE) {
                s.pendingTrades.remove(0);
            }

            if (s.tradeCount == 0) {
                s.open = s.high = s.low = price;
            }
            s.last = price;
            s.high = Math.max(s.high, price);
            s.low = Math.min(s.low, price);
            s.volume += quantity;
            s.notional += price * quantity;
            s.tradeCount++;
            s.statsDirty = true;

            long bucket = Math.floorDiv(timeMillis, candleMillis) * candleMillis;
            Candle current = s.candles.peekLast();
            if (current == null || bucket > current.start) {
                current = new Candle(bucket, price);
                s.candles.addLast(current);
                if (s.candles.size() > maxCandles) {
                    s.candles.removeFirst();
                }
            }
            // A clock that steps backwards puts the trade in the latest candle rather than reordering history.
            current.add(price, quantity);
            s.dirtyCandlesFrom = Math.min(s.dirtyCandlesFrom, current.start);
        }
    }

    // ------------------------------------------------------------------ reads

    /** Everything a newly connected client needs, as a list of JSON messages. */
    public List<String> snapshotMessages() {
        List<String> out = new ArrayList<>();
        out.add(symbolsJson());
        for (SymbolState s : states) {
            synchronized (s) {
                out.add(bookJson(s));
                out.add(tradesJson(s.symbolId, s.tape));
                out.add(candlesJson(s, Long.MIN_VALUE));
                out.add(statsJson(s));
            }
        }
        return out;
    }

    /**
     * What changed since the last call, as JSON messages, and resets the change tracking. Clients
     * de-duplicate trades by ID and upsert candles by start time, so overlap with a snapshot is harmless.
     */
    public List<String> drainUpdates() {
        List<String> out = new ArrayList<>();
        for (SymbolState s : states) {
            synchronized (s) {
                if (s.bookDirty) {
                    out.add(bookJson(s));
                    s.bookDirty = false;
                }
                if (!s.pendingTrades.isEmpty()) {
                    // newest first, like the tape
                    List<Trade> newestFirst = new ArrayList<>(s.pendingTrades.size());
                    for (int i = s.pendingTrades.size() - 1; i >= 0; i--) {
                        newestFirst.add(s.pendingTrades.get(i));
                    }
                    out.add(tradesJson(s.symbolId, newestFirst));
                    s.pendingTrades.clear();
                }
                if (s.dirtyCandlesFrom != Long.MAX_VALUE) {
                    out.add(candlesJson(s, s.dirtyCandlesFrom));
                    s.dirtyCandlesFrom = Long.MAX_VALUE;
                }
                if (s.statsDirty) {
                    out.add(statsJson(s));
                    s.statsDirty = false;
                }
            }
        }
        return out;
    }

    public String symbolsJson() {
        StringBuilder b = new StringBuilder("{\"type\":\"symbols\",\"decimals\":").append(priceDecimals)
                .append(",\"candleMillis\":").append(candleMillis).append(",\"symbols\":[");
        for (int i = 0; i < symbols.size(); i++) {
            if (i > 0) {
                b.append(',');
            }
            b.append("{\"id\":").append(i).append(",\"name\":\"").append(escape(symbols.get(i))).append("\"}");
        }
        return b.append("]}").toString();
    }

    public String bookJson(int symbolId) {
        SymbolState s = states[symbolId];
        synchronized (s) {
            return bookJson(s);
        }
    }

    public String statsJson(int symbolId) {
        SymbolState s = states[symbolId];
        synchronized (s) {
            return statsJson(s);
        }
    }

    // ------------------------------------------------------------------ JSON

    private static String bookJson(SymbolState s) {
        StringBuilder b = new StringBuilder(512).append("{\"type\":\"book\",\"symbol\":").append(s.symbolId);
        b.append(",\"bids\":");
        levels(b, s.bidPrices, s.bidQuantities, s.bidLevels);
        b.append(",\"asks\":");
        levels(b, s.askPrices, s.askQuantities, s.askLevels);
        return b.append('}').toString();
    }

    private static void levels(StringBuilder b, long[] prices, long[] quantities, int count) {
        b.append('[');
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                b.append(',');
            }
            b.append('[').append(prices[i]).append(',').append(quantities[i]).append(']');
        }
        b.append(']');
    }

    private static String tradesJson(int symbolId, Iterable<Trade> trades) {
        StringBuilder b = new StringBuilder(256).append("{\"type\":\"trades\",\"symbol\":").append(symbolId)
                .append(",\"trades\":[");
        boolean first = true;
        for (Trade t : trades) {
            if (!first) {
                b.append(',');
            }
            first = false;
            b.append("{\"id\":").append(t.id).append(",\"time\":").append(t.time)
                    .append(",\"side\":\"").append(t.takerSide.name()).append("\",\"price\":").append(t.price)
                    .append(",\"qty\":").append(t.quantity).append('}');
        }
        return b.append("]}").toString();
    }

    private static String candlesJson(SymbolState s, long fromStart) {
        StringBuilder b = new StringBuilder(256).append("{\"type\":\"candles\",\"symbol\":").append(s.symbolId)
                .append(",\"candles\":[");
        boolean first = true;
        for (Candle c : s.candles) {
            if (c.start < fromStart) {
                continue;
            }
            if (!first) {
                b.append(',');
            }
            first = false;
            b.append("{\"t\":").append(c.start).append(",\"o\":").append(c.open).append(",\"h\":").append(c.high)
                    .append(",\"l\":").append(c.low).append(",\"c\":").append(c.close).append(",\"v\":").append(c.volume)
                    .append('}');
        }
        return b.append("]}").toString();
    }

    private static String statsJson(SymbolState s) {
        StringBuilder b = new StringBuilder(160).append("{\"type\":\"stats\",\"symbol\":").append(s.symbolId)
                .append(",\"trades\":").append(s.tradeCount).append(",\"volume\":").append(s.volume);
        if (s.tradeCount > 0) {
            b.append(",\"last\":").append(s.last).append(",\"open\":").append(s.open)
                    .append(",\"high\":").append(s.high).append(",\"low\":").append(s.low)
                    .append(",\"vwap\":").append(Math.round((double) s.notional / s.volume * 100) / 100.0);
        }
        return b.append('}').toString();
    }

    private static String escape(String text) {
        StringBuilder b = new StringBuilder(text.length());
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '"' || c == '\\') {
                b.append('\\').append(c);
            } else if (c < 0x20) {
                b.append(String.format("\\u%04x", (int) c));
            } else {
                b.append(c);
            }
        }
        return b.toString();
    }

    // ------------------------------------------------------------------ per-symbol state

    private record Trade(long id, long time, Side takerSide, long price, long quantity) {
    }

    private static final class Candle {
        final long start;
        final long open;
        long high;
        long low;
        long close;
        long volume;

        Candle(long start, long open) {
            this.start = start;
            this.open = open;
            this.high = open;
            this.low = open;
            this.close = open;
        }

        void add(long price, long quantity) {
            high = Math.max(high, price);
            low = Math.min(low, price);
            close = price;
            volume += quantity;
        }
    }

    private static final class SymbolState {
        final int symbolId;
        final long[] bidPrices = new long[MarketDataEvent.DEPTH];
        final long[] bidQuantities = new long[MarketDataEvent.DEPTH];
        final long[] askPrices = new long[MarketDataEvent.DEPTH];
        final long[] askQuantities = new long[MarketDataEvent.DEPTH];
        int bidLevels;
        int askLevels;
        boolean bookDirty;

        final ArrayDeque<Trade> tape = new ArrayDeque<>();
        final List<Trade> pendingTrades = new ArrayList<>();

        final ArrayDeque<Candle> candles = new ArrayDeque<>();
        long dirtyCandlesFrom = Long.MAX_VALUE;

        long last;
        long open;
        long high;
        long low;
        long volume;
        long notional;
        long tradeCount;
        boolean statsDirty;

        SymbolState(int symbolId) {
            this.symbolId = symbolId;
        }
    }
}
