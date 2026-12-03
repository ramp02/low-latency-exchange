package com.lowlatency.exchange;

import com.lowlatency.exchange.core.EngineConfig;
import com.lowlatency.exchange.gateway.Gateway;
import com.lowlatency.exchange.gateway.SessionRegistry;
import com.lowlatency.exchange.ledger.LedgerApi;
import com.lowlatency.exchange.ledger.TradeLedger;
import com.lowlatency.exchange.marketdata.MarketDataPublisher;
import com.lowlatency.exchange.marketdata.MarketDataServer;
import com.lowlatency.exchange.marketdata.MarketDataState;
import com.lowlatency.exchange.pipeline.Exchange;
import com.lowlatency.exchange.pipeline.ExchangeConfig;
import com.lowlatency.exchange.pipeline.Instrument;
import com.lowlatency.exchange.pipeline.TeeListener;
import com.lowlatency.exchange.risk.RiskLimits;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;

/**
 * Runs the exchange as a standalone server.
 *
 * <pre>
 *   java -jar target/exchange-server.jar [order-port] [journal-directory] [web-port] [ledger-file]
 * </pre>
 *
 * Defaults: orders on port 9000, journal in ./journal, dashboard and market data on
 * http://localhost:8080, trade ledger in ./ledger.db (SQLite). Restarting with the same journal directory brings every
 * book back exactly as it was.
 */
public final class ExchangeServer {

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9000;
        Path journal = Path.of(args.length > 1 ? args[1] : "journal");
        int webPort = args.length > 2 ? Integer.parseInt(args[2]) : 8080;
        Path ledgerFile = Path.of(args.length > 3 ? args[3] : "ledger.db");

        RiskLimits limits = new RiskLimits(10_000, 100_000_000, 1_000, 50_000);
        EngineConfig engine = new EngineConfig(1, 100_000, 1_000_000, true);
        List<Instrument> instruments = List.of(
                new Instrument(0, "ALPHA", engine, limits),
                new Instrument(1, "BETA", engine, limits),
                new Instrument(2, "GAMMA", engine, limits));

        MarketDataState marketData = new MarketDataState(instruments.stream().map(Instrument::symbol).toList());
        MarketDataPublisher publisher = new MarketDataPublisher(marketData);
        publisher.start();

        TradeLedger ledger = TradeLedger.open(ledgerFile, instruments.stream().map(Instrument::symbol).toList());

        SessionRegistry sessions = new SessionRegistry();
        Exchange exchange = new Exchange(ExchangeConfig.of(instruments, journal),
                TeeListener.both(Gateway.routers(sessions), publisher.listeners()),
                System::currentTimeMillis, publisher, ledger.listeners());
        exchange.start();
        Gateway gateway = new Gateway(exchange, sessions, port, Runtime.getRuntime().availableProcessors());
        gateway.start();
        MarketDataServer web = new MarketDataServer(marketData, publisher::dropped, webPort);
        LedgerApi.register(web, ledger.queries());
        web.start();

        System.out.printf("Exchange listening on port %d, journal %s (recovered %d commands)%n",
                gateway.port(), journal.toAbsolutePath(), exchange.recovery().records());
        ledger.awaitWritten(60, java.util.concurrent.TimeUnit.SECONDS);
        System.out.printf("Trade ledger %s (%d trades)%n", ledgerFile.toAbsolutePath(), ledger.queries().tradeCount());
        System.out.printf("Dashboard on http://localhost:%d%n", web.port());

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                gateway.close();
                exchange.close();
                publisher.close();
                ledger.close();
                web.close();
            } catch (Exception e) {
                e.printStackTrace();
            } finally {
                stopped.countDown();
            }
        }));
        stopped.await();
    }
}
