package com.lowlatency.exchange;

import com.lowlatency.exchange.core.EngineConfig;
import com.lowlatency.exchange.gateway.Gateway;
import com.lowlatency.exchange.gateway.SessionRegistry;
import com.lowlatency.exchange.ledger.LedgerApi;
import com.lowlatency.exchange.ledger.TradeLedger;
import com.lowlatency.exchange.marketdata.MarketDataPublisher;
import com.lowlatency.exchange.marketdata.MarketDataServer;
import com.lowlatency.exchange.marketdata.MarketDataState;
import com.lowlatency.exchange.net.BindAddresses;
import com.lowlatency.exchange.pipeline.Exchange;
import com.lowlatency.exchange.pipeline.ExchangeConfig;
import com.lowlatency.exchange.pipeline.Instrument;
import com.lowlatency.exchange.pipeline.TeeListener;
import com.lowlatency.exchange.risk.RiskLimits;
import io.netty.util.NetUtil;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Collectors;

/**
 * Runs the exchange as a standalone server.
 *
 * <pre>
 *   java -jar target/exchange-server.jar [order-port] [journal-directory] [web-port] [ledger-file] [--bind ADDRESS]
 * </pre>
 *
 * Defaults: orders on port 9000, journal in ./journal, dashboard and market data on
 * http://localhost:8080, trade ledger in ./ledger.db (SQLite). Restarting with the same journal directory brings every
 * book back exactly as it was. Only programs on this machine can connect unless {@code --bind} names an address
 * (0.0.0.0 for every IPv4 interface): logon has no password, so anyone who can reach the order port can trade.
 */
public final class ExchangeServer {
    static final String USAGE = "usage: java -jar target/exchange-server.jar"
            + " [order-port] [journal-directory] [web-port] [ledger-file] [--bind ADDRESS]";

    /** The command line. */
    record Options(int port, Path journal, int webPort, Path ledgerFile, List<InetAddress> addresses) {
        static Options parse(String[] args) throws UnknownHostException {
            List<String> positional = new ArrayList<>();
            List<InetAddress> addresses = BindAddresses.loopback();
            for (int i = 0; i < args.length; i++) {
                if (args[i].equals("--bind")) {
                    if (i + 1 == args.length) {
                        throw new IllegalArgumentException("--bind needs an address, such as 0.0.0.0");
                    }
                    addresses = BindAddresses.of(args[++i]);
                } else if (args[i].startsWith("-")) {
                    throw new IllegalArgumentException("unknown option " + args[i]);
                } else {
                    positional.add(args[i]);
                }
            }
            if (positional.size() > 4) {
                throw new IllegalArgumentException("too many arguments: " + String.join(" ", positional));
            }
            return new Options(
                    positional.size() > 0 ? Integer.parseInt(positional.get(0)) : 9000,
                    Path.of(positional.size() > 1 ? positional.get(1) : "journal"),
                    positional.size() > 2 ? Integer.parseInt(positional.get(2)) : 8080,
                    Path.of(positional.size() > 3 ? positional.get(3) : "ledger.db"),
                    addresses);
        }
    }

    public static void main(String[] args) throws Exception {
        Options options;
        try {
            options = Options.parse(args);
        } catch (IllegalArgumentException | UnknownHostException e) {     // a bad port number included
            System.err.println(e.getMessage());
            System.err.println(USAGE);
            System.exit(2);
            return;
        }
        int port = options.port();
        Path journal = options.journal();
        int webPort = options.webPort();
        Path ledgerFile = options.ledgerFile();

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
        Gateway gateway = new Gateway(exchange, sessions, options.addresses(), port,
                Runtime.getRuntime().availableProcessors());
        gateway.start();
        MarketDataServer web = new MarketDataServer(marketData, publisher::dropped, options.addresses(), webPort);
        LedgerApi.register(web, ledger.queries());
        web.start();

        System.out.printf("Exchange listening on %s, journal %s (recovered %d commands)%n",
                describe(gateway.listening()), journal.toAbsolutePath(), exchange.recovery().records());
        if (BindAddresses.localOnly(options.addresses())) {
            System.out.println("Only programs on this machine can connect (--bind 0.0.0.0 opens it to the network)");
        } else {
            System.out.println("Other machines can connect: logon has no password and nothing is encrypted, "
                    + "so do this only on a network you trust");
        }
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

    private static String describe(List<InetSocketAddress> listening) {
        return listening.stream().map(NetUtil::toSocketAddressString).collect(Collectors.joining(" and "));
    }
}
