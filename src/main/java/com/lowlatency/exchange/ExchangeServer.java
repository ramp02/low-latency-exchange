package com.lowlatency.exchange;

import com.lowlatency.exchange.core.EngineConfig;
import com.lowlatency.exchange.gateway.Gateway;
import com.lowlatency.exchange.gateway.SessionRegistry;
import com.lowlatency.exchange.pipeline.Exchange;
import com.lowlatency.exchange.pipeline.ExchangeConfig;
import com.lowlatency.exchange.pipeline.Instrument;
import com.lowlatency.exchange.risk.RiskLimits;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;

/**
 * Runs the exchange as a standalone server.
 *
 * <pre>
 *   java -cp target/classes:... com.lowlatency.exchange.ExchangeServer [port] [journal-directory]
 * </pre>
 *
 * Defaults: port 9000, journal in ./journal. Restarting with the same journal directory brings every
 * book back exactly as it was.
 */
public final class ExchangeServer {

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9000;
        Path journal = Path.of(args.length > 1 ? args[1] : "journal");

        RiskLimits limits = new RiskLimits(10_000, 100_000_000, 1_000, 50_000);
        EngineConfig engine = new EngineConfig(1, 100_000, 1_000_000, true);
        List<Instrument> instruments = List.of(
                new Instrument(0, "ALPHA", engine, limits),
                new Instrument(1, "BETA", engine, limits),
                new Instrument(2, "GAMMA", engine, limits));

        SessionRegistry sessions = new SessionRegistry();
        Exchange exchange = new Exchange(ExchangeConfig.of(instruments, journal), Gateway.routers(sessions));
        exchange.start();
        Gateway gateway = new Gateway(exchange, sessions, port, Runtime.getRuntime().availableProcessors());
        gateway.start();

        System.out.printf("Exchange listening on port %d, journal %s (recovered %d commands)%n",
                gateway.port(), journal.toAbsolutePath(), exchange.recovery().records());

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                gateway.close();
                exchange.close();
            } catch (Exception e) {
                e.printStackTrace();
            } finally {
                stopped.countDown();
            }
        }));
        stopped.await();
    }
}
