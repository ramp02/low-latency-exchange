package com.lowlatency.exchange.marketdata;

import com.lowlatency.exchange.core.EngineConfig;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.gateway.Gateway;
import com.lowlatency.exchange.gateway.SessionRegistry;
import com.lowlatency.exchange.gateway.client.GatewayClient;
import com.lowlatency.exchange.net.BindAddresses;
import com.lowlatency.exchange.net.Reach;
import com.lowlatency.exchange.pipeline.Exchange;
import com.lowlatency.exchange.pipeline.ExchangeConfig;
import com.lowlatency.exchange.pipeline.Instrument;
import com.lowlatency.exchange.pipeline.TeeListener;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;

import static com.lowlatency.exchange.marketdata.MarketDataPublisherTest.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Orders go in over the TCP gateway; market data comes out over HTTP and WebSocket. */
class MarketDataServerTest {
    @TempDir
    Path dir;

    MarketDataPublisher publisher;
    Exchange exchange;
    Gateway gateway;
    MarketDataServer server;
    final HttpClient http = HttpClient.newHttpClient();

    @BeforeEach
    void start() throws Exception {
        EngineConfig engine = new EngineConfig(1, 100_000, 10_000, true);
        List<Instrument> instruments = List.of(new Instrument(0, "ALPHA", engine), new Instrument(1, "BETA", engine));
        MarketDataState state = new MarketDataState(List.of("ALPHA", "BETA"));
        publisher = new MarketDataPublisher(state);
        publisher.start();
        SessionRegistry sessions = new SessionRegistry();
        exchange = new Exchange(new ExchangeConfig(instruments, dir, 1 << 20, false, 1024, false),
                TeeListener.both(Gateway.routers(sessions), publisher.listeners()), System::currentTimeMillis, publisher);
        exchange.start();
        gateway = new Gateway(exchange, sessions, 0, 1);
        gateway.start();
        server = new MarketDataServer(state, publisher::dropped, 0);
        server.start();
    }

    @AfterEach
    void stop() throws Exception {
        server.close();
        gateway.close();
        exchange.close();
        publisher.close();
    }

    @Test
    void webSocketClientsGetASnapshotThenLiveTradesAndBooks() throws Exception {
        Feed feed = new Feed();
        WebSocket ws = http.newWebSocketBuilder()
                .buildAsync(URI.create("ws://localhost:" + server.port() + "/ws"), feed)
                .get();
        try {
            feed.waitFor(m -> m.contains("\"type\":\"symbols\"") && m.contains("\"name\":\"BETA\""));
            await(() -> server.connectedClients() == 1);

            try (GatewayClient seller = new GatewayClient("localhost", gateway.port());
                 GatewayClient buyer = new GatewayClient("localhost", gateway.port())) {
                seller.logon(1);
                buyer.logon(2);
                seller.limit(1, 0, Side.SELL, 10_050, 30);
                buyer.limit(1, 0, Side.BUY, 10_050, 12);

                feed.waitFor(m -> m.contains("{\"type\":\"trades\",\"symbol\":0,\"trades\":[{")
                        && m.contains("\"side\":\"BUY\",\"price\":10050,\"qty\":12"));
                feed.waitFor(m -> m.contains("{\"type\":\"book\",\"symbol\":0,\"bids\":[],\"asks\":[[10050,18]]}"));
                feed.waitFor(m -> m.contains("\"type\":\"stats\",\"symbol\":0,\"trades\":1,\"volume\":12"));
                feed.waitFor(m -> m.contains("{\"type\":\"candles\",\"symbol\":0,\"candles\":[{"));
            }
        } finally {
            ws.abort();
        }
    }

    @Test
    void restEndpointsServeDashboardBookAndStats() throws Exception {
        try (GatewayClient client = new GatewayClient("localhost", gateway.port())) {
            client.logon(5);
            client.limit(1, 1, Side.BUY, 990, 3);
            await(() -> get("/api/book/1").body().contains("[[990,3]]"));
        }

        HttpResponse<String> page = get("/");
        assertEquals(200, page.statusCode());
        assertTrue(page.headers().firstValue("content-type").orElse("").startsWith("text/html"));
        assertTrue(page.body().contains("new WebSocket"));

        assertTrue(get("/api/symbols").body().contains("\"name\":\"ALPHA\""));
        String stats = get("/api/stats").body();
        assertTrue(stats.startsWith("{\"droppedUpdates\":0,"), stats);
        assertTrue(stats.contains("{\"type\":\"stats\",\"symbol\":1,"), stats);

        assertEquals(404, get("/api/book/7").statusCode());
        assertEquals(404, get("/api/book/x").statusCode());
        assertEquals(404, get("/nope").statusCode());
    }

    @Test
    void byDefaultItListensOnThisMachinesLoopbackOnly() throws Exception {
        List<InetSocketAddress> listening = server.listening();
        assertEquals(BindAddresses.loopback(), listening.stream().map(InetSocketAddress::getAddress).toList());
        for (InetSocketAddress address : listening) {        // the dashboard answers on 127.0.0.1 and [::1]
            assertTrue(address.getAddress().isLoopbackAddress(), address.toString());
            URI uri = new URI("http", null, address.getAddress().getHostAddress(), address.getPort(),
                    "/api/symbols", null, null);
            HttpResponse<String> response = http.send(HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, response.statusCode(), uri.toString());
        }
    }

    @Test
    void byDefaultItCannotBeReachedThroughThisMachinesNetworkAddress() throws Exception {
        Optional<InetAddress> network = Reach.networkAddress();
        assumeTrue(network.isPresent(), "this machine has no network address to try");
        assertFalse(Reach.reachable(network.get(), server.port()), "reached through " + network.get());
    }

    HttpResponse<String> get(String path) {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + server.port() + path))
                .timeout(Duration.ofSeconds(5)).build();
        try {
            return http.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Collects every text frame received. */
    static final class Feed implements WebSocket.Listener {
        final List<String> frames = new CopyOnWriteArrayList<>();
        private final StringBuilder partial = new StringBuilder();

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            partial.append(data);
            if (last) {
                frames.add(partial.toString());
                partial.setLength(0);
            }
            webSocket.request(1);
            return null;
        }

        void waitFor(Predicate<String> match) throws InterruptedException {
            await(() -> frames.stream().anyMatch(match));
        }
    }
}
