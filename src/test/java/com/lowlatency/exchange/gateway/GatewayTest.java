package com.lowlatency.exchange.gateway;

import com.lowlatency.exchange.core.CancelReason;
import com.lowlatency.exchange.core.EngineConfig;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.RejectReason;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;
import com.lowlatency.exchange.gateway.client.GatewayClient;
import com.lowlatency.exchange.gateway.client.GatewayMessage;
import com.lowlatency.exchange.gateway.client.GatewayMessage.Accepted;
import com.lowlatency.exchange.gateway.client.GatewayMessage.Cancelled;
import com.lowlatency.exchange.gateway.client.GatewayMessage.Fill;
import com.lowlatency.exchange.gateway.client.GatewayMessage.LogonAck;
import com.lowlatency.exchange.gateway.client.GatewayMessage.LogonRejected;
import com.lowlatency.exchange.gateway.client.GatewayMessage.Modified;
import com.lowlatency.exchange.gateway.client.GatewayMessage.Rejected;
import com.lowlatency.exchange.net.BindAddresses;
import com.lowlatency.exchange.net.Reach;
import com.lowlatency.exchange.pipeline.Exchange;
import com.lowlatency.exchange.pipeline.ExchangeConfig;
import com.lowlatency.exchange.pipeline.Instrument;
import com.lowlatency.exchange.risk.RiskLimits;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** End-to-end tests over real TCP connections: client, gateway, pipeline, engine and back. */
class GatewayTest {
    private static final Duration WAIT = Duration.ofSeconds(5);

    @TempDir
    Path dir;

    Exchange exchange;
    Gateway gateway;
    final List<GatewayClient> clients = new ArrayList<>();

    @BeforeEach
    void start() throws Exception {
        RiskLimits limits = new RiskLimits(1_000, Long.MAX_VALUE, 0, 1_000_000);
        EngineConfig engine = new EngineConfig(1, 10_000, 100_000, true);
        ExchangeConfig config = new ExchangeConfig(
                List.of(new Instrument(0, "AAA", engine, limits), new Instrument(1, "BBB", engine, limits)),
                dir, 1 << 20, false, 4096, false);
        SessionRegistry sessions = new SessionRegistry();
        exchange = new Exchange(config, Gateway.routers(sessions));
        exchange.start();
        gateway = new Gateway(exchange, sessions, 0, 2);
        gateway.start();
    }

    @AfterEach
    void stop() throws Exception {
        for (GatewayClient c : clients) {
            c.close();
        }
        gateway.close();
        exchange.close();
    }

    GatewayClient connect() throws IOException {
        GatewayClient c = new GatewayClient("localhost", gateway.port());
        clients.add(c);
        return c;
    }

    GatewayClient logon(long clientId) throws IOException {
        GatewayClient c = connect();
        c.logon(clientId);
        assertEquals(new LogonAck(clientId), next(c));
        return c;
    }

    static GatewayMessage next(GatewayClient c) throws IOException {
        GatewayMessage m = c.read(WAIT);
        if (m == null) {
            fail("no message within " + WAIT);
        }
        return m;
    }

    static void assertClosed(GatewayClient c) throws IOException {
        try {
            GatewayMessage m = c.read(WAIT);
            fail("expected the connection to be closed, got " + m);
        } catch (EOFException | SocketException expected) {
            // closed by the exchange
        }
    }

    @Test
    void ordersTradeAcrossTwoClients() throws IOException {
        GatewayClient alice = logon(1);
        GatewayClient bob = logon(2);

        alice.limit(10, 0, Side.SELL, 100, 5);
        assertEquals(new Accepted(10, 0, Side.SELL, OrderType.LIMIT, 100, 5), next(alice));

        bob.limit(10, 0, Side.BUY, 100, 3);
        assertEquals(new Accepted(10, 0, Side.BUY, OrderType.LIMIT, 100, 3), next(bob));
        assertEquals(new Fill(10, 0, 1, Side.BUY, 100, 3, false), next(bob));
        assertEquals(new Fill(10, 0, 1, Side.SELL, 100, 3, true), next(alice));
    }

    @Test
    void clientsCanReuseEachOthersOrderIds() throws IOException {
        GatewayClient alice = logon(1);
        GatewayClient bob = logon(2);
        alice.limit(1, 0, Side.BUY, 90, 1);
        bob.limit(1, 0, Side.BUY, 91, 1);
        assertInstanceOf(Accepted.class, next(alice));
        assertInstanceOf(Accepted.class, next(bob));
    }

    @Test
    void cancelAndModifyRoundTrip() throws IOException {
        GatewayClient alice = logon(1);
        alice.limit(5, 1, Side.BUY, 90, 10);
        next(alice);
        alice.modify(5, 1, 91, 8);
        assertEquals(new Modified(5, 1, 91, 8), next(alice));
        alice.cancel(5, 1);
        assertEquals(new Cancelled(5, 1, 8, CancelReason.USER_REQUESTED), next(alice));
    }

    @Test
    void engineAndRiskRejectionsReachTheClient() throws IOException {
        GatewayClient alice = logon(1);
        alice.limit(1, 0, Side.BUY, 50_000, 1);
        assertEquals(new Rejected(1, 0, RejectReason.PRICE_OUT_OF_BAND), next(alice));
        alice.limit(2, 0, Side.BUY, 100, 5_000);
        assertEquals(new Rejected(2, 0, RejectReason.RISK_MAX_QUANTITY), next(alice));
        alice.cancel(99, 0);
        assertEquals(new Rejected(99, 0, RejectReason.UNKNOWN_ORDER), next(alice));
    }

    @Test
    void gatewayLevelValidation() throws IOException {
        GatewayClient alice = logon(1);
        alice.limit(1, 7, Side.BUY, 100, 1);
        assertEquals(new Rejected(1, 7, RejectReason.UNKNOWN_SYMBOL), next(alice));
        alice.limit(0, 0, Side.BUY, 100, 1);
        assertEquals(new Rejected(0, 0, RejectReason.INVALID_CLIENT_ORDER_ID), next(alice));
        alice.limit(1L << 32, 0, Side.BUY, 100, 1);
        assertEquals(new Rejected(1L << 32, 0, RejectReason.INVALID_CLIENT_ORDER_ID), next(alice));
    }

    @Test
    void selfTradePreventionAppliesPerClient() throws IOException {
        GatewayClient alice = logon(1);
        alice.limit(1, 0, Side.SELL, 100, 5);
        next(alice);
        alice.limit(2, 0, Side.BUY, 100, 5);
        assertInstanceOf(Accepted.class, next(alice));
        assertEquals(new Cancelled(1, 0, 5, CancelReason.SELF_TRADE_PREVENTION), next(alice));
    }

    @Test
    void ordersBeforeLogonCloseTheConnection() throws IOException {
        GatewayClient anon = connect();
        anon.limit(1, 0, Side.BUY, 100, 1);
        assertClosed(anon);
    }

    @Test
    void invalidClientIdIsRefused() throws IOException {
        GatewayClient c = connect();
        c.logon(0);
        assertEquals(new LogonRejected(Protocol.LOGON_INVALID_CLIENT_ID), next(c));
        assertClosed(c);
    }

    @Test
    void secondConnectionForSameClientIsRefused() throws IOException {
        logon(1);
        GatewayClient imposter = connect();
        imposter.logon(1);
        assertEquals(new LogonRejected(Protocol.LOGON_ALREADY_CONNECTED), next(imposter));
        assertClosed(imposter);
    }

    @Test
    void loggingOnTwiceIsRefused() throws IOException {
        GatewayClient alice = logon(1);
        alice.logon(1);
        assertEquals(new LogonRejected(Protocol.LOGON_ALREADY_LOGGED_ON), next(alice));
        assertClosed(alice);
    }

    @Test
    void malformedFrameClosesTheConnection() throws IOException {
        GatewayClient alice = logon(1);
        alice.sendRaw(new byte[]{0, 3, Protocol.NEW_ORDER, 1, 2});
        assertClosed(alice);
    }

    @Test
    void unknownMessageTypeClosesTheConnection() throws IOException {
        GatewayClient alice = logon(1);
        alice.sendRaw(new byte[]{0, 1, 99});
        assertClosed(alice);
    }

    @Test
    void oversizedFrameClosesTheConnection() throws IOException {
        GatewayClient alice = logon(1);
        alice.sendRaw(new byte[]{0x7f, 0x7f, Protocol.NEW_ORDER});
        assertClosed(alice);
    }

    @Test
    void disconnectCancelsTheClientsOrdersAndFreesTheId() throws Exception {
        GatewayClient alice = logon(1);
        GatewayClient bob = logon(2);
        alice.limit(1, 0, Side.SELL, 100, 5);
        alice.limit(2, 1, Side.SELL, 200, 5);
        next(alice);
        next(alice);
        alice.close();

        GatewayClient aliceAgain = logonWhenFree(1);
        aliceAgain.limit(1, 0, Side.SELL, 100, 5);
        assertInstanceOf(Accepted.class, next(aliceAgain), "order ID 1 is free again, so the old order is gone");

        bob.newOrder(50, 1, Side.BUY, OrderType.LIMIT, TimeInForce.IOC, 200, 0, 5);
        assertInstanceOf(Accepted.class, next(bob));
        assertEquals(new Cancelled(50, 1, 5, CancelReason.IOC_REMAINDER), next(bob),
                "alice's order on the other symbol was cancelled too, so nothing trades");
    }

    /** Logs on, retrying while the previous connection for this client is still being torn down. */
    GatewayClient logonWhenFree(long clientId) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (true) {
            GatewayClient c = connect();
            c.logon(clientId);
            GatewayMessage m = next(c);
            if (m instanceof LogonAck) {
                return c;
            }
            c.close();
            if (System.nanoTime() > deadline) {
                fail("could not log on again: " + m);
            }
            Thread.sleep(10);
        }
    }

    @Test
    void manyConcurrentClientsAllGetAnAnswerForEveryOrder() throws Exception {
        int clientCount = 8;
        int ordersEach = 500;
        List<Thread> threads = new ArrayList<>();
        AtomicInteger answered = new AtomicInteger();
        List<Throwable> errors = java.util.Collections.synchronizedList(new ArrayList<>());
        for (int c = 1; c <= clientCount; c++) {
            final long clientId = c;
            GatewayClient client = logon(clientId);
            threads.add(new Thread(() -> {
                try {
                    for (int i = 1; i <= ordersEach; i++) {
                        Side side = (i + clientId) % 2 == 0 ? Side.BUY : Side.SELL;
                        client.newOrder(i, (int) (i % 2), side, OrderType.LIMIT, TimeInForce.IOC, 100, 0, 1);
                    }
                    int finalAnswers = 0;
                    while (finalAnswers < ordersEach) {
                        GatewayMessage m = next(client);
                        if (m instanceof Cancelled || m instanceof Rejected) {
                            finalAnswers++;
                        } else if (m instanceof Fill f && !f.maker()) {
                            finalAnswers++;
                        }
                    }
                    answered.addAndGet(finalAnswers);
                } catch (Throwable t) {
                    errors.add(t);
                }
            }));
        }
        threads.forEach(Thread::start);
        for (Thread t : threads) {
            t.join();
        }
        assertTrue(errors.isEmpty(), errors.toString());
        assertEquals(clientCount * ordersEach, answered.get());
    }

    @Test
    void byDefaultItListensOnThisMachinesLoopbackOnly() throws IOException {
        List<InetSocketAddress> listening = gateway.listening();
        assertEquals(BindAddresses.loopback(), listening.stream().map(InetSocketAddress::getAddress).toList());
        long clientId = 1;
        for (InetSocketAddress address : listening) {        // 127.0.0.1, and ::1 where the machine has it
            assertTrue(address.getAddress().isLoopbackAddress(), address.toString());
            assertEquals(gateway.port(), address.getPort());
            GatewayClient c = new GatewayClient(address.getAddress().getHostAddress(), address.getPort());
            clients.add(c);
            c.logon(clientId);
            assertEquals(new LogonAck(clientId), next(c));
            clientId++;
        }
    }

    @Test
    void byDefaultItCannotBeReachedThroughThisMachinesNetworkAddress() throws Exception {
        Optional<InetAddress> network = Reach.networkAddress();
        assumeTrue(network.isPresent(), "this machine has no network address to try");
        assertFalse(Reach.reachable(network.get(), gateway.port()), "reached through " + network.get());
    }

    @Test
    void itListensWhereItIsTold() throws Exception {
        InetAddress ipv4 = InetAddress.getByName("127.0.0.1");
        Gateway only = new Gateway(exchange, new SessionRegistry(), List.of(ipv4), 0, 1);
        try {
            only.start();
            assertEquals(List.of(new InetSocketAddress(ipv4, only.port())), only.listening());
        } finally {
            only.close();
        }
    }
}
