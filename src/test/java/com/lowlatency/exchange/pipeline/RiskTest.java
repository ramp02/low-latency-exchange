package com.lowlatency.exchange.pipeline;

import com.lowlatency.exchange.command.Command;
import com.lowlatency.exchange.core.CancelReason;
import com.lowlatency.exchange.core.EngineConfig;
import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.RejectReason;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;
import com.lowlatency.exchange.risk.RiskLimits;
import com.lowlatency.exchange.risk.RiskTracker;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Pre-trade risk checks, driven through the same code path the live pipeline and replay use. */
class RiskTest {
    private static final long ALICE = 1;
    private static final long BOB = 2;
    /** max 100 per order, max notional 50,000, 5% collar, max position 150. */
    private static final RiskLimits LIMITS = new RiskLimits(100, 50_000, 500, 150);

    @TempDir
    Path dir;

    final List<String> rejects = new ArrayList<>();
    final List<String> cancels = new ArrayList<>();
    CommandApplier core;
    long nextId = 1;

    @BeforeEach
    void setUp() {
        core = new CommandApplier(
                List.of(new Instrument(0, "RISK", new EngineConfig(1, 10_000, 10_000), LIMITS)),
                symbol -> new ExecutionListener() {
                    @Override
                    public void onRejected(long orderId, RejectReason reason) {
                        rejects.add(orderId + " " + reason);
                    }

                    @Override
                    public void onCancelled(long orderId, long remaining, CancelReason reason) {
                        cancels.add(orderId + " " + remaining + " " + reason);
                    }
                });
    }

    long order(long client, Side side, OrderType type, long price, long qty) {
        long id = nextId++;
        Command c = new Command();
        c.setNewOrder(0, id, client, side, type, TimeInForce.GTC, price, 0, qty);
        core.apply(c);
        return id;
    }

    long limit(long client, Side side, long price, long qty) {
        return order(client, side, OrderType.LIMIT, price, qty);
    }

    void cancel(long id) {
        Command c = new Command();
        c.setCancel(0, id);
        core.apply(c);
    }

    void modify(long id, long price, long qty) {
        Command c = new Command();
        c.setModify(0, id, price, qty);
        core.apply(c);
    }

    RiskTracker.Exposure exposure(long client) {
        return core.risk[0].exposureOf(client);
    }

    @Test
    void orderWithinAllLimitsIsAccepted() {
        long id = limit(ALICE, Side.BUY, 100, 50);
        assertTrue(rejects.isEmpty());
        assertTrue(core.engines[0].isActive(id));
    }

    @ParameterizedTest
    @ValueSource(longs = {101, 1_000, Long.MAX_VALUE})
    void quantityAboveMaximumIsRejected(long qty) {
        long id = limit(ALICE, Side.BUY, 100, qty);
        assertEquals(List.of(id + " RISK_MAX_QUANTITY"), rejects);
    }

    @Test
    void notionalAboveMaximumIsRejected() {
        long id = limit(ALICE, Side.BUY, 600, 90);
        assertEquals(List.of(id + " RISK_MAX_NOTIONAL"), rejects);
    }

    @Test
    void marketOrderNotionalUsesLastTradePrice() {
        limit(BOB, Side.SELL, 1_000, 40);
        limit(ALICE, Side.BUY, 1_000, 1);
        rejects.clear();
        long id = order(ALICE, Side.BUY, OrderType.MARKET, 0, 60);
        assertEquals(List.of(id + " RISK_MAX_NOTIONAL"), rejects);
    }

    @Test
    void noCollarBeforeTheFirstTrade() {
        limit(ALICE, Side.BUY, 10, 1);
        limit(ALICE, Side.BUY, 400, 1);
        assertTrue(rejects.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(longs = {94, 106, 1, 9_000})
    void priceFarFromLastTradeIsRejected(long price) {
        limit(BOB, Side.SELL, 100, 1);
        limit(ALICE, Side.BUY, 100, 1);
        long id = limit(ALICE, Side.SELL, price, 1);
        assertEquals(List.of(id + " RISK_PRICE_COLLAR"), rejects);
    }

    @ParameterizedTest
    @ValueSource(longs = {95, 100, 105})
    void priceWithinCollarIsAccepted(long price) {
        limit(BOB, Side.SELL, 100, 1);
        limit(ALICE, Side.BUY, 100, 1);
        limit(ALICE, Side.BUY, price, 1);
        assertTrue(rejects.isEmpty());
    }

    @Test
    void openOrdersCountTowardsPositionLimit() {
        limit(ALICE, Side.BUY, 100, 100);
        long id = limit(ALICE, Side.BUY, 99, 51);
        assertEquals(List.of(id + " RISK_POSITION_LIMIT"), rejects);
        limit(ALICE, Side.BUY, 99, 50);
        assertEquals(1, rejects.size());
    }

    @Test
    void buysAndSellsAreLimitedSeparately() {
        limit(ALICE, Side.BUY, 100, 100);
        limit(ALICE, Side.BUY, 99, 50);
        limit(ALICE, Side.SELL, 120, 100);
        limit(ALICE, Side.SELL, 121, 50);
        assertTrue(rejects.isEmpty());
        assertEquals(150, exposure(ALICE).openBuy());
        assertEquals(150, exposure(ALICE).openSell());
    }

    @Test
    void fillsMovePositionAndReleaseOpenQuantity() {
        limit(BOB, Side.SELL, 100, 80);
        limit(ALICE, Side.BUY, 100, 80);
        assertEquals(80, exposure(ALICE).position());
        assertEquals(0, exposure(ALICE).openBuy());
        assertEquals(-80, exposure(BOB).position());
        assertEquals(0, exposure(BOB).openSell());
    }

    @Test
    void positionLimitAppliesAfterFills() {
        limit(BOB, Side.SELL, 100, 100);
        limit(ALICE, Side.BUY, 100, 100);
        long id = limit(ALICE, Side.BUY, 100, 51);
        assertEquals(List.of(id + " RISK_POSITION_LIMIT"), rejects);
        limit(ALICE, Side.SELL, 100, 100);
        assertEquals(1, rejects.size(), "selling reduces risk, so it is allowed");
    }

    @Test
    void cancellingReleasesOpenQuantity() {
        long id = limit(ALICE, Side.BUY, 100, 100);
        cancel(id);
        assertEquals(0, exposure(ALICE).openBuy());
        limit(ALICE, Side.BUY, 100, 100);
        limit(ALICE, Side.BUY, 100, 50);
        assertTrue(rejects.isEmpty());
    }

    @Test
    void iocRemainderIsReleased() {
        limit(BOB, Side.SELL, 100, 30);
        long id = nextId++;
        Command c = new Command();
        c.setNewOrder(0, id, ALICE, Side.BUY, OrderType.LIMIT, TimeInForce.IOC, 100, 0, 100);
        core.apply(c);
        assertEquals(30, exposure(ALICE).position());
        assertEquals(0, exposure(ALICE).openBuy());
    }

    @Test
    void modifyIncreaseIsChecked() {
        long id = limit(ALICE, Side.BUY, 100, 100);
        limit(ALICE, Side.BUY, 99, 40);
        modify(id, 100, 100);
        modify(id, 100, 90);
        assertEquals(130, exposure(ALICE).openBuy());
        modify(id, 100, 100);
        assertTrue(rejects.isEmpty());
        modify(id, 99, 111);
        assertEquals(List.of(id + " RISK_MAX_QUANTITY"), rejects);
        rejects.clear();
        limit(BOB, Side.SELL, 200, 1);
        modify(id, 101, 100);
        assertTrue(rejects.isEmpty());
    }

    @Test
    void modifyThatWouldBreachPositionIsRejected() {
        long a = limit(ALICE, Side.SELL, 200, 100);
        limit(ALICE, Side.SELL, 201, 50);
        modify(a, 200, 99);
        modify(a, 199, 100);
        assertTrue(rejects.isEmpty());
        long b = limit(ALICE, Side.SELL, 202, 1);
        assertEquals(List.of(b + " RISK_POSITION_LIMIT"), rejects);
    }

    @Test
    void massCancelReleasesEverything() {
        limit(ALICE, Side.BUY, 100, 100);
        limit(ALICE, Side.SELL, 200, 100);
        Command c = new Command();
        c.setCancelAll(ALICE);
        core.apply(c);
        assertEquals(0, exposure(ALICE).openBuy());
        assertEquals(0, exposure(ALICE).openSell());
        assertEquals(2, cancels.size());
    }

    @Test
    void riskStateIsRebuiltByReplay() throws Exception {
        ExchangeConfig config = new ExchangeConfig(
                List.of(new Instrument(0, "RISK", new EngineConfig(1, 10_000, 10_000), LIMITS)),
                dir, 1 << 20, false, 1024, false);
        Exchange first = new Exchange(config, s -> ExecutionListener.NO_OP);
        first.start();
        first.submitOrder(0, 1, BOB, Side.SELL, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 100);
        first.submitOrder(0, 2, ALICE, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 100);
        first.close();

        List<String> seen = new ArrayList<>();
        Exchange second = new Exchange(config, s -> new ExecutionListener() {
            @Override
            public void onRejected(long orderId, RejectReason reason) {
                seen.add(orderId + " " + reason);
            }
        });
        second.start();
        second.submitOrder(0, 3, ALICE, Side.BUY, OrderType.LIMIT, TimeInForce.GTC, 100, 0, 60);
        second.close();
        assertEquals(List.of("3 RISK_POSITION_LIMIT"), seen);
        assertEquals(100, second.risk(0).exposureOf(ALICE).position());
    }

    @Test
    void cancelsAreNeverBlockedByRisk() {
        Command c = new Command();
        c.setCancel(0, 12345);
        assertNull(core.risk[0].check(c));
    }

    @Test
    void limitsValidation() {
        assertThrows(IllegalArgumentException.class, () -> new RiskLimits(0, 1, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> new RiskLimits(1, 1, -1, 1));
        assertThrows(IllegalArgumentException.class, () -> new RiskLimits(1, 1, 0, 0));
    }
}
