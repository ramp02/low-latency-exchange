import random
import threading
import unittest
from types import SimpleNamespace

from tradingbots.protocol import Side
from tradingbots.strategies import (FairValue, FundamentalTrader, MarketMaker, MeanReversionTrader,
                                    MomentumTrader, NoiseTrader, ema)


class FakeClient:
    def __init__(self):
        self.positions = {}
        self.sent = []          # (kind, symbol, side, price, qty)
        self.cancelled = []
        self._next = 0
        self._live = {}
        self.closed = threading.Event()

    def position(self, symbol):
        return self.positions.get(symbol, 0)

    def _order(self, kind, symbol, side, price, qty):
        self._next += 1
        self.sent.append((kind, symbol, side, price, qty))
        if kind == "limit":
            self._live[self._next] = SimpleNamespace(client_order_id=self._next, symbol=symbol)
        return self._next

    def limit(self, symbol, side, price, qty, tif=None):
        return self._order("limit", symbol, side, price, qty)

    def ioc(self, symbol, side, price, qty):
        return self._order("ioc", symbol, side, price, qty)

    def cancel(self, cid):
        self.cancelled.append(cid)
        self._live.pop(cid, None)

    def live_orders(self, symbol=None):
        return [o for o in self._live.values() if symbol is None or o.symbol == symbol]


class FakeFeed:
    def __init__(self, bid=None, ask=None, last=None):
        self.bid, self.ask, self.last = bid, ask, last

    def best_bid(self, s):
        return self.bid

    def best_ask(self, s):
        return self.ask

    def mid(self, s):
        return None if self.bid is None or self.ask is None else (self.bid + self.ask) / 2

    def last_price(self, s):
        return self.last


def make(cls, feed, **kwargs):
    client = FakeClient()
    bot = cls("bot", client, feed, [0], {0: 10_000}, random.Random(1), **kwargs)
    return bot, client


class MarketMakerTest(unittest.TestCase):

    def test_flat_book_quotes_symmetrically_around_fair(self):
        bot, _ = make(MarketMaker, FakeFeed(), half_spread_bps=10, max_position=1_000)
        targets = bot.targets(0, 10_000.0)
        self.assertEqual({Side.BUY: 9_990, Side.SELL: 10_010}, targets)

    def test_long_inventory_skews_both_quotes_down(self):
        bot, client = make(MarketMaker, FakeFeed(), half_spread_bps=10, max_position=1_000)
        client.positions[0] = 500
        targets = bot.targets(0, 10_000.0)
        self.assertLess(targets[Side.BUY], 9_990)
        self.assertLess(targets[Side.SELL], 10_010)

    def test_stops_quoting_the_side_that_breaches_the_limit(self):
        bot, client = make(MarketMaker, FakeFeed(), size=60, max_position=1_000)
        client.positions[0] = 980
        targets = bot.targets(0, 10_000.0)
        self.assertIsNone(targets[Side.BUY])
        self.assertIsNotNone(targets[Side.SELL])

    def test_keeps_quotes_that_are_still_close_and_replaces_far_ones(self):
        feed = FakeFeed(last=10_000)
        bot, client = make(MarketMaker, feed, half_spread_bps=10, requote_bps=5, levels=3, level_step_bps=5)
        bot.on_tick(0)
        self.assertEqual(6, len(client.sent))
        bids = sorted((s[3] for s in client.sent if s[2] is Side.BUY), reverse=True)
        asks = sorted(s[3] for s in client.sent if s[2] is Side.SELL)
        self.assertEqual([9_990, 9_985, 9_980], bids)
        self.assertEqual([10_010, 10_015, 10_020], asks)
        bot.on_tick(0)
        self.assertEqual(6, len(client.sent), "unchanged market: keep queue priority")
        feed.last = 10_300
        for _ in range(20):
            bot.on_tick(0)
        self.assertGreater(len(client.sent), 6)
        self.assertTrue(client.cancelled)


class MomentumTest(unittest.TestCase):

    def test_signal_follows_the_trend_after_warm_up(self):
        bot, _ = make(MomentumTrader, FakeFeed(), fast=3, slow=10, threshold_bps=1)
        signals = [bot.signal(0, 100.0 + i) for i in range(30)]
        self.assertEqual([0] * 9, signals[:9])
        self.assertEqual(1, signals[-1])
        falling = [bot.signal(0, 130.0 - 2 * i) for i in range(30)]
        self.assertEqual(-1, falling[-1])

    def test_buys_into_an_uptrend_through_the_ask(self):
        feed = FakeFeed(bid=10_100, ask=10_102)
        bot, client = make(MomentumTrader, feed, fast=2, slow=4, threshold_bps=1, size=7)
        for price in range(10_000, 10_100, 5):
            feed.last = price
            bot.on_tick(0)
        kind, _, side, price, qty = client.sent[-1]
        self.assertEqual(("ioc", Side.BUY, 7), (kind, side, qty))
        self.assertGreaterEqual(price, 10_102)

    def test_respects_the_position_limit(self):
        feed = FakeFeed(bid=10_100, ask=10_102)
        bot, client = make(MomentumTrader, feed, fast=2, slow=4, threshold_bps=1, size=50, max_position=60)
        client.positions[0] = 60
        for price in range(10_000, 10_100, 5):
            feed.last = price
            bot.on_tick(0)
        self.assertFalse([s for s in client.sent if s[2] is Side.BUY])


class MeanReversionTest(unittest.TestCase):

    def test_sells_a_spike_and_buys_a_dip(self):
        bot, _ = make(MeanReversionTrader, FakeFeed(), window=20)
        for _ in range(19):
            bot.zscore(0, 100.0 + random.Random(3).random())
        self.assertGreater(bot.zscore(0, 110.0), 1.6)
        self.assertLess(bot.zscore(0, 90.0), -1.6)


class FundamentalTest(unittest.TestCase):

    def test_trades_only_with_enough_edge(self):
        fair = FairValue({0: 10_000}, volatility_bps=0, rng=random.Random(1))
        feed = FakeFeed(bid=9_950, ask=9_960)
        bot, client = make(FundamentalTrader, feed, fair_value=fair, edge_bps=25)
        self.assertEqual(Side.BUY, bot.decide(0))           # ask 0.4% below fair
        feed.bid, feed.ask = 9_990, 9_995
        self.assertIsNone(bot.decide(0))                    # inside the edge
        feed.bid, feed.ask = 10_040, 10_050
        self.assertEqual(Side.SELL, bot.decide(0))
        bot.on_tick(0)
        self.assertEqual(("ioc", 0, Side.SELL), client.sent[-1][:3])


class NoiseTest(unittest.TestCase):

    def test_leans_back_towards_flat_near_the_limit(self):
        feed = FakeFeed(bid=9_999, ask=10_001)
        bot, client = make(NoiseTrader, feed, probability=1.0, max_position=100)
        client.positions[0] = 95
        for _ in range(20):
            bot.on_tick(0)
        self.assertTrue(all(s[2] is Side.SELL for s in client.sent))


class HelpersTest(unittest.TestCase):

    def test_ema(self):
        self.assertEqual(5.0, ema(None, 5.0, 10))
        self.assertAlmostEqual(5.0 + (2 / 11) * 6, ema(5.0, 11.0, 10))

    def test_fair_value_walks_but_stays_positive(self):
        fair = FairValue({0: 10_000}, volatility_bps=50, rng=random.Random(2))
        for _ in range(1_000):
            fair.step()
        self.assertGreater(fair.value(0), 0)
        self.assertNotEqual(10_000, fair.value(0))


if __name__ == "__main__":
    unittest.main()
