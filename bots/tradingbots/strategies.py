"""Trading strategies. Each bot owns one OrderClient session and reads the shared market data feed.

Prices are integer ticks throughout. A bot's ``on_tick(symbol)`` is called repeatedly from its own
thread; it looks at the market and its own position, then sends, cancels or keeps orders.
"""
from __future__ import annotations

import math
import random
import statistics
import threading
from collections import deque
from dataclasses import dataclass
from typing import Deque, Dict, List, Optional

from .client import OrderClient
from .marketdata import MarketDataFeed
from .protocol import Side


class FairValue:
    """
    A hidden "true" price per symbol that drifts as a random walk (think news arriving). Only the
    fundamental traders can see it; everyone else has to infer it from the market.
    """

    def __init__(self, start: Dict[int, int], volatility_bps: float, rng: random.Random) -> None:
        self._values = {s: float(p) for s, p in start.items()}
        self._volatility = volatility_bps / 10_000
        self._rng = rng
        self._lock = threading.Lock()

    def step(self) -> None:
        with self._lock:
            for s, v in self._values.items():
                self._values[s] = v * math.exp(self._rng.gauss(0, self._volatility))

    def value(self, symbol: int) -> float:
        with self._lock:
            return self._values[symbol]


def ema(previous: Optional[float], value: float, span: int) -> float:
    alpha = 2 / (span + 1)
    return value if previous is None else previous + alpha * (value - previous)


class Bot:
    """Base class: the run loop, a reference price and position limits."""

    kind = "bot"

    def __init__(self, name: str, client: OrderClient, feed: MarketDataFeed, symbols: List[int],
                 start_prices: Dict[int, int], rng: random.Random, max_position: int = 1_000) -> None:
        self.name = name
        self.client = client
        self.feed = feed
        self.symbols = symbols
        self.start_prices = start_prices
        self.rng = rng
        self.max_position = max_position
        self.error: Optional[BaseException] = None

    def run(self, stop: threading.Event, interval: float) -> None:
        try:
            while not stop.is_set() and not self.client.closed.is_set():
                for symbol in self.symbols:
                    self.on_tick(symbol)
                stop.wait(interval * self.rng.uniform(0.6, 1.4))  # jitter so bots don't move in lockstep
        except (ConnectionError, OSError) as e:
            if not stop.is_set():
                self.error = e

    def on_tick(self, symbol: int) -> None:
        raise NotImplementedError

    def reference_price(self, symbol: int) -> float:
        """Mid if both sides are quoted, else the last trade, else the starting price."""
        mid = self.feed.mid(symbol)
        if mid is not None:
            return mid
        last = self.feed.last_price(symbol)
        return float(last) if last is not None else float(self.start_prices[symbol])

    def room(self, symbol: int, side: Side) -> int:
        """How much more can be bought (or sold) before reaching the position limit."""
        position = self.client.position(symbol)
        return max(0, self.max_position - side.sign * position)

    def take(self, symbol: int, side: Side, quantity: int, slippage_bps: float = 20) -> Optional[int]:
        """Crosses the spread with an IOC limited to a little past the best opposite price."""
        quantity = min(quantity, self.room(symbol, side))
        touch = self.feed.best_ask(symbol) if side is Side.BUY else self.feed.best_bid(symbol)
        if quantity <= 0 or touch is None:
            return None
        limit = touch * (1 + side.sign * slippage_bps / 10_000)
        return self.client.ioc(symbol, side, int(math.ceil(limit) if side is Side.BUY else math.floor(limit)), quantity)


@dataclass
class Quote:
    order_id: int
    price: int


class MarketMaker(Bot):
    """
    Quotes a bid and an ask around a smoothed reference price and earns the spread.

    Inventory risk is managed by skewing: holding a long position moves both quotes down, so the
    ask is more likely to be hit (selling the inventory) and the bid less likely. At the position
    limit it stops quoting the side that would make the position bigger.
    """

    kind = "market maker"

    def __init__(self, *args, half_spread_bps: float = 6, size: int = 60, requote_bps: float = 2,
                 levels: int = 3, level_step_bps: float = 4, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.half_spread = half_spread_bps / 10_000
        self.size = size
        self.requote = requote_bps / 10_000
        self.levels = levels
        self.level_step = level_step_bps / 10_000
        self._fair: Dict[int, float] = {}
        self._quotes: Dict[int, Dict[tuple, Optional[Quote]]] = {}

    def targets(self, symbol: int, fair: float) -> Dict[Side, Optional[int]]:
        position = self.client.position(symbol)
        inventory = max(-1.0, min(1.0, position / self.max_position))
        skew = -inventory * self.half_spread * fair         # up to one half-spread against inventory
        bid = math.floor(fair * (1 - self.half_spread) + skew)
        ask = math.ceil(fair * (1 + self.half_spread) + skew)
        if ask <= bid:
            ask = bid + 1
        return {
            Side.BUY: bid if self.room(symbol, Side.BUY) >= self.size else None,
            Side.SELL: ask if self.room(symbol, Side.SELL) >= self.size else None,
        }

    def on_tick(self, symbol: int) -> None:
        last = self.feed.last_price(symbol)
        observed = float(last) if last is not None else self.reference_price(symbol)
        fair = self._fair[symbol] = ema(self._fair.get(symbol), observed, span=10)
        quotes = self._quotes.setdefault(symbol, {})
        live = {o.client_order_id for o in self.client.live_orders(symbol)}
        step = max(1, round(self.level_step * fair))

        # layered quotes: level 0 at the target, deeper levels further away and larger
        for side, best in self.targets(symbol, fair).items():
            for level in range(self.levels):
                key = (side, level)
                quote = quotes.get(key)
                if quote is not None and quote.order_id not in live:
                    quote = quotes[key] = None               # filled or cancelled
                target = None if best is None else best - side.sign * level * step
                if target is None:
                    if quote is not None:
                        self.client.cancel(quote.order_id)
                        quotes[key] = None
                    continue
                if quote is not None and abs(quote.price - target) <= self.requote * fair:
                    continue                                 # close enough: keep queue priority
                if quote is not None:
                    self.client.cancel(quote.order_id)
                size = max(1, int(self.size * (1 + level) * self.rng.uniform(0.7, 1.3)))
                quotes[key] = Quote(self.client.limit(symbol, side, target, size), target)


class MomentumTrader(Bot):
    """Trend follower: buys when the fast moving average of trade prices is above the slow one."""

    kind = "momentum"

    def __init__(self, *args, fast: int = 6, slow: int = 24, threshold_bps: float = 4, size: int = 40,
                 **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.fast_span, self.slow_span = fast, slow
        self.threshold = threshold_bps / 10_000
        self.size = size
        self._fast: Dict[int, float] = {}
        self._slow: Dict[int, float] = {}
        self._samples: Dict[int, int] = {}

    def signal(self, symbol: int, price: float) -> int:
        """+1 trend up, -1 trend down, 0 no clear trend (or still warming up)."""
        fast = self._fast[symbol] = ema(self._fast.get(symbol), price, self.fast_span)
        slow = self._slow[symbol] = ema(self._slow.get(symbol), price, self.slow_span)
        self._samples[symbol] = self._samples.get(symbol, 0) + 1
        if self._samples[symbol] < self.slow_span:
            return 0
        if fast > slow * (1 + self.threshold):
            return 1
        if fast < slow * (1 - self.threshold):
            return -1
        return 0

    def on_tick(self, symbol: int) -> None:
        last = self.feed.last_price(symbol)
        if last is None:
            return
        direction = self.signal(symbol, float(last))
        position = self.client.position(symbol)
        if direction > 0:
            self.take(symbol, Side.BUY, self.size)
        elif direction < 0:
            self.take(symbol, Side.SELL, self.size)
        elif position != 0 and self.rng.random() < 0.3:
            # no trend any more: scale out of the position
            side = Side.SELL if position > 0 else Side.BUY
            self.take(symbol, side, min(abs(position), self.size))


class MeanReversionTrader(Bot):
    """Fades moves: sells when the price is unusually far above its recent average, buys when below."""

    kind = "mean reversion"

    def __init__(self, *args, window: int = 60, entry_z: float = 1.6, exit_z: float = 0.3, size: int = 30,
                 **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.window, self.entry_z, self.exit_z, self.size = window, entry_z, exit_z, size
        self._prices: Dict[int, Deque[float]] = {}

    def zscore(self, symbol: int, price: float) -> Optional[float]:
        prices = self._prices.setdefault(symbol, deque(maxlen=self.window))
        prices.append(price)
        if len(prices) < self.window // 2:
            return None
        sd = statistics.pstdev(prices)
        if sd == 0:
            return 0.0
        return (price - statistics.fmean(prices)) / sd

    def on_tick(self, symbol: int) -> None:
        last = self.feed.last_price(symbol)
        if last is None:
            return
        z = self.zscore(symbol, float(last))
        if z is None:
            return
        position = self.client.position(symbol)
        if z > self.entry_z:
            self.take(symbol, Side.SELL, self.size)
        elif z < -self.entry_z:
            self.take(symbol, Side.BUY, self.size)
        elif abs(z) < self.exit_z and position != 0:
            side = Side.SELL if position > 0 else Side.BUY
            self.take(symbol, side, min(abs(position), self.size))


class FundamentalTrader(Bot):
    """Knows the hidden fair value and trades when the market price is far enough away from it."""

    kind = "fundamental"

    def __init__(self, *args, fair_value: FairValue, edge_bps: float = 25, size: int = 50, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.fair_value = fair_value
        self.edge = edge_bps / 10_000
        self.size = size

    def decide(self, symbol: int) -> Optional[Side]:
        fair = self.fair_value.value(symbol)
        ask, bid = self.feed.best_ask(symbol), self.feed.best_bid(symbol)
        if ask is not None and ask < fair * (1 - self.edge):
            return Side.BUY
        if bid is not None and bid > fair * (1 + self.edge):
            return Side.SELL
        return None

    def on_tick(self, symbol: int) -> None:
        side = self.decide(symbol)
        if side is not None:
            self.take(symbol, side, self.size, slippage_bps=5)


class NoiseTrader(Bot):
    """Trades at random. Real markets are full of orders with no information in them; so is this one."""

    kind = "noise"

    def __init__(self, *args, probability: float = 0.35, max_size: int = 40, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.probability = probability
        self.max_size = max_size

    def on_tick(self, symbol: int) -> None:
        if self.rng.random() >= self.probability:
            return
        side = Side.BUY if self.rng.random() < 0.5 else Side.SELL
        position = self.client.position(symbol)
        if abs(position) > self.max_position * 0.8:
            side = Side.SELL if position > 0 else Side.BUY   # lean back towards flat near the limit
        self.take(symbol, side, self.rng.randint(1, self.max_size), slippage_bps=30)
