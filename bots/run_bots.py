"""
Runs a population of trading bots against a running exchange and prints the P&L leaderboard.

    python bots/run_bots.py --seconds 120

Each bot is its own TCP session with its own client ID. They all read the same WebSocket market
data feed. Only the Python standard library is needed.
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Dict, List

sys.path.insert(0, str(Path(__file__).resolve().parent))

from tradingbots.client import OrderClient  # noqa: E402
from tradingbots.marketdata import MarketDataFeed  # noqa: E402
from tradingbots.strategies import (Bot, FairValue, FundamentalTrader, MarketMaker,  # noqa: E402
                                    MeanReversionTrader, MomentumTrader, NoiseTrader)

START_PRICES = {0: 10_000, 1: 4_250, 2: 25_000}   # ticks: 100.00, 42.50, 250.00

POPULATION = [
    # (name prefix, class, count, extra arguments)
    ("MarketMaker", MarketMaker, 2, {"max_position": 3_000}),
    ("Momentum", MomentumTrader, 2, {"max_position": 800}),
    ("MeanRevert", MeanReversionTrader, 2, {"max_position": 800}),
    ("Fundamental", FundamentalTrader, 2, {"max_position": 2_000}),
    ("Noise", NoiseTrader, 4, {"max_position": 600}),
]


def http_json(base: str, path: str, method: str = "GET") -> dict:
    request = urllib.request.Request(base + path, method=method)
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.loads(response.read())


def register_name(base: str, client_id: int, name: str) -> None:
    query = urllib.parse.urlencode({"id": client_id, "name": name})
    http_json(base, f"/api/participants?{query}", method="POST")


def leaderboard(base: str, limit: int = 500) -> List[dict]:
    return http_json(base, f"/api/leaderboard?limit={limit}")["leaderboard"]


def print_leaderboard(base: str, limit: int = 15) -> List[dict]:
    rows = leaderboard(base, limit)
    print(f"\n{'#':>3}  {'name':<15} {'P&L':>12} {'volume':>9} {'fills':>7}")
    for r in rows:
        print(f"{r['rank']:>3}  {r['name']:<15} {r['pnl'] / 100:>12,.2f} {r['volume']:>9,} {r['fills']:>7,}")
    return rows


def build_bots(args, feed: MarketDataFeed, fair: FairValue, symbols: List[int]) -> List[Bot]:
    bots: List[Bot] = []
    client_id = args.first_client_id
    for prefix, cls, count, extra in POPULATION:
        for i in range(1, count + 1):
            name = f"{prefix}-{i}"
            client = OrderClient(args.host, args.order_port, client_id).connect()
            kwargs = dict(extra)
            if cls is FundamentalTrader:
                kwargs["fair_value"] = fair
            bot = cls(name, client, feed, symbols, START_PRICES, random.Random(args.seed * 1_000 + client_id), **kwargs)
            bots.append(bot)
            client_id += 1
    return bots


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--order-port", type=int, default=9000)
    parser.add_argument("--web-port", type=int, default=8080)
    parser.add_argument("--seconds", type=float, default=60)
    parser.add_argument("--interval", type=float, default=0.05, help="seconds between a bot's decisions")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--first-client-id", type=int, default=101)
    parser.add_argument("--volatility-bps", type=float, default=4, help="fair value move per step")
    args = parser.parse_args(argv)

    base = f"http://{args.host}:{args.web_port}"
    feed = MarketDataFeed().connect(args.host, args.web_port)
    symbols = sorted(feed.symbols)
    fair = FairValue({s: START_PRICES.get(s, 10_000) for s in symbols}, args.volatility_bps, random.Random(args.seed))

    bots = build_bots(args, feed, fair, symbols)
    # the ledger may already hold earlier sessions, so compare against what it had before this run
    baseline = {r["client"]: r["fills"] for r in leaderboard(base)}
    for bot in bots:
        register_name(base, bot.client.client_id, bot.name)
    print(f"{len(bots)} bots trading {', '.join(feed.symbols[s] for s in symbols)} for {args.seconds:.0f}s")

    stop = threading.Event()
    threads = [threading.Thread(target=bot.run, args=(stop, args.interval), name=bot.name, daemon=True)
               for bot in bots]
    for t in threads:
        t.start()

    deadline = time.monotonic() + args.seconds
    next_report = time.monotonic() + 15
    try:
        while time.monotonic() < deadline:
            fair.step()
            time.sleep(0.25)
            if time.monotonic() >= next_report:
                print_leaderboard(base, limit=5)
                next_report += 15
    except KeyboardInterrupt:
        print("\nstopping")
    finally:
        stop.set()
        for t in threads:
            t.join(timeout=2)
        for bot in bots:
            bot.client.cancel_all()
        time.sleep(0.5)
        for bot in bots:
            bot.client.close()
        feed.close()
        time.sleep(1.0)  # let the ledger commit the last trades

    print("\nFinal leaderboard (from the exchange's SQL ledger):")
    print_leaderboard(base, limit=len(bots))
    rows = leaderboard(base)
    fills: Dict[int, int] = {r["client"]: r["fills"] - baseline.get(r["client"], 0) for r in rows}
    mismatched = [b.name for b in bots if b.client.fill_count != fills.get(b.client.client_id, 0)]
    errors = [f"{b.name}: {b.error}" for b in bots if b.error]
    total_fills = sum(b.client.fill_count for b in bots)
    print(f"\n{total_fills:,} fills. Every bot's own fill count matches the ledger: "
          f"{'yes' if not mismatched else 'NO ' + str(mismatched)}")
    print(f"Sum of P&L over every participant (trading is zero-sum, so 0): {sum(r['pnl'] for r in rows) / 100:,.2f}")
    if errors:
        print("Bot errors:", *errors, sep="\n  ")
    return 0 if not mismatched and not errors else 1


if __name__ == "__main__":
    sys.exit(main())
