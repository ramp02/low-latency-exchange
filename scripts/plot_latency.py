"""Draws docs/latency.png from the HdrHistogram .hgrm files the latency harness writes.

    python scripts/plot_latency.py docs/benchmarks docs/latency.png
"""
import sys, glob, os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FixedLocator, FuncFormatter

src, out = sys.argv[1], sys.argv[2]
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600"]
TEXT, MUTED, GRID = "#1f1f1f", "#6b6b6b", "#e6e6e6"

def load(name):
    xs, ys = [], []
    for line in open(os.path.join(src, name)):
        p = line.split()
        if len(p) == 4 and not line.lstrip().startswith(("Value", "#")):
            try:
                v, pct = float(p[0]), float(p[1])
            except ValueError:
                continue
            if pct < 1.0:
                xs.append(1 / (1 - pct)); ys.append(v)
    return xs, ys

panels = [
    ("Inside the exchange: sequencer, journal, risk, matching", [
        ("100k/s", "pipeline-100-000-s.hgrm"), ("250k/s", "pipeline-250-000-s.hgrm"),
        ("500k/s", "pipeline-500-000-s.hgrm"), ("1M/s", "pipeline-1-000-000-s.hgrm")]),
    ("Wire to wire: TCP round trip through the gateway", [
        ("10k/s", "TCP-round-trip-10-000-s.hgrm"), ("25k/s", "TCP-round-trip-25-000-s.hgrm"),
        ("50k/s", "TCP-round-trip-50-000-s.hgrm")]),
]
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10})
fig, axes = plt.subplots(1, 2, figsize=(12, 4.6), dpi=150)
fig.patch.set_facecolor("white")
ticks = [2, 10, 100, 1000, 10000, 100000]
labels = ["50%", "90%", "99%", "99.9%", "99.99%", "99.999%"]
for ax, (title, runs) in zip(axes, panels):
    for i, (label, f) in enumerate(runs):
        xs, ys = load(f)
        ax.plot(xs, ys, color=SERIES[i], linewidth=2, label=label)
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.xaxis.set_major_locator(FixedLocator(ticks))
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: labels[ticks.index(v)] if v in ticks else ""))
    ax.xaxis.set_minor_locator(FixedLocator([]))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g} µs" if v < 1000 else f"{v/1000:g} ms"))
    ax.set_xlim(1, 200000)
    ax.set_title(title, loc="left", color=TEXT, fontsize=11, pad=10)
    ax.set_xlabel("percentile", color=MUTED)
    ax.grid(True, which="major", color=GRID, linewidth=0.8); ax.set_axisbelow(True)
    for s in ("top", "right"): ax.spines[s].set_visible(False)
    for s in ("left", "bottom"): ax.spines[s].set_color(GRID)
    ax.tick_params(colors=MUTED, length=0)
    ax.legend(title="offered load", frameon=False, labelcolor=TEXT, title_fontsize=9, loc="upper left")
axes[0].set_ylabel("latency (log scale)", color=MUTED)
fig.text(0.01, 0.01, "Fixed-rate load, latency from each order's scheduled send time (corrects for coordinated omission). "
         "i5-9300H laptop, Windows 11, Java 25.", color=MUTED, fontsize=8)
fig.tight_layout(rect=(0, 0.04, 1, 1))
fig.savefig(out, facecolor="white")
