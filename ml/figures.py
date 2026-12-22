"""Figures for the README from ml/artifacts/*.json and the saved example floods.

    python3 ml/figures.py --artifacts ml/artifacts --out docs/img
"""
import argparse
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import torch

from train_forecast import GRUForecaster, HIST, SCALE, WARN, MIN_LEVEL

BLUE, ORANGE, AQUA, YELLOW, GRAY = "#257de0", "#f47230", "#00b894", "#f2a600", "#8a8a8a"
INK, MUTED, GRID = "#191919", "#666666", "#e6e6e6"

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": GRID, "axes.labelcolor": MUTED,
    "xtick.color": MUTED, "ytick.color": MUTED, "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8,
    "axes.spines.top": False, "axes.spines.right": False, "axes.titleweight": "bold", "axes.titlesize": 11,
    "axes.titlecolor": INK, "axes.titlelocation": "left", "figure.dpi": 150,
})


def lead_chart(m, out):
    ew = m["early_warning"]
    order = [("threshold", "Threshold only (60 cm)"), ("rule_v1", "Rate-of-rise rule"),
             ("linear_trend", "Linear trend"), ("gbm", "Gradient boosting"), ("gru", "GRU (deployed)")]
    names = [n for _, n in order]
    lead = [ew[k]["median_lead_min"] for k, _ in order]
    early = [ew[k]["warned_10min_early_pct"] for k, _ in order]
    fa = [ew[k]["false_alarm_pct"] for k, _ in order]
    fig, axes = plt.subplots(1, 3, figsize=(11, 3.2), sharey=True)
    for ax, vals, title, fmt in [(axes[0], lead, "Median warning lead time (min)", "{:.0f}"),
                                 (axes[1], early, "Floods warned ≥10 min early (%)", "{:.0f}%"),
                                 (axes[2], fa, "False alarms on non-floods (%)", "{:.1f}%")]:
        colors = [BLUE if n.startswith("GRU") else GRAY for n in names]
        ax.barh(names, vals, color=colors, height=0.55)
        ax.set_title(title, fontsize=10)
        ax.grid(axis="y", visible=False)
        for i, v in enumerate(vals):
            ax.text(v, i, " " + fmt.format(v), va="center", color=INK, fontsize=9)
        ax.set_xlim(0, max(vals) * 1.3 + 0.5)
    axes[0].invert_yaxis()
    n = ew["gru"]["events"]
    fig.suptitle(f"Learned models warn ~4 min earlier than the rule; the GRU has the fewest false alarms ({n} held-out floods, simulated)",
                 x=0.01, ha="left", fontweight="bold", color=INK)
    fig.tight_layout()
    fig.savefig(out, bbox_inches="tight")


def mae_chart(m, out):
    mae = m["mae_cm"]
    hz = [10, 20, 30]
    fig, ax = plt.subplots(figsize=(6.2, 3.4))
    series = [("persistence", "Persistence", GRAY), ("linear_trend", "Linear trend", YELLOW),
              ("gbm", "Gradient boosting", ORANGE), ("gru", "GRU", BLUE)]
    nudge = {"gbm": 0.9, "gru": -0.9}
    for k, label, c in series:
        ys = [mae[k][f"+{h}min"] for h in hz]
        ax.plot(hz, ys, color=c, lw=2, marker="o", ms=5)
        ax.text(30.6, ys[-1] + nudge.get(k, 0), f"{label} {ys[-1]:.1f}", va="center", color=INK, fontsize=9)
    ax.set_xticks(hz, [f"+{h} min" for h in hz])
    ax.set_xlim(8, 40)
    ax.set_ylabel("mean absolute error (cm)")
    ax.set_title("Forecast error grows with horizon; the GRU grows slowest")
    fig.tight_layout()
    fig.savefig(out, bbox_inches="tight")


def example_chart(art, out):
    d = np.load(os.path.join(art, "examples.npz"))
    m = GRUForecaster()
    m.load_state_dict(torch.load(os.path.join(art, "flood_gru.pt")))
    m.eval()
    x, truth = d["x2"], d["t2"]
    lvl = x[:, 0]
    n = len(lvl)
    ts = [t for t in range(HIST, n) if lvl[t - 1] >= MIN_LEVEL]
    W = np.stack([x[t - HIST:t] for t in ts])
    with torch.no_grad():
        p = (m(torch.from_numpy(W / SCALE)).numpy() * SCALE).max(1)
    gru_t = next((t - 1 for t, v, c in zip(ts, p, lvl[np.array(ts) - 1]) if v >= WARN and c < WARN), None)
    rule_t = next((t for t in range(10, n) if lvl[t] >= 20 and lvl[t] - lvl[t - 10:t + 1].min() >= 15), None)
    cross = next(t for t in range(n) if lvl[t] >= WARN)
    lo, hi = max(0, cross - 70), min(n, cross + 40)
    fig, ax = plt.subplots(figsize=(8, 3.4))
    ax.plot(range(lo, hi), lvl[lo:hi], color=BLUE, lw=2)
    ax.axhline(WARN, color=GRAY, lw=1, ls="--")
    ax.text(lo + 1, WARN + 2, "WARNING line 60 cm", color=MUTED, fontsize=9)
    top = ax.get_ylim()[1]
    for t, label, c, y, ha in [(gru_t, "GRU early warning", BLUE, top * 0.95, "right"),
                               (rule_t, "rate-of-rise rule", ORANGE, top * 0.72, "right"),
                               (cross, "water reaches 60 cm", INK, 8, "left")]:
        if t is None:
            continue
        ax.axvline(t, color=c, lw=1.2, ls=":")
        txt = f"{label}\n{cross - t} min before" if t != cross else label
        ax.text(t + (-0.8 if ha == "right" else 0.6), y, txt, color=c, fontsize=9, va="top", ha=ha)
    ax.set_xlabel("minutes")
    ax.set_ylabel("water level (cm)")
    ax.set_title("One held-out flood: the forecaster warns before the rule and before the water")
    fig.tight_layout()
    fig.savefig(out, bbox_inches="tight")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--artifacts", default="ml/artifacts")
    ap.add_argument("--out", default="docs/img")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    m = json.load(open(os.path.join(a.artifacts, "forecast_metrics.json")))
    lead_chart(m, os.path.join(a.out, "early_warning.png"))
    mae_chart(m, os.path.join(a.out, "forecast_mae.png"))
    example_chart(a.artifacts, os.path.join(a.out, "example_flood.png"))
    print("figures written to", a.out)


if __name__ == "__main__":
    main()
