"""Train and evaluate the flood forecaster.

Task: from the last 60 minutes of (house level, village mean, district max), predict the
house's water level 10, 20 and 30 minutes ahead, then raise an early warning when the
forecast crosses the WARNING line (60 cm) before the water does.

Models, simplest first, all judged on the same held-out flood events:
  persistence      level stays where it is (lower bound)
  linear trend     extrapolate the last 10 minutes' slope
  rule (prod v1)   the alert engine's rate-of-rise rule: >=15 cm in 10 min at >=20 cm
  GBM              gradient boosting on hand-made features (slopes, village/district signals)
  GRU              small recurrent net on the raw 60-minute sequences (exported to Go)

Splits are by scenario (flood event), never by row, so no event leaks into training.

    python3 ml/train_forecast.py --data ml/data/floods.csv --out ml/artifacts
"""
import argparse
import json
import math
import os
import time

import numpy as np
import pandas as pd
import torch
from sklearn.ensemble import HistGradientBoostingRegressor

HIST = 60
HORIZONS = [10, 20, 30]
WARN = 60.0
MIN_LEVEL = 10.0  # do not forecast for houses that are dry (saves compute, avoids noise alarms)
SCALE = 100.0


def load(path):
    t = time.time()
    df = pd.read_csv(path, usecols=["scenario", "kind", "house", "minute", "level", "true_level",
                                    "village_mean", "district_max", "fault"],
                     dtype={"scenario": np.int32, "minute": np.int16, "level": np.float32, "true_level": np.float32,
                            "village_mean": np.float32, "district_max": np.float32,
                            "kind": str, "house": str, "fault": str}, keep_default_na=False, low_memory=False)
    df["fault"] = df["fault"].fillna("")
    print(f"loaded {len(df):,} rows in {time.time() - t:.1f}s")
    return df


def trajectories(df):
    """Group into (scenario, house) arrays: [minutes, 3] features, true level, has_fault, kind."""
    out = []
    for (s, h), g in df.groupby(["scenario", "house"], sort=False):
        g = g.sort_values("minute")
        x = g[["level", "village_mean", "district_max"]].to_numpy(np.float32)
        out.append({"scenario": s, "house": h, "kind": g["kind"].iat[0], "x": x,
                    "truth": g["true_level"].to_numpy(np.float32), "fault": (g["fault"] != "").any()})
    return out


def windows(trajs, stride, only_active):
    """Sliding windows -> X [n, HIST, 3], y [n, len(HORIZONS)], current level [n]."""
    X, Y = [], []
    hmax = max(HORIZONS)
    for tr in trajs:
        x = tr["x"]
        n = len(x)
        for t in range(HIST, n - hmax, stride):
            cur = x[t - 1, 0]
            if only_active and cur < MIN_LEVEL and x[t - 1, 1] < MIN_LEVEL:
                continue
            X.append(x[t - HIST:t])
            Y.append([x[t - 1 + h, 0] for h in HORIZONS])
    return np.asarray(X, np.float32), np.asarray(Y, np.float32)


def gbm_features(X):
    lvl, vm, dm = X[:, :, 0], X[:, :, 1], X[:, :, 2]
    f = [lvl[:, -1], vm[:, -1], dm[:, -1]]
    for k in (5, 10, 20, 30, 59):
        f += [lvl[:, -1] - lvl[:, -1 - k], vm[:, -1] - vm[:, -1 - k], dm[:, -1] - dm[:, -1 - k]]
    f += [lvl[:, -10:].std(1), lvl.max(1), dm[:, -1] - vm[:, -1], vm[:, -1] - lvl[:, -1]]
    return np.stack(f, 1)


class GRUForecaster(torch.nn.Module):
    def __init__(self, hidden=32):
        super().__init__()
        self.gru = torch.nn.GRU(3, hidden, batch_first=True)
        self.head = torch.nn.Linear(hidden, len(HORIZONS))

    def forward(self, x):  # x already scaled
        _, h = self.gru(x)
        return x[:, -1, :1] + self.head(h[-1])  # predict change from the current level


def train_gru(Xtr, Ytr, Xva, Yva, epochs, seed=0):
    torch.manual_seed(seed)
    torch.set_num_threads(max(1, os.cpu_count() or 1))
    m = GRUForecaster()
    opt = torch.optim.Adam(m.parameters(), lr=3e-3)
    sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, epochs)
    xt, yt = torch.from_numpy(Xtr / SCALE), torch.from_numpy(Ytr / SCALE)
    xv, yv = torch.from_numpy(Xva / SCALE), torch.from_numpy(Yva / SCALE)
    best, best_state = 1e9, None
    for ep in range(epochs):
        m.train()
        perm = torch.randperm(len(xt))
        t = time.time()
        for i in range(0, len(xt), 512):
            idx = perm[i:i + 512]
            loss = torch.nn.functional.smooth_l1_loss(m(xt[idx]), yt[idx], beta=0.02)
            opt.zero_grad()
            loss.backward()
            opt.step()
        sched.step()
        m.eval()
        with torch.no_grad():
            mae = (m(xv) - yv).abs().mean().item() * SCALE
        print(f"  epoch {ep + 1}/{epochs}  val MAE {mae:.2f} cm  ({time.time() - t:.0f}s)")
        if mae < best:
            best, best_state = mae, {k: v.clone() for k, v in m.state_dict().items()}
    m.load_state_dict(best_state)
    return m


def gru_predict(m, X):
    with torch.no_grad():
        out = []
        for i in range(0, len(X), 8192):
            out.append(m(torch.from_numpy(X[i:i + 8192] / SCALE)).numpy() * SCALE)
    return np.concatenate(out) if out else np.zeros((0, len(HORIZONS)), np.float32)


def linear_predict(X):
    lvl = X[:, :, 0]
    slope = (lvl[:, -1] - lvl[:, -11]) / 10.0
    return np.stack([lvl[:, -1] + slope * h for h in HORIZONS], 1)


# ---------------- early-warning evaluation ----------------

def warning_eval(trajs, predictors):
    """For each held-out trajectory, find when each method first warns and when the true
    level crosses WARN. Returns a table of lead times and false alarms per method."""
    res = {name: {"leads": [], "missed": 0, "false": 0, "quiet": 0} for name in list(predictors) + ["threshold", "rule_v1"]}
    events = 0
    for tr in trajs:
        if tr["fault"]:
            continue
        x, truth = tr["x"], tr["truth"]
        n = len(x)
        cross = next((t for t in range(n) if truth[t] >= WARN), None)
        lvl = x[:, 0]
        # Windows ending at every minute (alarm decisions are made each minute).
        ts = [t for t in range(HIST, n) if lvl[t - 1] >= MIN_LEVEL]
        alarms = {}
        if ts:
            W = np.stack([x[t - HIST:t] for t in ts])
            for name, fn in predictors.items():
                p = fn(W).max(1)
                hit = [t for t, v, cur in zip(ts, p, lvl[np.array(ts) - 1]) if v >= WARN and cur < WARN]
                alarms[name] = hit[0] - 1 if hit else None
        # rule v1: rise >= 15 cm over 10 min at >= 20 cm (or the threshold itself)
        r1 = [t for t in range(10, n) if lvl[t] >= 20 and lvl[t] - lvl[t - 10:t + 1].min() >= 15 and lvl[t] < WARN]
        alarms["rule_v1"] = r1[0] if r1 else None
        alarms["threshold"] = None
        obs_cross = next((t for t in range(n) if lvl[t] >= WARN), None)
        if cross is not None:
            events += 1
        for name in res:
            a = alarms.get(name)
            first = min([v for v in (a, obs_cross) if v is not None], default=None)
            if cross is not None:
                if first is None:
                    res[name]["missed"] += 1
                else:
                    res[name]["leads"].append(max(0, cross - first))
            else:
                if a is not None and (obs_cross is None):
                    res[name]["false"] += 1
                else:
                    res[name]["quiet"] += 1
    table = {}
    for name, r in res.items():
        leads = np.array(r["leads"]) if r["leads"] else np.array([0])
        nonevents = r["false"] + r["quiet"]
        table[name] = {
            "events": events,
            "median_lead_min": float(np.median(leads)),
            "mean_lead_min": float(leads.mean()),
            "warned_10min_early_pct": float((leads >= 10).mean() * 100),
            "missed": r["missed"],
            "false_alarm_pct": float(100 * r["false"] / max(1, nonevents)),
            "non_events": nonevents,
        }
    return table


def export_gru(m, path, Xsample):
    sd = {k: v.numpy().tolist() for k, v in m.state_dict().items()}
    model = {
        "type": "gru", "input": 3, "hidden": m.gru.hidden_size, "history_minutes": HIST, "horizons_min": HORIZONS,
        "scale": SCALE, "features": ["level", "village_mean", "district_max"],
        "w_ih": sd["gru.weight_ih_l0"], "w_hh": sd["gru.weight_hh_l0"],
        "b_ih": sd["gru.bias_ih_l0"], "b_hh": sd["gru.bias_hh_l0"],
        "head_w": sd["head.weight"], "head_b": sd["head.bias"],
        "residual": True,
    }
    # Test vectors so the Go implementation can prove it matches PyTorch.
    vec = Xsample[:8]
    model["test_inputs"] = vec.tolist()
    model["test_outputs"] = gru_predict(m, vec).tolist()
    with open(path, "w") as f:
        json.dump(model, f)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="ml/data/floods.csv")
    ap.add_argument("--out", default="ml/artifacts")
    ap.add_argument("--epochs", type=int, default=8)
    ap.add_argument("--stride", type=int, default=4)
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)

    df = load(args.data)
    trajs = trajectories(df)
    del df
    scen = sorted({t["scenario"] for t in trajs})
    rng = np.random.default_rng(0)
    rng.shuffle(scen)
    n = len(scen)
    tr_s, va_s = set(scen[: int(0.7 * n)]), set(scen[int(0.7 * n): int(0.85 * n)])
    split = {"train": [], "val": [], "test": []}
    for t in trajs:
        k = "train" if t["scenario"] in tr_s else "val" if t["scenario"] in va_s else "test"
        split[k].append(t)
    clean = {k: [t for t in v if not t["fault"]] for k, v in split.items()}
    print({k: len(v) for k, v in split.items()}, "trajectories (train/val/test, split by flood event)")

    Xtr, Ytr = windows(clean["train"], args.stride, True)
    Xva, Yva = windows(clean["val"], args.stride, True)
    Xte, Yte = windows(clean["test"], 1, True)
    print(f"windows: train {len(Xtr):,}  val {len(Xva):,}  test {len(Xte):,}")

    t = time.time()
    gbms = []
    Ftr = gbm_features(Xtr)
    for i, h in enumerate(HORIZONS):
        g = HistGradientBoostingRegressor(max_iter=300, learning_rate=0.08, max_leaf_nodes=31, random_state=0)
        g.fit(Ftr, Ytr[:, i] - Xtr[:, -1, 0])
        gbms.append(g)
    print(f"GBM trained in {time.time() - t:.0f}s")

    def gbm_predict(X):
        F = gbm_features(X)
        return np.stack([X[:, -1, 0] + g.predict(F) for g in gbms], 1)

    print("training GRU")
    t = time.time()
    gru = train_gru(Xtr, Ytr, Xva, Yva, args.epochs)
    print(f"GRU trained in {time.time() - t:.0f}s")

    preds = {
        "persistence": lambda X: np.repeat(X[:, -1:, 0], len(HORIZONS), 1),
        "linear_trend": linear_predict,
        "gbm": gbm_predict,
        "gru": lambda X: gru_predict(gru, X),
    }
    mae = {}
    for name, fn in preds.items():
        P = fn(Xte)
        mae[name] = {f"+{h}min": float(np.abs(P[:, i] - Yte[:, i]).mean()) for i, h in enumerate(HORIZONS)}
        rising = Yte[:, -1] - Xte[:, -1, 0] > 10
        mae[name]["+30min_rising_only"] = float(np.abs(P[rising, -1] - Yte[rising, -1]).mean())
    print(json.dumps(mae, indent=1))

    print("early-warning evaluation on held-out events")
    ew = warning_eval(split["test"], {k: v for k, v in preds.items() if k != "persistence"})
    print(json.dumps(ew, indent=1))

    # Inference cost per house (single window), the number that matters in the engine.
    one = Xte[:1]
    t = time.perf_counter()
    for _ in range(200):
        gru_predict(gru, one)
    gru_py_ms = (time.perf_counter() - t) / 200 * 1000

    export_gru(gru, os.path.join(args.out, "flood_gru.json"), Xte[rng.integers(0, len(Xte), 8)])
    torch.save(gru.state_dict(), os.path.join(args.out, "flood_gru.pt"))
    with open(os.path.join(args.out, "forecast_metrics.json"), "w") as f:
        json.dump({"mae_cm": mae, "early_warning": ew, "test_windows": int(len(Xte)),
                   "train_windows": int(len(Xtr)), "pytorch_single_inference_ms": gru_py_ms,
                   "split": {k: len(v) for k, v in split.items()}}, f, indent=1)
    # Keep a few example trajectories for plots.
    ex = []
    for tr in clean["test"]:
        if tr["truth"].max() >= WARN and len(ex) < 6:
            ex.append(tr)
    np.savez_compressed(os.path.join(args.out, "examples.npz"),
                        **{f"x{i}": e["x"] for i, e in enumerate(ex)}, **{f"t{i}": e["truth"] for i, e in enumerate(ex)})
    print("saved artifacts to", args.out)


if __name__ == "__main__":
    main()
