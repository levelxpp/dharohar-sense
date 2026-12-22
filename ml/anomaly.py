"""Sensor fault detection: rules vs Isolation Forest vs a supervised classifier.

Field sensors fail in a few typical ways, which gendata injects with labels:
  stuck    the reading freezes        spike    debris reflections, sudden +60..140 cm
  drift    the mount sags slowly      dropout  no echo, reads 0 half the time

A faulty water sensor is dangerous both ways: a stuck one hides a flood, a spiking one
sends false DANGER SMS. Each 30-minute window gets features that compare the house with
itself and with its village (a real flood raises the whole village; a fault does not).

    python3 ml/anomaly.py --data ml/data/floods.csv --out ml/artifacts
"""
import argparse
import json
import os

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier, IsolationForest
from sklearn.metrics import precision_recall_fscore_support, roc_auc_score

WIN, STRIDE = 30, 10
FEATURES = ["frac_flat", "max_jump", "n_big_jumps", "frac_zero_wet", "resid_slope", "resid_std", "resid_mean"]


def windows(df):
    rows = []
    for (s, h), g in df.groupby(["scenario", "house"], sort=False):
        lv = g["level"].to_numpy(np.float32)
        vm = g["village_mean"].to_numpy(np.float32)
        fault = g["fault"].to_numpy()
        for t in range(WIN, len(lv) + 1, STRIDE):
            x, v = lv[t - WIN:t], vm[t - WIN:t]
            d = np.diff(x)
            r = x - v
            labels = [f for f in fault[t - WIN:t] if f]
            rows.append({
                "scenario": s, "house": h,
                "frac_flat": float(np.mean(d == 0)),
                "max_jump": float(np.abs(d).max()),
                "n_big_jumps": int(np.sum(np.abs(d) > 25)),
                "frac_zero_wet": float(np.mean((x == 0) & (v > 10))),
                "resid_slope": float(np.polyfit(np.arange(WIN), r, 1)[0]),
                "resid_std": float(r.std()),
                "resid_mean": float(r.mean()),
                "label": labels[-1] if labels else "",
            })
    return pd.DataFrame(rows)


def rules(F):
    """Hand-written detector an engineer would write first."""
    return ((F["frac_flat"] > 0.6) & (F["resid_std"] > 3) |      # frozen while the village moves
            (F["n_big_jumps"] >= 2) |                            # repeated physically impossible jumps
            (F["frac_zero_wet"] > 0.2) |                         # zeros while neighbours are wet
            (F["resid_slope"].abs() > 0.15) & (F["resid_mean"].abs() > 5)).astype(int).to_numpy()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="ml/data/floods.csv")
    ap.add_argument("--out", default="ml/artifacts")
    args = ap.parse_args()
    df = pd.read_csv(args.data, usecols=["scenario", "house", "minute", "level", "village_mean", "fault"],
                     dtype={"house": str, "fault": str}, keep_default_na=False, low_memory=False)
    # Keep every faulty trajectory and a sample of healthy ones (faults are rare).
    faulty = set(df.loc[df["fault"] != "", ["scenario", "house"]].itertuples(index=False, name=None))
    keys = df[["scenario", "house"]].drop_duplicates()
    rng = np.random.default_rng(1)
    healthy = [k for k in keys.itertuples(index=False, name=None) if k not in faulty]
    keep = faulty | {healthy[i] for i in rng.choice(len(healthy), size=min(len(healthy), 6 * len(faulty)), replace=False)}
    df = df[[k in keep for k in zip(df["scenario"], df["house"])]].sort_values(["scenario", "house", "minute"])
    W = windows(df)
    W["y"] = (W["label"] != "").astype(int)
    scen = W["scenario"].unique()
    rng.shuffle(scen)
    test_s = set(scen[: len(scen) // 4])
    tr, te = W[~W["scenario"].isin(test_s)], W[W["scenario"].isin(test_s)]
    print(f"windows: train {len(tr):,} test {len(te):,}  fault rate {W['y'].mean():.1%}")

    res = {}
    def score(name, pred, prob=None):
        p, r, f, _ = precision_recall_fscore_support(te["y"], pred, average="binary", zero_division=0)
        per = {lab: float(pred[(te["label"] == lab).to_numpy()].mean()) for lab in ["stuck", "spike", "drift", "dropout"]}
        res[name] = {"precision": float(p), "recall": float(r), "f1": float(f), "recall_by_fault": per}
        if prob is not None:
            res[name]["roc_auc"] = float(roc_auc_score(te["y"], prob))

    score("rules", rules(te))
    iso = IsolationForest(n_estimators=300, contamination=float(tr["y"].mean()), random_state=0).fit(tr.loc[tr["y"] == 0, FEATURES])
    s = -iso.score_samples(te[FEATURES])
    thr = np.quantile(-iso.score_samples(tr[FEATURES]), 1 - tr["y"].mean())
    score("isolation_forest", (s > thr).astype(int), s)
    clf = HistGradientBoostingClassifier(max_iter=300, learning_rate=0.08, random_state=0).fit(tr[FEATURES], tr["y"])
    prob = clf.predict_proba(te[FEATURES])[:, 1]
    score("gbm_supervised", (prob > 0.5).astype(int), prob)
    print(json.dumps(res, indent=1))
    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "anomaly_metrics.json"), "w") as f:
        json.dump({"windows_test": int(len(te)), "fault_rate": float(W["y"].mean()), "results": res}, f, indent=1)


if __name__ == "__main__":
    main()
