"""Do Dharohar homes use less electricity? A matched comparison with a bootstrap CI.

Naively averaging all Dharohar homes against all conventional (CTRL) homes mixes in
village and time-of-day effects (a village that is hotter, a CTRL home that happened to
report more afternoon readings). Instead we compare within (village, hour) cells, the
only differences left being the house design, then resample houses (cluster bootstrap,
because readings from one house are not independent) to get a confidence interval.

    DHAROHAR_DB=postgres://... python3 ml/energy.py --out ml/artifacts

Note: on simulated data this recovers the effect the simulator was built with; it
validates the method. The number means something once real sensors report.
"""
import argparse
import json
import os
import subprocess
import io

import numpy as np
import pandas as pd

QUERY = """
COPY (
  SELECT r.house_id, h.village, h.design, date_trunc('hour', r.ts) AS hour,
         avg(r.power_w) AS power, avg(r.indoor_temp_c) AS indoor, avg(r.outdoor_temp_c) AS outdoor
  FROM readings r JOIN houses h ON h.id = r.house_id
  WHERE r.ts > now() - interval '7 days'
  GROUP BY 1, 2, 3, 4
) TO STDOUT WITH CSV HEADER
"""


def matched_effect(df):
    cell = df.groupby(["village", "hour", "design"])[["power", "indoor"]].mean().unstack("design").dropna()
    p_ctrl, p_dfh = cell[("power", "CTRL")], cell[("power", "DFH-1")]
    t_ctrl, t_dfh = cell[("indoor", "CTRL")], cell[("indoor", "DFH-1")]
    return {
        "power_saving_pct": float(100 * (1 - p_dfh.sum() / p_ctrl.sum())),
        "indoor_cooler_c": float((t_ctrl - t_dfh).mean()),
        "cells": int(len(cell)),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="ml/artifacts")
    ap.add_argument("--boot", type=int, default=1000)
    args = ap.parse_args()
    dsn = os.environ.get("DHAROHAR_DB", "postgres://dharohar:dharohar@127.0.0.1:5433/dharohar?sslmode=disable")
    raw = subprocess.run(["psql", dsn, "-q", "-c", QUERY], check=True, capture_output=True, text=True).stdout
    df = pd.read_csv(io.StringIO(raw))
    print(f"{len(df):,} house-hours from {df['house_id'].nunique():,} homes")

    naive = df.groupby("design")["power"].mean()
    est = matched_effect(df)
    rng = np.random.default_rng(0)
    groups = {k: g for k, g in df.groupby("house_id")}
    by_design = {d: df.loc[df["design"] == d, "house_id"].unique() for d in ("DFH-1", "CTRL")}
    boots = []
    for _ in range(args.boot):
        pick = np.concatenate([rng.choice(ids, size=len(ids), replace=True) for ids in by_design.values()])
        b = pd.concat([groups[h] for h in pick], ignore_index=True)
        boots.append(matched_effect(b)["power_saving_pct"])
    lo, hi = np.percentile(boots, [2.5, 97.5])
    res = {
        "naive_power_w": {k: float(v) for k, v in naive.items()},
        "matched": est,
        "power_saving_pct_ci95": [float(lo), float(hi)],
        "bootstrap_samples": args.boot,
        "homes": {d: int(len(v)) for d, v in by_design.items()},
    }
    print(json.dumps(res, indent=1))
    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "energy_metrics.json"), "w") as f:
        json.dump(res, f, indent=1)


if __name__ == "__main__":
    main()
