#!/usr/bin/env python
"""Publication figures from results/processed/<family>_runs.csv (+ raw JSON for timelines). usage: make_figures.py pilot|confirm
Every figure's data is written next to it as CSV (outputs/figures/<name>.csv)."""
import json, sys
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
FIG = ROOT / "outputs" / "figures"; FIG.mkdir(parents=True, exist_ok=True)
fam = sys.argv[1]
df = pd.read_csv(ROOT / "results" / "processed" / f"{fam}_runs.csv")
df = df[df.status.isin(["ok", "ok_with_errors"])]
COL = {"bracket": "#1b6ca8", "fence": "#c4501b", "naive": "#7a7a7a", "tolerance": "#8a6bbf", "sampling": "#b8a21c", "ledger": "#3a9a5b"}
ORDER = ["naive", "ledger", "sampling", "tolerance", "fence", "bracket"]
plt.rcParams.update({"font.size": 9, "axes.spines.top": False, "axes.spines.right": False, "figure.dpi": 150,
                     "savefig.bbox": "tight", "font.family": "serif"})


def save(name, data=None):
    plt.savefig(FIG / f"{name}.pdf"); plt.savefig(FIG / f"{name}.png", dpi=200); plt.close()
    if data is not None:
        data.to_csv(FIG / f"{name}.csv", index=False)


def strip(ax, d, col, by="method", order=ORDER, log=False, jitter=0.08):
    for i, m in enumerate(order):
        v = d[d.method == m][col].dropna().values
        if len(v) == 0: continue
        x = i + np.random.RandomState(i).uniform(-jitter, jitter, len(v))
        ax.scatter(x, v, s=14, color=COL[m], alpha=.8, zorder=3)
        ax.plot([i - .28, i + .28], [np.median(v)] * 2, color=COL[m], lw=2, zorder=2)
    ax.set_xticks(range(len(order))); ax.set_xticklabels(order, rotation=30, ha="right")
    if log: ax.set_yscale("symlog", linthresh=1)

# --- Fig A: false flags and recall in the faults/healthy scenarios
fig, axs = plt.subplots(1, 3, figsize=(10, 2.8))
d = df[df.scenario == "faults_mix"]
strip(axs[0], d, "recall"); axs[0].set_title("Recall of injected defects\n(faults\\_mix)"); axs[0].set_ylim(-.05, 1.05)
strip(axs[1], d, "false_flag_keys", log=True); axs[1].set_title("Keys flagged but not defective\n(faults\\_mix, whole run)")
h = df[df.scenario == "healthy_lag"]
strip(axs[2], h, "false_flag_keys", log=True); axs[2].set_title("Keys flagged, healthy pipeline\n(healthy\\_lag; any flag is false)")
save("fig_accuracy", df[df.scenario.isin(["faults_mix", "healthy_lag"])][["scenario", "method", "seed", "recall", "false_flag_keys", "flagged_unique"]])

# --- Fig B: interruption (fence hold) and lag by scenario
fh = df[(df.method == "fence") & df.hold_median_s.notna()]
if len(fh):
    fig, axs = plt.subplots(1, 2, figsize=(7.6, 2.8))
    scs = sorted(fh.scenario.unique())
    for i, sc in enumerate(scs):
        v = fh[fh.scenario == sc]
        axs[0].scatter([i] * len(v), v.hold_max_s * 1000, color=COL["fence"], s=16, zorder=3, label="fence max hold" if i == 0 else None)
        axs[0].scatter([i] * len(v), v.hold_median_s * 1000, color=COL["fence"], s=16, marker="_", zorder=3)
    axs[0].scatter(range(len(scs)), [0] * len(scs), color=COL["bracket"], s=22, marker="D", zorder=3, label="bracket (no hold)")
    axs[0].set_xticks(range(len(scs))); axs[0].set_xticklabels(scs, rotation=30, ha="right")
    axs[0].set_ylabel("Intake held per verification (ms)"); axs[0].legend(frameon=False); axs[0].set_title("Destination interruption")
    for m in ("fence", "bracket"):
        for i, sc in enumerate(scs):
            v = df[(df.method == m) & (df.scenario == sc)].lag_p99.dropna() * 1000
            axs[1].scatter([i + (.12 if m == "bracket" else -.12)] * len(v), v, color=COL[m], s=16, zorder=3)
    axs[1].set_xticks(range(len(scs))); axs[1].set_xticklabels(scs, rotation=30, ha="right"); axs[1].set_ylabel("Pipeline lag p99 (ms)")
    axs[1].set_title("Apply lag while verifying")
    save("fig_interruption", fh[["scenario", "seed", "hold_median_s", "hold_max_s", "hold_total_s", "held_events_median"]])

# --- Fig C: bracket coverage and detection latency
b = df[df.method == "bracket"]
if len(b):
    fig, axs = plt.subplots(1, 2, figsize=(7.6, 2.8))
    scs = sorted(b.scenario.unique())
    for i, sc in enumerate(scs):
        v = b[b.scenario == sc]
        axs[0].scatter([i] * len(v), 100 * (1 - v.coverage_full_round_median), color=COL["bracket"], s=16, zorder=3)
    axs[0].set_xticks(range(len(scs))); axs[0].set_xticklabels(scs, rotation=30, ha="right"); axs[0].set_yscale("symlog", linthresh=1e-3)
    axs[0].set_ylabel("Keys unresolved per full round (%)"); axs[0].set_title("Coverage lost to concurrent writes")
    dd = df[df.det_p50.notna() & df.method.isin(["bracket", "fence", "naive", "tolerance", "ledger", "sampling"]) & (df.scenario == "faults_mix")]
    strip(axs[1], dd, "det_p50"); axs[1].set_ylabel("Median detection latency (s)"); axs[1].set_title("Detection latency (faults\\_mix)")
    save("fig_coverage_latency", b[["scenario", "seed", "coverage_full_round_median", "changed_full_round_median", "bracket_ms_median", "bracket_ms_max", "det_p50", "det_max"]])

# --- Fig D: retained history / resources
rs = df[df.slot_retained_mb_max.notna() & df.scenario.isin(["faults_mix", "lag_spikes", "hot_long", "healthy_lag"])]
if len(rs):
    fig, axs = plt.subplots(1, 2, figsize=(7.6, 2.8))
    strip(axs[0], rs, "slot_retained_mb_max"); axs[0].set_ylabel("Max retained WAL behind slot (MB)"); axs[0].set_title("Retained log")
    strip(axs[1], rs, "verify_total_s_median"); axs[1].set_ylabel("Verification round duration (s)"); axs[1].set_title("Round duration")
    save("fig_resources", rs[["scenario", "method", "seed", "slot_retained_mb_max", "tomb_rows_max", "xmin_age_max", "pg_cpu_max", "es_cpu_max", "es_mem_mb_max", "verify_total_s_median"]])

# --- Fig E: lag timeline under stalls (fence vs bracket)
for sc in ("lag_spikes",):
    fig, ax = plt.subplots(figsize=(6.4, 2.6)); any_ = False
    for m in ("fence", "bracket"):
        fs = sorted((ROOT / "results" / "raw").glob(f"{fam}_{sc}_{m}_s*.json"))
        if not fs: continue
        r = json.loads(fs[0].read_text()); tl = r["pipeline"]["lag_timeline"]
        xs = sorted(int(k) for k in tl); ax.plot(xs, [tl[str(k)][1] for k in xs], color=COL[m], label=m, lw=1.2); any_ = True
    if any_:
        ax.set_xlabel("time since workload start (s)"); ax.set_ylabel("max apply lag per second (s)"); ax.legend(frameon=False)
        ax.set_title("Apply lag during scheduled pipeline stalls"); save("fig_lag_timeline")
    else:
        plt.close()
print("figures ->", FIG)
