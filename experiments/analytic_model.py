"""Analytic stall-regime model (parameters are read from the run's own cycle log; nothing is fitted to the outcome).

Model M1. A run has stalls [a, b) (pipeline applies nothing; backlog drains in < 1 s afterwards, measured). A verification cycle of a
monitoring verifier starts (first snapshot) at t_c. If a <= t_c < b, every key written in (a, t_c] is a legitimate mismatch, and it
stays a mismatch until b. The cycle reports a false flag iff the mismatch outlasts the verifier's confirmation horizon X:
    * tolerance (window w, retries r): X = total_s of the cycle (last re-read happens at the end of the cycle)
    * bracket (grace g): X = g  (DIVERGENT needs the same token mismatching in two rounds >= g apart)
    * bracket_canary: never (canary lag >= g withholds DIVERGENT)           [P3]
    * fence: never (aligned by construction)                                [P1]
  predicted_false_flag(cycle) = (b - t_c) > X.
Fence cost (P2): hold ~= (b - t_c) + h0 when a <= t_c < b, else h0, with h0 ~ the no-stall median hold (measured, S=0 cells).
Outputs a per-(S, variant) table of predicted vs observed run-level false flags (observed = flagged keys not defective in the final
state and not explained by a later write > 5) and the fence hold prediction error. No fitting, no p-values.
"""
import glob
import json
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np

RAW = Path(__file__).resolve().parents[1] / "results" / "raw"
OUT = Path(__file__).resolve().parents[1] / "results" / "processed"


def cycles(d):
    """[(t_c_unix, total_s)] one entry per verification cycle, from the run's round log."""
    rounds = d["verifier_rounds"]
    m = d["config"]["method"]
    out = []
    if m.startswith("bracket"):
        starts = [r["t_s1"] for r in rounds if r["kind"] == "full"]
        for t in starts:
            out.append((t, None))
    else:
        for r in rounds:
            out.append((r["t_start"], r.get("total_s")))
    return out


def t_wl0_of(d):
    if d.get("t_wl0"):
        return d["t_wl0"]
    c = cycles(d)
    first_sched = d["config"].get("cycle_at_s", [3.0])[0]
    return c[0][0] - first_sched if c else d["started"]


def predict_run(d):
    cfg = d["config"]
    m, mp = cfg["method"], cfg.get("method_params", {})
    stalls = cfg["pipeline"].get("stalls", [])
    t0 = t_wl0_of(d)
    cyc = cycles(d)
    pred = []
    holds = []
    for (t, tot) in cyc:
        rel = t - t0
        rem = 0.0
        for a, b in stalls:
            if a <= rel < b:
                rem = b - rel
        if m == "fence":
            pred.append(False); holds.append(rem)
        elif m == "bracket_canary":
            pred.append(False)
        elif m == "bracket":
            pred.append(rem > mp.get("grace_s", 3.0))
        elif m == "tolerance":
            pred.append(rem > (tot or (mp.get("window_s", 2) * mp.get("retries", 2))))
        else:
            pred.append(False)
    return pred, holds


def main(fam):
    rows = []
    for f in sorted(glob.glob(str(RAW / f"{fam}_*_s*.json"))):
        d = json.load(open(f))
        if d.get("status") not in ("ok", "ok_with_errors"):
            continue
        cfg = d["config"]
        sc = d["scoring"]
        pred, pholds = predict_run(d)
        flagged = sc.get("false_flags_no_later_write")
        flagged = (flagged if flagged is not None else sc.get("false_flags_not_in_final", 0))
        obs_holds = [h["duration_s"] for h in d["pipeline"].get("hold_log", []) if "kind" not in h] if cfg["method"] == "fence" else []
        rows.append(dict(scenario=cfg["scenario"], S=cfg.get("stall_s"), variant=f'{cfg["method"]}_{cfg.get("variant", "")}'.rstrip("_"),
                         seed=cfg["seed"], predicted_fail=any(pred), observed_false_keys=flagged,
                         observed_fail=flagged > 5, pred_holds=pholds, obs_holds=obs_holds))
    if not rows:
        print("no runs"); return
    OUT.mkdir(parents=True, exist_ok=True)
    agg = defaultdict(list)
    for r in rows:
        agg[(r["S"], r["scenario"].split("_")[-1], r["variant"])].append(r)
    lines = ["| S (s) | workload | verifier | runs | predicted fail | observed fail | agree | false-flag keys (median) |", "|---|---|---|---|---|---|---|---|"]
    agree = n = 0
    for k in sorted(agg, key=lambda k: (k[1], k[2], k[0] if k[0] is not None else -1)):
        rs = agg[k]
        pf = sum(r["predicted_fail"] for r in rs); of = sum(r["observed_fail"] for r in rs)
        ag = sum(r["predicted_fail"] == r["observed_fail"] for r in rs)
        agree += ag; n += len(rs)
        lines.append(f"| {k[0]} | {k[1]} | {k[2]} | {len(rs)} | {pf} | {of} | {ag}/{len(rs)} | {np.median([r['observed_false_keys'] for r in rs]):.0f} |")
    # fence hold prediction: compare per-cycle observed hold against remaining stall + h0 (h0 = S=0 median)
    h0 = np.median([h for r in rows if r["variant"] == "fence" and r["S"] == 0 for h in r["obs_holds"]] or [0.15])
    err = []
    for r in rows:
        if r["variant"] == "fence" and len(r["obs_holds"]) == len(r["pred_holds"]):
            for o, p in zip(r["obs_holds"], r["pred_holds"]):
                err.append(o - (p + h0))
    txt = "\n".join(lines) + f"\n\nrun-level agreement predicted vs observed false-flag failure: {agree}/{n}\n"
    if err:
        txt += (f"fence hold model hold ~= remaining stall + h0 (h0={h0:.2f}s): n={len(err)} cycles, "
                f"median error {np.median(err):+.2f}s, MAE {np.mean(np.abs(err)):.2f}s, max |err| {np.max(np.abs(err)):.2f}s\n")
    (OUT / f"{fam}_model_vs_observed.md").write_text(txt)
    print(txt)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "regime")
