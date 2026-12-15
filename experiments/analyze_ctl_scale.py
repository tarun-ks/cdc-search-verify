#!/usr/bin/env python
"""Summarise the ctl (verifier/trigger cost at saturating load) and scale (key count) families.
usage: analyze_ctl_scale.py ctl|scale   -> results/processed/<fam>_runs.csv and a printed summary"""
import csv, glob, json, statistics as st, sys
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
fam = sys.argv[1]
rows = []
for f in sorted(glob.glob(str(ROOT / f"results/raw/{fam}_*.json"))):
    d = json.load(open(f))
    if not d.get("name", "").startswith(fam + "_"):
        continue
    c = d["config"]; r = {"name": d["name"], "status": d["status"], "seed": c["seed"], "n_keys": c["n_keys"], "method": c["method"],
                          "no_triggers": bool(c.get("no_triggers")), "duration_s": c["duration_s"]}
    if d["status"] not in ("ok", "ok_with_errors"):
        rows.append(r); continue
    cnt = d["workload"]["counts"]
    ops = sum(sum(v for k, v in x.items() if k not in ("err", "miss")) for x in cnt)
    lat = d["workload"].get("write_latency_s") or {}
    p = d["pipeline"]
    full = [x for x in d.get("verifier_rounds", []) if x.get("kind") == "full"]
    res = d.get("resources", [])
    xs = [x["backend_xmin_age_max"] for x in res if x.get("backend_xmin_age_max") is not None]
    r.update(ops_per_s=ops / c["duration_s"], write_errors=sum(x["err"] for x in cnt), lat_p50_ms=1000 * lat.get("p50", float("nan")),
             lat_p99_ms=1000 * lat.get("p99", float("nan")), applied_per_s_wl=p.get("applied_per_s_workload"),
             lag_p99_s=p.get("lag_p99"), full_rounds=len(full),
             round_total_s=st.median(x["total_s"] for x in full) if full else None,
             round_read_s=st.median(x["read_s"] for x in full) if full else None,
             bracket_s=st.median(x["bracket_s"] for x in full) if full else None,
             universe=st.median(x["universe"] for x in full) if full else None,
             verified_share=st.median(x["verified"] / x["universe"] for x in full) if full else None,
             xmin_age_median=st.median(xs) if xs else None, xmin_age_max=max(xs) if xs else None,
             build_s=d["build"]["seconds"], seed_s=d["build"].get("seed_s"),
             false_flags=d["scoring"].get("false_flags_not_in_final"), unexplained=d["scoring"].get("unexplained_final_n"))
    rows.append(r)
keys = sorted({k for r in rows for k in r})
out = ROOT / "results/processed" / f"{fam}_runs.csv"
with open(out, "w", newline="") as fh:
    w = csv.DictWriter(fh, fieldnames=keys); w.writeheader(); w.writerows(rows)
grp = "name_arm" if fam == "ctl" else "n_keys"
def arm(r):
    return r["name"].split("_s5")[0].replace(fam + "_", "") if fam in ("ctl", "bktctl") else r["n_keys"]
G = {}
for r in rows:
    if r["status"] in ("ok", "ok_with_errors"):
        G.setdefault(arm(r), []).append(r)
cols = ["ops_per_s", "lat_p50_ms", "lat_p99_ms", "applied_per_s_wl", "lag_p99_s", "round_total_s", "round_read_s", "false_flags"] if fam in ("ctl", "bktctl") else \
       ["round_total_s", "round_read_s", "bracket_s", "verified_share", "xmin_age_median", "build_s", "false_flags", "full_rounds"]
print(len(rows), "runs;", sum(r["status"] in ("ok", "ok_with_errors") for r in rows), "ok")
for a, L in G.items():
    print(a, len(L), {c: (round(st.median(x[c] for x in L if x.get(c) is not None), 4) if any(x.get(c) is not None for x in L) else None) for c in cols})
