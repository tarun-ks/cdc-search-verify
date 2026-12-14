"""Summarise join-family runs. usage: analyze_join.py <dir-suffix>  (pilot|main)"""
import glob, json, sys
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
M = ["naive", "tol_r2", "tol_r3", "bracket_rs", "bracket_prog"]
fam = sys.argv[1]
runs = [json.load(open(p)) for p in sorted(glob.glob(str(ROOT / "results/raw" / f"join_{fam}" / "*.json"))) if "_FAILED" not in p]
print(f"{len(runs)} runs; statuses", {r['status'] for r in runs})
print(f"{'run':34s} {'final':>6s} {'inV':>5s} {'vict':>6s} {'fan_s(max)':>10s} | " + " ".join(f"{m:>22s}" for m in M))
agg = {}
for r in runs:
    c = r["cfg"]; key = (c["mode"], {0.0: "fast", 4000.0: "slow", 2800.0: "vslow"}[c["apply_rate"]])
    fe = r["final_exact"]; fans = [f["seconds"] for f in r["fanouts"] if f["seconds"] is not None and f["n"] >= 5000]
    cells = []
    for m in M:
        fl = sum(cy[m]["flagged"] for cy in r["cycles"]); fa = sum(cy[m]["false"] for cy in r["cycles"])
        rc = [cy[m]["recall"] for cy in r["cycles"] if cy[m]["recall"] is not None]
        cells.append(f"fl{fl:6d} fa{fa:6d} rc{(sum(rc)/len(rc)) if rc else float('nan'):4.2f}")
        a = agg.setdefault(key, {}).setdefault(m, [0, 0, [], 0, 0]); a[0] += fl; a[1] += fa; a[2] += rc
        a[3] += sum(1 for cy in r["cycles"] if cy[m]["false"] > 0); a[4] += len(r["cycles"])
    print(f"{c['name']:34s} {fe['defective']:6d} {r['final_defective_in_victims']:5d} {r['victims']:6d} {max(fans) if fans else float('nan'):10.1f} | " + " ".join(f"{x:>22s}" for x in cells))
    if r["workload_errors"] or r["pipeline_errors"] or r["workload"]["err"]:
        print("   ERRORS", r["workload"]["err"], r["workload_errors"][:1], r["pipeline_errors"][:1])
print("\naggregate per cell: flagged / false / mean recall / cycles-with-false-flags/cycles")
for key, d in sorted(agg.items()):
    print(key, {m: (v[0], v[1], round(sum(v[2]) / len(v[2]), 2) if v[2] else None, f"{v[3]}/{v[4]}") for m, v in d.items()})
