"""Summarise E13 runs against predictions J1..J9 (plan kept by the author). usage: analyze_joinlag.py pilot|main"""
import glob, json, statistics as st, sys
from collections import defaultdict
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
M = ["naive", "tol_r3", "bracket_rs", "age_item", "age_cat"]
fam = sys.argv[1]
runs = [json.load(open(p)) for p in sorted(glob.glob(str(ROOT / "results/raw" / f"joinlag_{fam}" / "*.json"))) if "_FAILED" not in p]
print(f"{len(runs)} runs; statuses", {r['status'] for r in runs})
DURING = {13, 37}
cells = defaultdict(list)
for r in runs:
    c = r["cfg"]
    cells[(c["mode"], "lanes" if c.get("lanes") else "fifo", "slow" if c["apply_rate"] else "fast")].append(r)

def cyc(r, kind):
    return [cy for cy in r["cycles"] if (cy["_at"] in DURING) == (kind == "during")]

print("\n== per cell: unconfirmed (false) flags summed over cycles, per run; runs with >=1 false flag / runs")
for key, rs in sorted(cells.items()):
    line = []
    for m in M:
        per = [sum(cy[m]["false"] for cy in r["cycles"]) for r in rs]
        withf = sum(1 for r in rs if any(cy[m]["false"] > 0 for cy in r["cycles"]))
        line.append(f"{m}:{per} ({withf}/{len(rs)})")
    print(key, " | ".join(line))

print("\n== recall over mature victims (mean over cycles that have mature victims), per run, by cycle kind")
for key, rs in sorted(cells.items()):
    if key[0] == "healthy":
        continue
    for kind in ("during", "after"):
        line = []
        for m in M:
            per = []
            for r in rs:
                v = [cy[m]["recall"] for cy in cyc(r, kind) if cy[m]["recall"] is not None]
                per.append(round(sum(v) / len(v), 2) if v else None)
            line.append(f"{m}:{per}")
        mat = [[cy["naive"]["mature"] for cy in cyc(r, kind)] for r in rs]
        print(key, kind, " | ".join(line), "mature", mat)

print("\n== J1 fan-out seconds by category size (healthy, per cell): median over events of runs")
for key, rs in sorted(cells.items()):
    if key[0] != "healthy" or key[1] != "fifo":     # lanes: helper is wrong (plan addendum A)
        continue
    bysize = defaultdict(list)
    for r in rs:
        lad = {c: n for c, n in r.get("ladder", [])}
        for f in r["fanouts"]:
            if f["seconds"] is None:
                continue
            n = f["n"]
            tag = "hub" if n > 10000 else (min(lad.values(), key=lambda x: abs(x - n)) if f.get("cat") in lad else None)
            if f.get("cat") in lad or n > 10000:
                bysize["hub" if n > 10000 else lad[f["cat"]]].append(f["seconds"])
    print(key, {k: (round(st.median(v), 2), len(v)) for k, v in sorted(bysize.items(), key=lambda kv: (kv[0] == "hub", kv[0] if kv[0] != "hub" else 0))})

print("\n== J8 oracle: final defects vs logged victims")
for r in runs:
    fe = r["final_exact"]; c = r["cfg"]
    flag = "" if fe["defective"] == r["final_defective_in_victims"] and (c["mode"] != "healthy" or fe["defective"] == 0) else "  <-- CHECK"
    print(f"{c['name']:36s} defects {fe['defective']:6d} in victims {r['final_defective_in_victims']:6d} victims {r['victims']:6d} drained {r['drained']} status {r['status']}{flag}")
print("\n== lags seen at round A (max over cycles): item canary / category canary seconds")
for r in runs:
    print(f"{r['cfg']['name']:36s}", [(cy['_at'], cy.get('_lag_item_max'), cy.get('_lag_cat_max')) for cy in r["cycles"]], "errs", r.get("canary_errors"))
