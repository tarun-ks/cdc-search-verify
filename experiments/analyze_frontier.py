"""Frontier analysis. usage: analyze_frontier.py frontier_pilot|frontier|stall  (reads results/raw/drain_<name>)"""
import glob, json, statistics as st, sys
from collections import defaultdict
from pathlib import Path

fam = sys.argv[1]
root = Path(__file__).resolve().parents[1] / "results" / "raw"
files = sorted(glob.glob(str(root / f"drain_{fam}" / "*.json")))
M = ["tol_r6", "rs_r6", "drain", "frontier"]
cells = defaultdict(list)
for f in files:
    d = json.load(open(f)); cfg = d["cfg"]; name = cfg["name"]
    stall = set(cfg.get("stall_at", []))
    for k, c in enumerate(d.get("cycles", [])):
        stalled = bool(stall) and (c["_at"] + 6 in stall or any(abs(c["_at"] + 6 - s) < 1 for s in stall))
        key = (name.rsplit("_s", 1)[0].replace("_s101", ""), "STALL" if stalled else "")
        cells[key].append((name, c))
    fo = max([x["seconds"] for x in d.get("fanouts", [])] or [0])
    print(f"{name:32} {d['status']:4} fanout_max={fo:5.1f}s final_def={d['final_exact']['defective']} in_victims={d['final_defective_in_victims']} errs={len(d.get('pipeline_errors',[]))}")
print()
for key, lst in sorted(cells.items()):
    cyc = [c for _, c in lst]
    print(f"== {key[0]} {key[1]}  runs={len({n for n,_ in lst})} cycles={len(cyc)}")
    for m in M:
        fl = sum(c[m]["false"] for c in cyc); bad = sum(1 for c in cyc if c[m]["false"] > 0)
        rc = [c[m]["recall"] for c in cyc if c[m]["recall"] is not None]
        vs = defaultdict(int)
        for c in cyc:
            vs[c[m].get("verdict", "?")] += 1
        extra = ""
        if m == "frontier":
            lat = [c[m]["latency_s"] for c in cyc if c[m]["latency_s"] is not None]
            extra = f" latency median={st.median(lat):.1f}s max={max(lat):.1f}s" if lat else " latency n/a"
        print(f"   {m:9} false={fl:6d} ({bad}/{len(cyc)} cycles) recall={(sum(rc)/len(rc)) if rc else float('nan'):.2f} (n={len(rc)}) verdicts={dict(vs)}{extra}")
