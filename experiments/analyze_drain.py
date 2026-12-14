"""Analysis. usage: analyze_drain.py pilot|main"""
import glob, json, sys
from collections import defaultdict
from pathlib import Path

fam = sys.argv[1]
files = sorted(glob.glob(str(Path(__file__).resolve().parents[1] / "results" / "raw" / f"drain_{fam}" / "*.json")))
M = ["naive", "tol_r3", "tol_r6", "rs_r6", "bracket_prog", "drain"]
cells = defaultdict(list)
print(f"{'run':34} status  fanout_max  " + " ".join(f"{m[:9]:>10}" for m in M) + "   drain verdicts / curve per cycle")
for f in files:
    d = json.load(open(f))
    cfg = d["cfg"]; name = cfg["name"]
    fo = max([x["seconds"] for x in d.get("fanouts", [])] or [0])
    cyc = d.get("cycles", [])
    tot = {m: sum(c[m]["false"] for c in cyc) for m in M} if cyc else {}
    verd = "".join(c["drain"]["verdict"][0] for c in cyc)
    print(f"{name:34} {d['status']:6} {fo:8.1f}  " + " ".join(f"{tot.get(m,0):10d}" for m in M) + f"   {verd}  " +
          " | ".join(",".join(str(x) for x in c["_curve"]["n"]) for c in cyc))
    cells[(cfg["mode"], name.split("_")[-2])].append(d)
print("\nCELL SUMMARY (false flags summed over cycles; cycles with any false flag; recall = mean over cycles with mature victims; INCONC share)")
for (mode, speed), ds in sorted(cells.items()):
    cyc = [c for d in ds for c in d.get("cycles", [])]
    if not cyc:
        continue
    row = []
    for m in M:
        fl = sum(c[m]["false"] for c in cyc); bad = sum(1 for c in cyc if c[m]["false"] > 0)
        rc = [c[m]["recall"] for c in cyc if c[m]["recall"] is not None]
        row.append(f"{m}: false={fl} ({bad}/{len(cyc)} cyc) recall={(sum(rc)/len(rc)) if rc else float('nan'):.2f} (n={len(rc)})")
    inc = sum(1 for c in cyc if c["drain"]["verdict"] == "INCONCLUSIVE")
    ver = sum(1 for c in cyc if c["drain"]["verdict"] == "VERIFIED")
    mat = [c for c in cyc if c["drain"]["mature"] > 0]
    masked = sum(1 for c in mat if c["drain"]["verdict"] == "INCONCLUSIVE")
    print(f"{mode:11} {speed:6} runs={len(ds)} cycles={len(cyc)} drain: V={ver} I={inc} D={len(cyc)-inc-ver}; masked(defect present & INCONCLUSIVE)={masked}/{len(mat)}")
    for r in row:
        print("    ", r)
