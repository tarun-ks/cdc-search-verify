"""Pool the race-probe seeds per target/pattern: failure rate by requested gap (Wilson 95%), per-seed window edges, closed-form comparison."""
import glob, json, math, sys
from collections import defaultdict

def wilson(k, n, z=1.96):
    if n == 0: return (0, 1)
    p = k / n; d = 1 + z*z/n
    c = (p + z*z/(2*n)) / d; h = z*math.sqrt(p*(1-p)/n + z*z/(4*n*n)) / d
    return (max(0, c-h), min(1, c+h))

targets = ["ref_unordered", "ref_healthy", "dbz_default", "dbz_ordered", "dbz_insert"]
for t in targets:
    files = sorted(glob.glob(f"results/raw/probe_{t}*_s300?.json"))
    if not files: continue
    pooled = defaultdict(lambda: defaultdict(lambda: [0, 0]))
    edges = defaultdict(list)
    for f in files:
        d = json.load(open(f))
        for pat, v in d["patterns"].items():
            for c in v["curve"]:
                pooled[pat][round(c["gap_req_s"], 4)][0] += c["fails"]; pooled[pat][round(c["gap_req_s"], 4)][1] += c["n"]
            edges[pat].append(v["edge"]["midpoint_s"] if v.get("edge") and v["edge"].get("midpoint_s") is not None else None)
    print(f"\n### {t}  ({len(files)} seeds)")
    for pat, gaps in pooled.items():
        tot_f = sum(v[0] for v in gaps.values()); tot_n = sum(v[1] for v in gaps.values())
        row = []
        for g in sorted(gaps):
            if g in (0.0, 0.01, 0.02, 0.04, 0.08, 0.16):
                k, n = gaps[g]; lo, hi = wilson(k, n)
                row.append(f"g={g*1000:.0f}ms {k}/{n} ({lo:.2f}-{hi:.2f})")
        e = [None if x is None else round(x*1000, 1) for x in edges[pat]]
        print(f"- {pat}: failures {tot_f}/{tot_n}; " + "; ".join(row) + f"; edge ms per seed {e}")
