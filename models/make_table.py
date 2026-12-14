"""models/out/*.txt -> results/processed/model_summary.csv (counts of schedules, not rates)."""
import re, ast, glob, collections, csv
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
agg = collections.OrderedDict()
order = ["naive", "ledger_restricted", "pause_snapshot", "bracket_snap2_early", "bracket_1_nogen",
         "bracket_norefresh", "bracket_1", "bracket_2", "fence_align"]
for proto in order:
    f = ROOT / "models" / "out" / f"{proto}.txt"
    c = collections.Counter()
    for line in open(f):
        m = re.match(r'(\S+)\s+(\S+)\s+(\S+)\s+states=\s*(\d+) term=\s*(\d+) violations=(.*)', line)
        if not m: continue
        v = ast.literal_eval(m.group(6)); c['terminals'] += int(m.group(5)); c['states'] += int(m.group(4))
        for k, n in v.items():
            if k == 'overall':
                for o, x in n.items(): c['ov_' + o] += x
            else: c[k] += n
    agg[proto] = c
rows = []
for p, c in agg.items():
    rows.append({"protocol": p, "terminal_schedules": c['terminals'], "UNSOUND_VERIFIED": c['UNSOUND_VERIFIED'],
                 "FALSE_DIVERGENT": c['FALSE_DIVERGENT'], "FALSE_CLEAN": c['FALSE_CLEAN'],
                 "SKIPPED_COUNTED_AS_CLEAN": c['SKIPPED_COUNTED_AS_CLEAN'],
                 "overall_CONSISTENT": c['ov_CONSISTENT'], "overall_DIVERGENT": c['ov_DIVERGENT'],
                 "overall_INCONCLUSIVE": c['ov_INCONCLUSIVE'] + c['ov_INCONCLUSIVE_TIMEOUT']})
out = ROOT / "results" / "processed"; out.mkdir(parents=True, exist_ok=True)
with open(out / "model_summary.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
for r in rows: print(r)
