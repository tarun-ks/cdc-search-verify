"""Analysis: python analyze_pitfalls.py [pilot|main]. Prints per scenario x sink x seed rows and a summary; writes results/processed/pitfalls_<fam>.csv"""
import csv, json, sys
from pathlib import Path
R = Path(__file__).resolve().parents[1] / "results"
fam = sys.argv[1] if len(sys.argv) > 1 else "main"
rows = []
for f in sorted((R / "raw" / f"pitfalls_{fam}").glob("*.json")):
    d = json.load(open(f))
    if d["status"] != "ok": print("NOT OK", f.name); continue
    ex, fr, br = d["exact"], d["frontier"], d["bracket"]
    st = d.get("status_end", {})
    failed = [n for n, s in st.items() if isinstance(s, dict) and any(t[0] == "FAILED" for t in s["tasks"])] if isinstance(st, dict) else []
    rows.append(dict(scenario=d["scenario"], sink=d["sink"], seed=d["seed"], drained=d["drained"], failed_tasks="+".join(failed),
                     exact=ex["defective"], missing=ex["types"].get("missing", 0), extra=ex["types"].get("extra", 0), stale=ex["types"].get("stale", 0),
                     fr_flag=fr["flagged"], fr_false=fr["false"], fr_recall=fr["recall"], fr_s=fr["seconds"], fr_ok=f'{fr.get("frontier_ok")}/{fr.get("frontier_rounds")}',
                     br_flag=br["flagged"], br_false=br["false"], br_recall=br["recall"], br_s=br["seconds"], br_false_ids=br.get("false_ids"),
                     start_retry=bool(d.get("start_retry"))))
out = R / "processed"; out.mkdir(exist_ok=True)
with open(out / f"pitfalls_{fam}.csv", "w", newline="") as fh:
    w = csv.DictWriter(fh, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
for r in rows:
    print(f'{r["scenario"]:19}{r["sink"]:8}{r["seed"]:5} drained={str(r["drained"]):5} failed={r["failed_tasks"]:9} exact={r["exact"]:5} (m{r["missing"]}/e{r["extra"]}/s{r["stale"]}) '
          f'frontier {r["fr_flag"]}/{r["fr_false"]}f ok={r["fr_ok"]} {r["fr_s"]}s | bracket {r["br_flag"]}/{r["br_false"]}f {r["br_s"]}s {r["br_false_ids"] or ""}')
print("\nTOTAL runs", len(rows), "| frontier false flags", sum(r["fr_false"] for r in rows), "| bracket false flags", sum(r["br_false"] for r in rows),
      "| runs with defects", sum(1 for r in rows if r["exact"]), "| frontier recall<1:", sum(1 for r in rows if r["exact"] and r["fr_recall"] < 1),
      "| bracket recall<1:", sum(1 for r in rows if r["exact"] and r["br_recall"] < 1))
