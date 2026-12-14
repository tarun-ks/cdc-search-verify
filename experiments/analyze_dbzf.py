"""Frontier-on-Debezium analysis: frontier verifier on Debezium/Kafka/Confluent sink. usage: analyze_dbzf.py   (reads results/raw/dbzf_*.json and the dbz_*.json arms)"""
import glob, json, statistics as st
from collections import defaultdict
from pathlib import Path

raw = Path(__file__).resolve().parents[1] / "results" / "raw"
rows = []
for fam, pat in (("dbzf", "dbzf_dbz_*_s300?.json"), ("dbz", "dbz_dbz_*_s300?.json")):
    for f in sorted(glob.glob(str(raw / pat))):
        if "oracle" in f: continue
        d = json.load(open(f)); c = d["config"]; sc = d.get("scoring", {})
        rows.append(dict(fam=fam, scen=c["scenario"], method=c["method"], seed=c["seed"], status=d["status"],
                         false=sc.get("false_flags_no_later_write"), flagged=sc.get("flagged_unique_keys"), exp=sc.get("expected_defects"),
                         det=sc.get("expected_detected"), lat=sc.get("detection_latency_p50"),
                         unsound=len(sc.get("bracket_unsound_verified_on_defect", []) or []),
                         unexpl=sc.get("unexplained_final_n"),
                         fr=d.get("frontier"), pc=d.get("partition_check"), verr=len(d.get("verify_errors", [])),
                         post=d.get("post_quiescence", {}).get("divergent")))
cells = defaultdict(list)
for r in rows:
    cells[(r["scen"], r["method"])].append(r)
print(f"{'scenario':12} {'method':17} runs ok | false_flags(no later write) per run | flagged/expected | detected | lat_p50 per run | extra")
for (sc, m), rs in sorted(cells.items()):
    fams = sorted({r['fam'] for r in rs})
    ex = ""
    if m == "bracket_frontier":
        waits = [w for r in rs if r["fr"] for w in r["fr"]["wait_s"]]
        okr = sum(r["fr"]["ok"] for r in rs if r["fr"]); nr = sum(r["fr"]["rounds"] for r in rs if r["fr"])
        pcok = all(all(x["ok"] for x in r["pc"]) for r in rs if r["pc"])
        ex = f"frontier rounds ok {okr}/{nr}, wait median {st.median(waits):.2f}s max {max(waits):.2f}s, partcheck {pcok}"
    print(f"{sc:12} {m:17} {len(rs):2d} {sum(r['status']=='ok' for r in rs):2d} | {[r['false'] for r in rs]} | {[r['flagged'] for r in rs]}/{[r['exp'] for r in rs]} | {[r['det'] for r in rs]} | {[round(r['lat'],1) if r['lat'] is not None else None for r in rs]} | unsound={[r['unsound'] for r in rs]} unexpl={[r['unexpl'] for r in rs]} post={[r['post'] for r in rs]} {ex} [{','.join(fams)}]")
