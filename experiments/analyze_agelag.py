"""Stall-study families: per-run table and per-cell summary. Unit = run.
Usage: analyze_agelag.py [agelag|agelagpilot|agelagsel|agelagselpilot]
Detection latency is measured from the COMMIT time of the defect (victim commit time or extra injection time), the same
origin for every method. (The harness's own detection_latency_s starts at the logged fault time, which for a held intake is
the release time; it is not comparable across methods.)"""
import json, glob, re, sys, numpy as np, pandas as pd
fam = sys.argv[1] if len(sys.argv) > 1 else "agelag"
pat = re.compile(rf"{fam}_(?:stall|sel)(\d+)_(healthy|faults)_(.+)_s(\d+)$")
rows = []
for f in sorted(glob.glob(f"results/raw/{fam}_*.json")):
    d = json.load(open(f)); s = d.get("scoring", {}) or {}
    m = pat.match(d["name"])
    if not m: continue
    onset = {}
    for r in (d.get("pipeline") or {}).get("fault_log", []): onset.setdefault(r["id"], r["t"])
    commit = {v["id"]: d["t_wl0"] + v["at_s"] for v in d.get("victims", [])}
    for e in d.get("extras", []):
        if "injected_unix" in e: onset[e["id"]] = e["injected_unix"]; commit[e["id"]] = e["injected_unix"]
    lat = [onset[int(k)] + v - commit[int(k)] for k, v in (s.get("detection_latency_s") or {}).items() if int(k) in onset and int(k) in commit]
    exp = s.get("expected_defects") or 0
    cyc = [x.get("divergent") for x in d.get("bracket_cycles", [])]
    rows.append(dict(name=d["name"], stall=int(m[1]), workload=m[2], method=m[3], seed=int(m[4]), status=d["status"],
                     defects=exp, detected=s.get("expected_detected"), recall=(s.get("expected_detected") / exp) if exp else np.nan,
                     false_flags=s.get("false_flags_not_in_final"), unexplained=s.get("unexplained_final_n"),
                     lat_med=float(np.median(lat)) if lat else np.nan, lat_p90=float(np.percentile(lat, 90)) if lat else np.nan,
                     cycles_divergent=str(cyc), applied_events=(d.get("pipeline") or {}).get("stats", {}).get("applied_events", np.nan)))
df = pd.DataFrame(rows); df.to_csv(f"results/processed/{fam}_runs.csv", index=False)
ok = df[df.status.isin(["ok", "ok_with_errors"])]
print(len(df), "runs;", len(ok), "ok;", "failed:", df[~df.status.isin(['ok', 'ok_with_errors'])].name.tolist())
g = ok.groupby(["workload", "stall", "method"]).agg(n=("name", "count"), false_med=("false_flags", "median"), false_max=("false_flags", "max"),
        recall_med=("recall", "median"), recall_min=("recall", "min"), lat_med=("lat_med", "median"), unexpl=("unexplained", "max"))
pd.set_option("display.width", 220); pd.set_option("display.max_rows", 300)
print(g.round(2).to_string())
