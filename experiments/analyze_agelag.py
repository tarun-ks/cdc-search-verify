"""Age-versus-lag family: per-run table and per-cell summary. Unit = run. Usage: analyze_agelag.py [pilot]"""
import json, glob, re, sys, numpy as np, pandas as pd
fam = "agelagpilot" if len(sys.argv) > 1 and sys.argv[1] == "pilot" else "agelag"
rows = []
for f in sorted(glob.glob(f"results/raw/{fam}_*.json")):
    d = json.load(open(f)); s = d.get("scoring", {}) or {}
    m = re.match(rf"{fam}_stall(\d+)_(healthy|faults)_(.+)_s(\d+)$", d["name"])
    if not m: continue
    lat = list((s.get("detection_latency_s") or {}).values())
    exp = s.get("expected_defects") or 0
    rows.append(dict(name=d["name"], stall=int(m[1]), workload=m[2], method=m[3], seed=int(m[4]), status=d["status"],
                     defects=exp, detected=s.get("expected_detected"), recall=(s.get("expected_detected") / exp) if exp else np.nan,
                     false_flags=s.get("false_flags_not_in_final"), unexplained=s.get("unexplained_final_n"),
                     lat_med=float(np.median(lat)) if lat else np.nan, lat_max=max(lat) if lat else np.nan,
                     applied_per_s=(d.get("pipeline") or {}).get("applied_per_s", np.nan)))
df = pd.DataFrame(rows); df.to_csv(f"results/processed/{fam}_runs.csv", index=False)
ok = df[df.status.isin(["ok", "ok_with_errors"])]
print(len(df), "runs;", len(ok), "ok;", "failed:", df[~df.status.isin(['ok', 'ok_with_errors'])].name.tolist())
g = ok.groupby(["workload", "stall", "method"]).agg(n=("name", "count"), false_med=("false_flags", "median"), false_max=("false_flags", "max"),
        recall_med=("recall", "median"), recall_min=("recall", "min"), lat_med=("lat_med", "median"), unexpl=("unexplained", "max"))
pd.set_option("display.width", 220); pd.set_option("display.max_rows", 200)
print(g.round(2).to_string())
