"""Probe-gap study (family agelaggap). Unit = run. Writes results/processed/agelaggap_runs.csv and prints per-cell summary.
Usage: analyze_gap.py [agelaggap|agelaggappilot]"""
import json, glob, re, sys, numpy as np, pandas as pd
fam = sys.argv[1] if len(sys.argv) > 1 else "agelaggap"
pat = re.compile(rf"{fam}_gap(\d+)_(healthy|faults)_p([\d.]+)_s(\d+)$")
rows = []
for f in sorted(glob.glob(f"results/raw/{fam}_*.json")):
    d = json.load(open(f)); s = d.get("scoring", {}) or {}
    m = pat.match(d["name"])
    if not m: continue
    exp = s.get("expected_defects") or 0
    cv = (d.get("canary") or {})
    rows.append(dict(name=d["name"], stall=int(m[1]), workload=m[2], period=float(m[3]), gap_s=4 * float(m[3]), seed=int(m[4]),
                     status=d["status"], defects=exp, detected=s.get("expected_detected"),
                     recall=(s.get("expected_detected") / exp) if exp else np.nan,
                     unconfirmed=s.get("false_flags_not_in_final"), no_later_write=s.get("false_flags_no_later_write"),
                     healed=s.get("false_flags_healed_by_write"), unexplained=s.get("unexplained_final_n"),
                     lag_max=cv.get("lag_max"), verdict=(d.get("post_quiescence") or {}).get("verdict")))
df = pd.DataFrame(rows); df.to_csv(f"results/processed/{fam}_runs.csv", index=False)
ok = df[df.status.isin(["ok", "ok_with_errors"])]
print(len(df), "runs;", len(ok), "ok;", "failed:", df[~df.status.isin(['ok', 'ok_with_errors'])].name.tolist())
pd.set_option("display.width", 220)
g = ok.groupby(["gap_s", "stall", "workload"]).agg(n=("name", "count"), unconf_med=("unconfirmed", "median"), unconf_max=("unconfirmed", "max"),
        runs_with_flags=("unconfirmed", lambda x: int((x > 0).sum())), recall_min=("recall", "min"), lag_max_med=("lag_max", "median"))
print(g.round(2).to_string())
print(ok.groupby("gap_s").agg(runs=("name", "count"), runs_with_flags=("unconfirmed", lambda x: int((x > 0).sum())), median=("unconfirmed", "median"), maximum=("unconfirmed", "max")).to_string())
print("faults recall min per gap:", ok[ok.workload == "faults"].groupby("gap_s").recall.min().to_dict())
