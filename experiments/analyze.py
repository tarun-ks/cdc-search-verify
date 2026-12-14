#!/usr/bin/env python
"""Aggregate results/raw/<family>_*.json -> results/processed/<family>_runs.csv and <family>_summary.csv.
usage: analyze.py pilot|confirm
Statistical unit = ONE RUN (a seeded workload+fault schedule). Keys within a run are correlated, so rates are computed
per run and then summarised across runs (median and min-max; with <=5 runs, ranges are reported rather than CIs)."""
import json, statistics, sys
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW, PROC = ROOT / "results" / "raw", ROOT / "results" / "processed"


def num(s):
    try:
        return float(str(s).rstrip("%"))
    except Exception:
        return None


def mem_mb(s):
    try:
        v = str(s).split("/")[0].strip()
        for u, m in (("GiB", 1024), ("MiB", 1), ("KiB", 1 / 1024)):
            if v.endswith(u):
                return float(v[:-len(u)]) * m
    except Exception:
        pass
    return None


def run_row(res):
    cfg, sc = res["config"], res.get("scoring", {})
    rounds = res.get("verifier_rounds", [])
    method = cfg["method"] + (("_" + cfg["variant"]) if cfg.get("variant") else "")
    r = {"name": res["name"], "family": cfg.get("family"), "scenario": cfg.get("scenario"), "method": method,
         "seed": cfg["seed"], "status": res["status"], "n_keys": cfg["n_keys"]}
    if res["status"] not in ("ok", "ok_with_errors"):
        r["failure"] = res.get("failure"); return r
    exp = sc.get("expected_defects", 0)
    r.update(expected_defects=exp, expected_detected=sc.get("expected_detected"),
             recall=(sc["expected_detected"] / exp if exp else None),
             final_defects=sc.get("final_defects"), unexplained_final=sc.get("unexplained_final_n"),
             flagged_unique=sc.get("flagged_unique_keys"), false_flag_keys=sc.get("false_flags_not_in_final"),
             final_detected=sc.get("final_detected"), false_flags_no_later_write=sc.get("false_flags_no_later_write"),
             false_flags_healed_by_write=sc.get("false_flags_healed_by_write"),
             det_p50=sc.get("detection_latency_p50"), det_max=sc.get("detection_latency_max"),
             rounds=len([x for x in rounds if x.get("kind") in (None, "full", "naive_live", "fence_align", "ledger_restricted") or str(x.get("kind")).startswith(("tolerance", "sample"))]))
    # per-round false flags (a monitoring method re-flags the same lag artefacts every round)
    is_br = cfg["method"].startswith("bracket")
    if not is_br:
        ff = [x.get("flagged_n", 0) for x in rounds]
        r["flagged_per_round_median"] = statistics.median(ff) if ff else None
        r["verify_total_s_median"] = statistics.median([x["total_s"] for x in rounds]) if rounds else None
    else:
        fulls = [x for x in rounds if x["kind"] == "full"]
        if fulls:
            cov = [x["verified"] / x["universe"] for x in fulls]
            r["coverage_full_round_median"] = statistics.median(cov)
            r["changed_full_round_median"] = statistics.median([x["changed"] for x in fulls])
            r["mismatch_full_round_median"] = statistics.median([x["mismatch"] for x in fulls])
            r["bracket_ms_median"] = 1000 * statistics.median([x["bracket_s"] for x in rounds])
            r["bracket_ms_max"] = 1000 * max(x["bracket_s"] for x in rounds)
            r["verify_total_s_median"] = statistics.median([x["total_s"] for x in fulls])
        pq = res.get("post_quiescence")
        if pq:
            r["post_quiescence_verdict"] = pq["verdict"]; r["post_quiescence_pending"] = pq["pending"]
            last = [x for x in pq["rounds"] if x["kind"] == "full"]
            if last:
                r["post_quiescence_coverage"] = last[-1]["verified"] / last[-1]["universe"]
        cyc = res.get("bracket_cycles", [])
        if cyc:
            r["unresolved_changed_after_rechecks_median"] = statistics.median(c["pending_changed"] for c in cyc)
            r["unresolved_changed_after_rechecks_max"] = max(c["pending_changed"] for c in cyc)
        r["unsound_verified_on_defect"] = len(sc.get("bracket_unsound_verified_on_defect", []))
        r["bracket_final_pending"] = sc.get("bracket_pending_final")
    hold = res["pipeline"].get("hold_log", [])
    if hold:
        r["hold_total_s"] = sum(h["duration_s"] for h in hold); r["hold_max_s"] = max(h["duration_s"] for h in hold)
        r["hold_median_s"] = statistics.median(h["duration_s"] for h in hold)
        r["held_events_median"] = statistics.median(h["held_events"] for h in hold)
    p = res["pipeline"]
    r.update(lag_p50=p["lag_p50"], lag_p99=p["lag_p99"], lag_max=p["lag_max"], applied_per_s=p["applied_per_s"],
             drain_s=res["drain"]["seconds"], build_s=res["build"]["seconds"] + res["build"].get("seed_s", 0))
    rs = res.get("resources", [])
    vals = lambda k: [x[k] for x in rs if x.get(k) is not None]
    if vals("slot_retained_bytes"):
        r["slot_retained_mb_max"] = max(vals("slot_retained_bytes")) / 1e6
        r["slot_unconfirmed_mb_max"] = max(vals("slot_unconfirmed_bytes")) / 1e6
    if vals("tomb_rows"): r["tomb_rows_max"] = max(vals("tomb_rows"))
    if vals("backend_xmin_age_max"): r["xmin_age_max"] = max(vals("backend_xmin_age_max"))
    for c, key in (("pg_cpu_max", "cdcproj-pg_cpu"), ("es_cpu_max", "cdcproj-es_cpu")):
        v = [num(x) for x in vals(key) if num(x) is not None]
        if v: r[c] = max(v)
    v = [mem_mb(x) for x in vals("cdcproj-es_mem") if mem_mb(x)]
    if v: r["es_mem_mb_max"] = max(v)
    v = [mem_mb(x) for x in vals("cdcproj-pg_mem") if mem_mb(x)]
    if v: r["pg_mem_mb_max"] = max(v)
    wlat = res["workload"].get("write_latency_s")
    if wlat:
        r.update(write_p50_ms=1000 * wlat["p50"], write_p99_ms=1000 * wlat["p99"], write_p999_ms=1000 * wlat["p999"],
                 write_max_ms=1000 * wlat["max"])
    r["workload_ops"] = sum(sum(c[k] for k in ("update", "flip", "delete", "reinsert", "insert", "victim")) for c in res["workload"]["counts"])
    return r


def main(fam):
    PROC.mkdir(parents=True, exist_ok=True)
    rows = []
    for f in sorted(RAW.glob(f"{fam}_*.json")):
        if f.name.startswith("_"): continue
        rows.append(run_row(json.loads(f.read_text())))
    df = pd.DataFrame(rows)
    df.to_csv(PROC / f"{fam}_runs.csv", index=False)
    ok = df[df.status.isin(["ok", "ok_with_errors"])]
    num_cols = [c for c in ok.columns if ok[c].dtype.kind in "fi" and c not in ("seed", "n_keys")]
    g = ok.groupby(["scenario", "method"])[num_cols].agg(["median", "min", "max"])
    g.to_csv(PROC / f"{fam}_summary.csv")
    print(f"{len(df)} runs ({len(df) - len(ok)} not ok)")
    cols = ["recall", "false_flag_keys", "flagged_per_round_median", "det_p50", "coverage_full_round_median",
            "hold_median_s", "hold_max_s", "lag_p99", "applied_per_s", "slot_retained_mb_max"]
    cols = [c for c in cols if c in ok.columns]
    pd.set_option("display.width", 250); pd.set_option("display.max_columns", 30)
    print(ok.groupby(["scenario", "method"])[cols].median().round(3).to_string())
    bad = df[~df.status.isin(["ok", "ok_with_errors"])]
    if len(bad): print("FAILED RUNS:\n", bad[["name", "failure"]].to_string())


if __name__ == "__main__":
    main(sys.argv[1])
