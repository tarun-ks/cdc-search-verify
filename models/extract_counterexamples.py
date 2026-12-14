"""Extract the shortest counterexample trace per violation tag and save as regression cases."""
import json, sys
sys.path.insert(0, 'models')
import cdcmodel as m

CASES = [
    # (protocol, workload, fault-config, which problem it demonstrates)
    ("ledger_restricted", "hot_key", "none",   "A/B: ack != searchable; skipped 'ahead' counted as clean"),
    ("ledger_restricted", "hot_key", "drop",   "C: event lost before ack is excluded from the check"),
    ("ledger_restricted", "hot_key", "applyfail_ack", "failed apply recorded as success"),
    ("naive",             "hot_key", "none",   "naive live compare: lag/skew reported as divergence or verified wrongly"),
    ("pause_snapshot",    "hot_key", "none",   "pausing intake without position alignment is not snapshot alignment"),
    ("bracket_1_nogen",   "del_reinsert", "none", "D/E: app-level token cannot detect delete+reinsert of identical content"),
    ("bracket_snap2_early","hot_key", "none",  "second snapshot must be taken after the PIT"),
]
out = {}
for proto, wl, fault, why in CASES:
    cfg = m.FAULT_CFGS[fault]
    r = m.explore(proto, list(m.WORKLOADS[wl]), m.INIT, cfg, fault_budget=cfg["fb"])
    for tag, c in r["cex"].items():
        if tag.startswith("D:"): continue
        out[f"{proto}|{wl}|{fault}|{tag}"] = {
            "why": why, "protocol": proto, "workload": wl, "fault": fault, "tag": c["tag"],
            "trace": [list(t) for t in c["trace"]], "verdict": {"overall": c["verdict"]["overall"], "per_key": {str(k): v for k, v in c["verdict"]["per_key"].items()}},
            "dest_visible_at_capture": c["V"], "source_projection_at_end": {str(k): v for k, v in c["src"].items()},
            "workload_def": [list(map(list, t)) for t in m.WORKLOADS[wl]],
        }
        print(f"{proto:20s} {wl:12s} {fault:14s} {tag:26s} len={len(c['trace'])}")
json.dump(out, open('models/counterexamples/counterexamples.json', 'w'), indent=1, default=str)
print("saved", len(out))
