#!/usr/bin/env python
"""Generate experiment configs deterministically.  usage: make_configs.py pilot|confirm
Pilot and confirmatory seeds are DISJOINT."""
import json, sys
from pathlib import Path

OUT = Path(__file__).resolve().parent / "configs"
PILOT_SEEDS = [101, 102, 103]
EXT_SEEDS = [3001, 3002, 3003]        # extension study (regime map, hybrid); disjoint from pilot and confirm seeds
CONFIRM_SEEDS = [2001, 2002, 2003, 2004, 2005]

FAULT_MIX = [
    {"type": "update", "fault": "loss", "count": 6}, {"type": "update", "fault": "applyfail_ack", "count": 6},
    {"type": "update", "fault": "mixed_bulk", "count": 6}, {"type": "delete", "fault": "loss", "count": 6},
    {"type": "flip_draft", "fault": "loss", "count": 6}, {"type": "flip_pub", "fault": "loss", "count": 6},
    {"type": "insert", "fault": "loss", "count": 6},
]
EXTRAS = [{"kind": "never_existed", "count": 5}, {"kind": "draft_key", "count": 5}]

METHODS = {
    "bracket": {"grace_s": 3.0},
    "fence": {},
    "naive": {},
    "tolerance": {"window_s": 2.0, "retries": 2},
    "sampling": {"n": 5000},
    "ledger": {},
    "bracket_lock": {"grace_s": 3.0, "lock_after": 1},
    "bracket_canary": {"grace_s": 3.0},
    "bracket_bucket": {"grace_s": 3.0},
    "bracket_bucket_stored": {"grace_s": 3.0},
    "bracket_bucket_sweep": {"grace_s": 3.0, "sweep_every": 4},
    "bracket_pac": {"grace_s": 3.0, "pool_n": 20000, "delta": 0.01, "dst_n": 8000, "seq_eps": [0.001, 0.01], "seq_batch": 500, "seq_max": 20000},
}

CORE_METHODS = ["bracket", "fence", "naive", "tolerance", "sampling", "ledger"]   # the frozen confirmatory method set

SCENARIOS = {
    # 1+2: healthy replication, variable lag, jittered applies, transient (retried) bulk failures, 1s refresh
    "healthy_lag": dict(pipeline={"workers": 4, "batch": 300, "delay_ms": [0, 60], "transient_fail_p": 0.02}, faults=[], extras=[]),
    # 3-5,8,9,10: event loss, failed-apply-acked, mixed bulk, delete/reinsert & predicate flips (workload), extras
    "faults_mix": dict(pipeline={"workers": 4, "batch": 300, "delay_ms": [0, 20]}, faults=FAULT_MIX, extras=EXTRAS),
    # 12 + 11: hot keys and long-running transactions
    "hot_long": dict(pipeline={"workers": 4, "batch": 300, "delay_ms": [0, 20]}, faults=[], extras=[],
                     workload={"p_hot": 0.5, "hot_n": 30, "p_long": 0.004, "long_s": 1.5}),
    # 2: delayed refresh (searchable visibility lags application)
    "slow_refresh": dict(pipeline={"workers": 4, "batch": 300}, faults=[], extras=[], refresh_interval="5s"),
    # 6/7: crash between apply and ledger (healthy idempotent replay) 
    "crash_replay": dict(pipeline={"workers": 4, "batch": 300, "crash_after_batch": 40}, faults=[], extras=[]),
    # lag regime: scheduled pipeline slowdowns (apply blocked 4 s, three times). Bracket grace is set above the stall.
    "lag_spikes": dict(pipeline={"workers": 4, "batch": 300, "stalls": [[10, 14], [28, 32], [46, 50]]}, faults=[], extras=[],
                       grace_s=8.0),
    # 7 (ablation of the pipeline, a REAL defect): no external versioning, unordered workers
    "unordered": dict(pipeline={"workers": 6, "batch": 100, "mode": "unordered", "delay_ms": [0, 40]}, faults=[], extras=[],
                      workload={"p_hot": 0.5, "hot_n": 30}),
}


def make(family, n_keys, scenarios, seeds, methods, duration, ops, body=1024, mp_override=None, variant=None):
    OUT.mkdir(parents=True, exist_ok=True)
    names = []
    for seed in seeds:
        for sc in scenarios:
            for m in methods:
                s = SCENARIOS[sc]
                wl = {"ops_per_sec": ops, **s.get("workload", {})}
                mp = dict(METHODS[m])
                if mp_override:
                    mp.update(mp_override)
                if m == "bracket" and "grace_s" in s:
                    mp["grace_s"] = s["grace_s"]
                cfg = {"name": f"{family}_{sc}_{m}_s{seed}", "family": family, "scenario": sc, "method": m,
                       "method_params": mp, "seed": seed, "n_keys": n_keys, "body_bytes": body,
                       "duration_s": duration, "verify_period_s": 8.0, "verify_start_s": 4.0,
                       "pipeline": s["pipeline"], "workload": wl, "faults": s["faults"], "extras": s["extras"],
                       "refresh_interval": s.get("refresh_interval", "1s")}
                if variant:
                    cfg["variant"] = variant
                    cfg["name"] = f"{family}_{sc}_{m}_{variant}_s{seed}"
                if body != 1024:
                    cfg["name"] = f"{family}_{sc}_{m}_b{body}_s{seed}"
                (OUT / f"{cfg['name']}.json").write_text(json.dumps(cfg, indent=1))
                names.append(cfg["name"])
    return names


def _stalls(S, seed):
    """Two stalls of length S; start phase depends on the seed only (identical for all methods = paired)."""
    ph = seed % 4
    return [[a + ph, a + ph + S] for a in (8, 26)] if S else []


def agelag_cfgs(seeds, stalls=(0, 6, 12, 20), n_keys=200_000, ops=1200, fam="agelag", methods=None):
    """Age-versus-lag verifier against fixed-setting baselines. One stall of length S at 10+phase s (phase depends on the seed
    only, so all methods are paired); verification cycles at stall-relative times. Settings are fixed across S."""
    OUT.mkdir(parents=True, exist_ok=True)
    variants = methods or [("bracket_agelag", {"grace_s": 3.0, "slack_s": 2.0}, None), ("bracket_canary", {"grace_s": 3.0}, "g3"),
                           ("fence", {}, None), ("tolerance", {"window_s": 2.0, "retries": 2}, "w2_r2"),
                           ("tolerance", {"window_s": 5.0, "retries": 3}, "w5_r3"), ("tolerance", {"window_s": 10.0, "retries": 3}, "w10_r3")]
    names = []
    for seed in seeds:
        ph = seed % 4
        for S in stalls:
            for kind in ("healthy", "faults"):
                base = SCENARIOS["healthy_lag"] if kind == "healthy" else SCENARIOS["faults_mix"]
                pipe = dict(base["pipeline"]); pipe["stalls"] = [[10 + ph, 10 + ph + S]] if S else []
                if kind == "healthy":
                    pipe.setdefault("delay_ms", [0, 60])
                sc = f"stall{S}_{kind}"
                t0 = 10 + ph
                cycles = [3.0, t0 + 0.5, t0 + S / 2.0 + 1.0, t0 + S + 4.0, t0 + S + 12.0]
                for m, mp, var in variants:
                    cfg = {"name": f"{fam}_{sc}_{m}{('_' + var) if var else ''}_s{seed}", "family": fam, "scenario": sc,
                           "method": m, "method_params": mp, "seed": seed, "n_keys": n_keys, "body_bytes": 1024,
                           "duration_s": int(t0 + S + 22), "verify_period_s": 8.0, "verify_start_s": 4.0, "pipeline": pipe,
                           "workload": {"ops_per_sec": ops}, "faults": base["faults"], "extras": base["extras"],
                           "refresh_interval": "1s", "stall_s": S, "cycle_at_s": cycles}
                    if var:
                        cfg["variant"] = var
                    (OUT / f"{cfg['name']}.json").write_text(json.dumps(cfg, indent=1))
                    names.append(cfg["name"])
    return names


def regime_cfgs(seeds, n_keys=200_000, duration=44, ops=1200, fam="regime"):
    """EXTENSION (item 2): stall length S x {healthy, faults} x verifier parameterisations. Tolerance / bracket parameters
    are held FIXED across S (not tuned to the stall), so the map shows where each fixed setting stops working."""
    OUT.mkdir(parents=True, exist_ok=True)
    variants = [("fence", {}, None), ("tolerance", {"window_s": 2.0, "retries": 2}, "w2_r2"),
                ("tolerance", {"window_s": 5.0, "retries": 3}, "w5_r3"),
                ("bracket", {"grace_s": 3.0}, "g3"), ("bracket", {"grace_s": 8.0}, "g8"),
                ("bracket_canary", {"grace_s": 3.0}, "g3")]
    names = []
    for seed in seeds:
        for S in (0, 1, 3, 6, 12):
            for kind in ("healthy", "faults"):
                base = SCENARIOS["healthy_lag"] if kind == "healthy" else SCENARIOS["faults_mix"]
                pipe = dict(base["pipeline"]); pipe["stalls"] = _stalls(S, seed)
                if kind == "healthy":
                    pipe.setdefault("delay_ms", [0, 60])
                sc = f"stall{S}_{kind}"
                for m, mp, var in variants:
                    cfg = {"name": f"{fam}_{sc}_{m}{('_' + var) if var else ''}_s{seed}", "family": fam, "scenario": sc,
                           "method": m, "method_params": mp, "seed": seed, "n_keys": n_keys, "body_bytes": 1024,
                           "duration_s": duration, "verify_period_s": 8.0, "verify_start_s": 4.0, "pipeline": pipe,
                           "workload": {"ops_per_sec": ops}, "faults": base["faults"], "extras": base["extras"],
                           "refresh_interval": "1s", "stall_s": S,
                           # stall-aligned, method-independent cycle starts (pilot finding: periodic cycles fall into stalls by luck):
                           # one baseline cycle, one just after the first stall starts (remaining ~S), one mid-way in the second (~S/2)
                           "cycle_at_s": [3.0, 8 + seed % 4 + 0.5, 26 + seed % 4 + S / 2.0]}
                    if var:
                        cfg["variant"] = var
                    (OUT / f"{cfg['name']}.json").write_text(json.dumps(cfg, indent=1))
                    names.append(cfg["name"])
    return names


HOT = {"hot_none": {"p_hot": 0.0, "hot_n": 30}, "hot_mod": {"p_hot": 0.5, "hot_n": 30},
       "hot_ext": {"p_hot": 0.8, "hot_n": 4}, "hot_ext2": {"p_hot": 0.9, "hot_n": 2},
       "hot_ext3": {"p_hot": 1.0, "hot_n": 1}}     # extreme: every background write goes to ONE key per writer


HOT_CONFIRM = ("hot_none", "hot_ext", "hot_ext3")      # extension subset (pilot showed hot_mod / hot_ext2 add nothing)


def hot_cfgs(seeds, n_keys=200_000, duration=44, ops=1200, fam="hot"):
    """EXTENSION (item 3): hot-key rate sweep; bracket vs hybrid bracket_lock vs fence. Faults present so recall is observable."""
    OUT.mkdir(parents=True, exist_ok=True)
    names = []
    base = SCENARIOS["faults_mix"]
    for seed in seeds:
        for sc, hw in HOT.items():
            if fam == "hot" and sc not in HOT_CONFIRM:
                continue
            for m in (("bracket", "bracket_lock") if fam == "hot" else ("bracket", "bracket_lock", "fence")):
                cfg = {"name": f"{fam}_{sc}_{m}_s{seed}", "family": fam, "scenario": sc, "method": m,
                       "method_params": dict(METHODS[m]), "seed": seed, "n_keys": n_keys, "body_bytes": 1024,
                       "duration_s": duration, "verify_period_s": 8.0, "verify_start_s": 4.0, "pipeline": base["pipeline"],
                       "workload": {"ops_per_sec": ops, **hw}, "faults": base["faults"], "extras": base["extras"],
                       "refresh_interval": "1s"}
                (OUT / f"{cfg['name']}.json").write_text(json.dumps(cfg, indent=1))
                names.append(cfg["name"])
    return names


def pac_cfgs(seeds, n_keys=200_000, duration=44, ops=1200, fam="pac"):
    """EXTENSION (algorithm 2): sampled PAC certificate vs the full bracket and vs an un-bracketed sample, on persistent defects of known
    count (victim keys are reserved, never rewritten) at rates 0, ~1e-3, ~1e-2, and under a 6 s stall (certificate must stay valid, loose)."""
    OUT.mkdir(parents=True, exist_ok=True)
    names = []
    types = [(f["type"], f["fault"]) for f in FAULT_MIX]
    base = SCENARIOS["healthy_lag"]
    scen = {"pac_p0": (0, None), "pac_p3": (28, None), "pac_p2": (290, None), "pac_p0_stall": (0, [[16, 22]])}
    orphans = {"pac_p3": 100, "pac_p2": 1000}        # index-only documents injected directly into the destination (never in the source)
    for seed in seeds:
        for sc, (cnt, stalls) in scen.items():
            pipe = dict(base["pipeline"])
            if stalls:
                pipe["stalls"] = stalls
            faults = [{"type": t, "fault": f, "count": cnt, "at_frac": (0.05, 0.25)} for t, f in types] if cnt else []
            cfg = {"name": f"{fam}_{sc}_bracket_pac_s{seed}", "family": fam, "scenario": sc, "method": "bracket_pac",
                   "method_params": dict(METHODS["bracket_pac"]), "seed": seed, "n_keys": n_keys, "body_bytes": 1024,
                   "duration_s": duration, "verify_period_s": 8.0, "verify_start_s": 4.0, "pipeline": pipe,
                   "workload": {"ops_per_sec": ops}, "faults": faults,
                   "extras": [{"kind": "never_existed", "count": orphans[sc]}] if sc in orphans else [], "refresh_interval": "1s",
                   "cycle_at_s": [8.0, 18.0, 33.0] if not stalls else [8.0, 17.0, 33.0]}
            (OUT / f"{cfg['name']}.json").write_text(json.dumps(cfg, indent=1))
            names.append(cfg["name"])
    return names


def bkt_cfgs(seeds, sizes=(200_000, 1_000_000), duration=40, ops=1200, fam="bkt", arms=("bracket", "bracket_bucket")):
    """EXTENSION (algorithm 3): bucketed bracket vs per-key bracket on the same workload (faults_mix: known defects), at several
    population sizes; the index carries fingerprint fields (fp) in BOTH arms so the documents are identical."""
    OUT.mkdir(parents=True, exist_ok=True)
    names = []
    base = SCENARIOS["faults_mix"]
    for seed in seeds:
        for n_keys in sizes:
            for m in arms:
                cfg = {"name": f"{fam}_n{n_keys // 1000}k_{m}_s{seed}", "family": fam, "scenario": f"n{n_keys // 1000}k", "method": m,
                       "method_params": dict(METHODS[m]), "seed": seed, "n_keys": n_keys, "body_bytes": 1024, "duration_s": duration,
                       "verify_period_s": 8.0, "verify_start_s": 4.0, "pipeline": base["pipeline"], "workload": {"ops_per_sec": ops},
                       "faults": base["faults"], "extras": base["extras"], "refresh_interval": "1s", "fp": True}
                if m in ("bracket_bucket_stored", "bracket_bucket_sweep"):
                    cfg["fp_stored"] = True
                (OUT / f"{cfg['name']}.json").write_text(json.dumps(cfg, indent=1))
                names.append(cfg["name"])
    return names


DBZ_FAULTS = [{"type": "update", "fault": "poison", "count": 6}, {"type": "flip_pub", "fault": "poison", "count": 6},
              {"type": "insert", "fault": "poison", "count": 6}]



def agelagsel_cfgs(seeds, stalls=(12, 20), n_keys=200_000, ops=1200, fam="agelagsel"):
    """Key-selective lag: only apply worker 0 stalls (about a quarter of the keys). Canaries either cover every worker
    ("cov") or avoid the stalled worker ("unc", which violates the canary assumption on purpose). Cycles also end during
    and just after the stall."""
    OUT.mkdir(parents=True, exist_ok=True)
    variants = [("bracket_agelag", {"grace_s": 3.0, "slack_s": 2.0}, "cov"),
                ("bracket_agelag", {"grace_s": 3.0, "slack_s": 2.0, "canary_workers": [1, 2, 3]}, "unc"),
                ("bracket_canary", {"grace_s": 3.0, "canary_workers": [1, 2, 3]}, "g3_unc"),
                ("bracket_canary", {"grace_s": 1.0}, "g1_cov"),
                ("tolerance", {"window_s": 2.0, "retries": 2}, "w2_r2"),
                ("tolerance", {"window_s": 5.0, "retries": 3}, "w5_r3")]
    names = []
    for seed in seeds:
        ph = seed % 4
        for S in stalls:
            for kind in ("healthy", "faults"):
                base = SCENARIOS["healthy_lag"] if kind == "healthy" else SCENARIOS["faults_mix"]
                pipe = dict(base["pipeline"]); pipe["stalls"] = [[10 + ph, 10 + ph + S]]; pipe["stall_workers"] = [0]
                if kind == "healthy":
                    pipe.setdefault("delay_ms", [0, 60])
                sc = f"sel{S}_{kind}"
                t0 = 10 + ph
                cycles = [3.0, t0 + 0.5, t0 + S / 2.0 + 1.0, t0 + S - 1.0, t0 + S + 3.0, t0 + S + 12.0]
                for m, mp, var in variants:
                    cfg = {"name": f"{fam}_{sc}_{m}_{var}_s{seed}", "family": fam, "scenario": sc, "method": m, "method_params": mp,
                           "seed": seed, "n_keys": n_keys, "body_bytes": 1024, "duration_s": int(t0 + S + 22),
                           "verify_period_s": 8.0, "verify_start_s": 4.0, "pipeline": pipe, "workload": {"ops_per_sec": ops},
                           "faults": base["faults"], "extras": base["extras"], "refresh_interval": "1s", "stall_s": S,
                           "cycle_at_s": cycles, "variant": var}
                    (OUT / f"{cfg['name']}.json").write_text(json.dumps(cfg, indent=1))
                    names.append(cfg["name"])
    return names


def agelaggap_cfgs(seeds, stalls=(6, 12), n_keys=200_000, ops=1200, fam="agelaggap"):
    """Probe-gap study. Age-lag rule with canaries on every worker; only the
    canary period changes (per-worker gap = 4 x period). One apply worker stalls."""
    OUT.mkdir(parents=True, exist_ok=True)
    names = []
    for seed in seeds:
        ph = seed % 4
        for S in stalls:
            for kind in ("healthy", "faults"):
                base = SCENARIOS["healthy_lag"] if kind == "healthy" else SCENARIOS["faults_mix"]
                pipe = dict(base["pipeline"]); pipe["stalls"] = [[10 + ph, 10 + ph + S]]; pipe["stall_workers"] = [0]
                if kind == "healthy":
                    pipe.setdefault("delay_ms", [0, 60])
                sc = f"gap{S}_{kind}"
                t0 = 10 + ph
                cycles = [3.0, t0 + 0.5, t0 + S / 2.0 + 1.0, t0 + S - 1.0, t0 + S + 3.0, t0 + S + 12.0]
                for per in (0.25, 1.0, 2.0):
                    cfg = {"name": f"{fam}_{sc}_p{per}_s{seed}", "family": fam, "scenario": sc, "method": "bracket_agelag",
                           "method_params": {"grace_s": 3.0, "slack_s": 2.0, "canary_period_s": per},
                           "seed": seed, "n_keys": n_keys, "body_bytes": 1024, "duration_s": int(t0 + S + 22),
                           "verify_period_s": 8.0, "verify_start_s": 4.0, "pipeline": pipe, "workload": {"ops_per_sec": ops},
                           "faults": base["faults"], "extras": base["extras"], "refresh_interval": "1s", "stall_s": S,
                           "cycle_at_s": cycles, "variant": f"p{per}"}
                    (OUT / f"{cfg['name']}.json").write_text(json.dumps(cfg, indent=1))
                    names.append(cfg["name"])
    return names


def dbz_cfgs(seeds, n_keys=100_000, duration=40, ops=600, fam="dbz"):
    """Third-party pipeline (Debezium + Kafka Connect ES sink)."""
    OUT.mkdir(parents=True, exist_ok=True)
    methods = [("bracket", {"grace_s": 3.0}, None), ("bracket_canary", {"grace_s": 3.0}, None), ("naive", {}, None),
               ("tolerance", {"window_s": 2.0, "retries": 2}, None), ("fence_freeze", {}, None)]
    ORD = {"max.in.flight.requests": "1"}     # ablation found at bring-up: with 5 concurrent bulk requests (the default) a delete
                                              # followed within ~50 ms by a re-insert of the same key was lost (see LOG, dev run)
    scen = {"dbz_default": dict(faults=[], extras=[], dbz_faults=[], sink_extra={}),
            "dbz_ordered": dict(faults=[], extras=[], dbz_faults=[], sink_extra=ORD),
            "dbz_faults": dict(faults=DBZ_FAULTS, extras=[{"kind": "never_existed", "count": 3}, {"kind": "draft_key", "count": 3}],
                               dbz_faults=[{"at_s": 18.0, "pause_s": 2.0}], sink_extra=ORD)}
    names = []
    for seed in seeds:
        for sc, sd in scen.items():
            for m, mp, var in methods:
                cfg = {"name": f"{fam}_{sc}_{m}_s{seed}", "family": fam, "scenario": sc, "method": m, "method_params": mp,
                       "seed": seed, "n_keys": n_keys, "body_bytes": 1024, "duration_s": duration, "verify_period_s": 8.0,
                       "verify_start_s": 4.0, "pipeline_kind": "dbz", "pipeline": {}, "workload": {"ops_per_sec": ops},
                       "faults": sd["faults"], "extras": sd["extras"], "dbz_faults": sd["dbz_faults"], "sink_extra": sd["sink_extra"],
                       "refresh_interval": "1s"}
                (OUT / f"{cfg['name']}.json").write_text(json.dumps(cfg, indent=1))
                names.append(cfg["name"])
    return names


def dbzf_cfgs(seeds, fam="dbzf", pilot=False, n_keys=100_000, duration=40, ops=600):
    """Frontier verifier on the Debezium/Kafka/Confluent-sink stack."""
    OUT.mkdir(parents=True, exist_ok=True)
    ORD = {"max.in.flight.requests": "1"}
    BR = ("bracket", {"grace_s": 3.0}); CA = ("bracket_canary", {"grace_s": 3.0}); NA = ("naive", {}); TO = ("tolerance", {"window_s": 2.0, "retries": 2})
    FR = ("bracket_frontier", {"grace_s": 3.0, "frontier_timeout": 60.0})
    stalls = [{"type": "sink_stall", "at_s": 8.0, "dur_s": 10.0}, {"type": "sink_stall", "at_s": 26.0, "dur_s": 8.0}]
    scen = {"dbz_ordered": dict(faults=[], extras=[], dbz_faults=[], sink_extra=ORD, arms=[FR], partitions=1),
            "dbz_default": dict(faults=[], extras=[], dbz_faults=[], sink_extra={}, arms=[FR], partitions=1),
            "dbz_faults": dict(faults=DBZ_FAULTS, extras=[{"kind": "never_existed", "count": 3}, {"kind": "draft_key", "count": 3}],
                               dbz_faults=[{"at_s": 18.0, "pause_s": 2.0}], sink_extra=ORD, arms=[FR], partitions=1),
            "dbz_stall": dict(faults=[], extras=[], dbz_faults=stalls, sink_extra=ORD, arms=[BR, CA, NA, TO, FR], partitions=1),
            "dbz_p3": dict(faults=DBZ_FAULTS, extras=[], dbz_faults=[], sink_extra=ORD, arms=[BR, CA, FR], partitions=3)}
    if pilot:
        scen = {k: v for k, v in scen.items() if k in ("dbz_stall", "dbz_p3")}
    names = []
    for seed in seeds:
        for sc, sd in scen.items():
            for m, mp in sd["arms"]:
                cfg = {"name": f"{fam}_{sc}_{m}_s{seed}", "family": fam, "scenario": sc, "method": m, "method_params": mp,
                       "seed": seed, "n_keys": n_keys, "body_bytes": 1024, "duration_s": duration, "verify_period_s": 8.0,
                       "verify_start_s": 4.0, "pipeline_kind": "dbz", "pipeline": {}, "workload": {"ops_per_sec": ops},
                       "faults": sd["faults"], "extras": sd["extras"], "dbz_faults": sd["dbz_faults"], "sink_extra": sd["sink_extra"],
                       "partitions": sd["partitions"], "refresh_interval": "1s"}
                (OUT / f"{cfg['name']}.json").write_text(json.dumps(cfg, indent=1))
                names.append(cfg["name"])
    return names


if __name__ == "__main__":
    fam = sys.argv[1]
    if fam == "pilot":
        names = make("pilot", 100_000, ["healthy_lag", "faults_mix", "hot_long"], PILOT_SEEDS[:1], CORE_METHODS, 40, 1200)
    elif fam == "pilot2":   # remaining failure classes, pilot seed only (disjoint from confirmatory seeds)
        names = make("pilot", 100_000, ["lag_spikes", "slow_refresh", "crash_replay", "unordered"], PILOT_SEEDS[:1],
                     ["bracket", "fence", "tolerance"], 40, 1200)
    elif fam == "confirm":
        names = make("confirm", 500_000, list(SCENARIOS), CONFIRM_SEEDS, CORE_METHODS, 60, 1200)
    elif fam == "tolsweep":   # secondary: give the delay-and-retry baseline a fair parameter sweep
        names = []
        for w in (0.5, 2.0, 5.0):
            for r in (1, 2, 3):
                names += make("tolsweep", 200_000, ["healthy_lag", "faults_mix"], CONFIRM_SEEDS[:2], ["tolerance"], 40, 1200,
                              mp_override={"window_s": w, "retries": r}, variant=f"w{w}_r{r}")
    elif fam == "lagsp3":    # lag_spikes with the common 3 s grace 
        names = []
        for m, mp in (("bracket", {"grace_s": 3.0}), ("bracket_canary", {"grace_s": 3.0}), ("bracket_agelag", {"grace_s": 3.0, "slack_s": 2.0})):
            sc = dict(SCENARIOS["lag_spikes"]); sc.pop("grace_s", None)
            for seed in CONFIRM_SEEDS:
                cfg = {"name": f"lagsp3_lag_spikes_{m}_s{seed}", "family": "lagsp3", "scenario": "lag_spikes", "method": m,
                       "method_params": mp, "seed": seed, "n_keys": 500_000, "body_bytes": 1024, "duration_s": 60,
                       "verify_period_s": 8.0, "verify_start_s": 4.0, "pipeline": sc["pipeline"],
                       "workload": {"ops_per_sec": 1200}, "faults": [], "extras": [], "refresh_interval": "1s"}
                (OUT / f"{cfg['name']}.json").write_text(json.dumps(cfg, indent=1)); names.append(cfg["name"])
    elif fam in ("ctl", "scale"):    # cost control and scaling families
        names = []
        base = SCENARIOS["healthy_lag"]
        def _cfg(name, m, mp, seed, n_keys, dur, ops, **extra):
            cfg = {"name": name, "family": fam, "scenario": "healthy_lag", "method": m, "method_params": mp, "seed": seed,
                   "n_keys": n_keys, "body_bytes": 1024, "duration_s": dur, "verify_period_s": 8.0, "verify_start_s": 4.0,
                   "pipeline": base["pipeline"], "workload": {"ops_per_sec": ops}, "faults": [], "extras": [], "refresh_interval": "1s"}
            cfg.update(extra); (OUT / f"{name}.json").write_text(json.dumps(cfg, indent=1)); names.append(name)
        if fam == "ctl":
            arms = [("none_notrig", "none", {}, {"no_triggers": True}), ("none_trig", "none", {}, {}),
                    ("bracket", "bracket", {"grace_s": 3.0}, {}), ("agelag", "bracket_agelag", {"grace_s": 3.0, "slack_s": 2.0}, {}),
                    ("fence", "fence", {}, {}), ("naive", "naive", {}, {})]
            for seed in (5001, 5002, 5003, 5004, 5005):
                for arm, m, mp, ex in arms:
                    _cfg(f"ctl_{arm}_s{seed}", m, mp, seed, 500_000, 60, 20000, **ex)
        else:
            for seed in (5011, 5012, 5013):
                for n, dur in ((500_000, 60), (2_000_000, 120), (5_000_000, 240)):
                    _cfg(f"scale_{n//1000}k_s{seed}", "bracket", {"grace_s": 3.0}, seed, n, dur, 1200)
    elif fam in ("bktctl", "bktscale", "bktcov"):    # stored-fingerprint bucket check: cost, scaling, coverage
        names = []
        def _bcfg(name, scen, m, mp, seed, n_keys, dur, ops, extras=None, faults=None, pipeline=None, **extra):
            cfg = {"name": name, "family": fam, "scenario": scen, "method": m, "method_params": mp, "seed": seed,
                   "n_keys": n_keys, "body_bytes": 1024, "duration_s": dur, "verify_period_s": 8.0, "verify_start_s": 4.0,
                   "pipeline": pipeline or SCENARIOS["healthy_lag"]["pipeline"], "workload": {"ops_per_sec": ops},
                   "faults": faults or [], "extras": extras or [], "refresh_interval": "1s", "fp": True, "fp_stored": True}
            cfg.update(extra); (OUT / f"{name}.json").write_text(json.dumps(cfg, indent=1)); names.append(name)
        if fam == "bktctl":
            for seed in (5001, 5002, 5003, 5004, 5005):
                for arm, m, mp in (("none_fp", "none", {}), ("bracket_fp", "bracket", {"grace_s": 3.0}),
                                   ("bucket", "bracket_bucket_stored", {"grace_s": 3.0})):
                    _bcfg(f"bktctl_{arm}_s{seed}", "healthy_lag", m, mp, seed, 500_000, 60, 20000)
        elif fam == "bktscale":
            for seed in (5011, 5012, 5013):
                for n, dur in ((500_000, 60), (2_000_000, 120), (5_000_000, 240)):
                    _bcfg(f"bktscale_{n//1000}k_s{seed}", "healthy_lag", "bracket_bucket_stored", {"grace_s": 3.0}, seed, n, dur, 1200)
        else:
            fm = SCENARIOS["faults_mix"]
            ex = fm["extras"] + [{"kind": "corrupt_body", "count": 20}]
            for seed in (5031, 5032, 5033):
                for arm, m in (("bracket", "bracket"), ("bucket", "bracket_bucket_stored"), ("sweep", "bracket_bucket_sweep")):
                    mp = dict(METHODS[m])
                    _bcfg(f"bktcov_{arm}_s{seed}", "faults_mix_corrupt", m, mp, seed, 200_000, 90, 1200, extras=ex, faults=fm["faults"],
                          pipeline=fm["pipeline"])
    elif fam == "agelagpilot":
        names = agelag_cfgs(PILOT_SEEDS[:1], fam="agelagpilot", methods=[("bracket_agelag", {"grace_s": 3.0, "slack_s": 2.0}, None)])
    elif fam == "agelag":
        names = agelag_cfgs([4001, 4002, 4003])
    elif fam == "agelagselpilot":
        names = agelagsel_cfgs(PILOT_SEEDS[:1], stalls=(12,), fam="agelagselpilot")
    elif fam == "agelagsel":
        names = agelagsel_cfgs([4011, 4012, 4013])
    elif fam == "agelaggap":
        names = agelaggap_cfgs([4021, 4022, 4023])
    elif fam == "agelaggappilot":
        names = agelaggap_cfgs(PILOT_SEEDS[:1], stalls=(6,), fam="agelaggappilot")
    elif fam == "regime":
        names = regime_cfgs(EXT_SEEDS)
    elif fam == "regpilot":      # development of the sweep on pilot seeds, reduced grid
        names = [n for n in regime_cfgs(PILOT_SEEDS[:1], fam="regpilot") if any(x in n for x in ("stall0_", "stall6_"))]
    elif fam == "hot":
        names = hot_cfgs(EXT_SEEDS)
    elif fam == "hotpilot":
        names = hot_cfgs(PILOT_SEEDS[:1], fam="hotpilot")
    elif fam == "bktpilot":
        names = bkt_cfgs(PILOT_SEEDS[:1], sizes=(200_000,), fam="bktpilot")
    elif fam == "bkt":
        names = bkt_cfgs(EXT_SEEDS)
    elif fam == "bktspilot":
        names = bkt_cfgs(PILOT_SEEDS[:1], sizes=(200_000,), fam="bktspilot", arms=("bracket_bucket_stored",))
    elif fam == "bkts":
        names = bkt_cfgs(EXT_SEEDS, fam="bkts", arms=("bracket_bucket_stored",))
    elif fam == "pac":
        names = pac_cfgs(EXT_SEEDS)
    elif fam == "pacpilot":
        names = pac_cfgs(PILOT_SEEDS[:1], fam="pacpilot")
    elif fam == "dbzpilot":
        names = dbz_cfgs(PILOT_SEEDS[:1], fam="dbzpilot")
    elif fam == "dbz":
        names = dbz_cfgs(EXT_SEEDS)
    elif fam == "dbzfpilot":
        names = dbzf_cfgs(PILOT_SEEDS[:1], fam="dbzfpilot", pilot=True)
    elif fam == "dbzf":
        names = dbzf_cfgs(EXT_SEEDS)
    elif fam == "size":
        names = []
        for b in (256, 1024, 4096):
            names += make("size", 200_000, ["faults_mix"], CONFIRM_SEEDS[:2], ["bracket", "fence"], 40, 1200, body=b)
    else:
        raise SystemExit("pilot|pilot2|confirm|size|tolsweep|regime|regpilot|hot|hotpilot|dbzpilot|dbz|pac|pacpilot|bkt|bktpilot|bktspilot|bkts")
    (OUT / f"_{fam}_order.json").write_text(json.dumps(names))
    print(len(names), "configs")
