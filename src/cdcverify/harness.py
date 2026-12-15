"""Experiment harness: one run = one (config, method, seed). Raw output goes to results/raw/<name>.json.

Ground truth in a run:
  * designated victim writes + explicit fault injection  -> exact set of permanently defective keys and onsets
  * direct destination writes by the harness            -> extra documents (not produced by any source write)
  * final quiescent exact comparison                    -> the actual final defect set (cross-checks the above)
The verifier under test never sees the fault log, victim list, ledger (except the ledger baseline) or oracle log.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import platform
import random
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path

from . import common as C
from . import verifiers as V
from .pipeline import Pipeline
from .workload import Workload

RAW = C.ROOT / "results" / "raw"


BRACKETS = ("bracket", "bracket_lock", "bracket_canary", "bracket_pac", "bracket_bucket", "bracket_bucket_stored", "bracket_bucket_sweep", "bracket_frontier", "bracket_agelag")


def pct(a, q):
    if not len(a):
        return None
    s = sorted(a)
    return s[min(len(s) - 1, int(q * len(s)))]


class Sampler(threading.Thread):
    """Resource sampling: PG slot-retained WAL, tombstones, ES/PG container CPU+memory."""

    def __init__(self, period=2.0, slot=None):
        super().__init__(daemon=True)
        self.slot = slot or C.SLOT
        self.period, self.stop_ev, self.rows = period, threading.Event(), []
        self.conn = C.pg()

    def run(self):
        while not self.stop_ev.is_set():
            t = time.time()
            row = {"t": t}
            try:
                r = self.conn.execute(
                    "SELECT (pg_current_wal_lsn() - restart_lsn)::bigint, (pg_current_wal_lsn() - confirmed_flush_lsn)::bigint "
                    "FROM pg_replication_slots WHERE slot_name=%s", (self.slot,)).fetchone()
                row["slot_retained_bytes"], row["slot_unconfirmed_bytes"] = (r if r else (None, None))
                row["tomb_rows"] = self.conn.execute("SELECT count(*) FROM tomb").fetchone()[0]
                row["backend_xmin_age_max"] = self.conn.execute(
                    "SELECT max(age(backend_xmin)) FROM pg_stat_activity WHERE backend_xmin IS NOT NULL").fetchone()[0]
            except Exception as e:
                row["err"] = str(e)
            try:
                out = subprocess.run(["docker", "stats", "--no-stream", "--format",
                                      "{{.Name}} {{.CPUPerc}} {{.MemUsage}}"], capture_output=True, text=True, timeout=8).stdout
                for line in out.splitlines():
                    p = line.split()
                    if len(p) >= 3 and p[0].startswith("cdcproj"):
                        row[p[0] + "_cpu"] = p[1]; row[p[0] + "_mem"] = p[2]
            except Exception:
                pass
            self.rows.append(row)
            self.stop_ev.wait(self.period)

    def stop(self):
        self.stop_ev.set(); self.join(timeout=15)


def choose_victims(cfg, conn, rng):
    """Return (victim write specs, victim fault map for the pipeline, extra injection specs)."""
    n = cfg["n_keys"]
    pub = [r[0] for r in conn.execute("SELECT id FROM docs WHERE status='PUBLISHED' ORDER BY id").fetchall()]
    dra = [r[0] for r in conn.execute("SELECT id FROM docs WHERE status='DRAFT' ORDER BY id").fetchall()]
    rng.shuffle(pub); rng.shuffle(dra)
    victims, fmap, used = [], {}, set()
    new_id = 5_000_000
    dur = cfg["duration_s"]
    for spec in cfg.get("faults", []):
        typ, fault, count = spec["type"], spec["fault"], spec["count"]
        lo, hi = spec.get("at_frac", (0.15, 0.6))
        for _ in range(count):
            if typ in ("update", "delete", "flip_draft"):
                kid = pub.pop()
            elif typ == "flip_pub":
                kid = dra.pop()
            elif typ == "insert":
                kid = new_id; new_id += 1
            else:
                raise ValueError(typ)
            at = rng.uniform(lo, hi) * dur
            victims.append({"id": kid, "type": typ, "fault": fault, "at_s": at})
            ver = 1_000_000 + kid % 1000
            if typ == "delete":
                fmap[(kid, "delete", None)] = fault
            else:
                fmap[(kid, "upsert", ver)] = fault
    extras = []
    for spec in cfg.get("extras", []):
        for _ in range(spec["count"]):
            if spec["kind"] == "never_existed":
                kid = 9_000_000 + len(extras)
            elif spec["kind"] == "draft_key":
                kid = dra.pop()
            elif spec["kind"] == "corrupt_body":     # a published key whose index copy is altered at the destination, fingerprint fields untouched
                kid = pub.pop()
            else:
                raise ValueError(spec)
            extras.append({"id": kid, "kind": spec["kind"], "at_s": rng.uniform(0.15, 0.6) * dur})
    return victims, fmap, extras


def expected_effect(v):
    return {"update": "stale", "delete": "extra", "flip_draft": "extra", "flip_pub": "missing",
            "insert": "missing"}[v["type"]]


def run_one(cfg: dict, out_name: str | None = None) -> dict:
    name = out_name or cfg["name"]
    res = {"name": name, "config": cfg, "status": "running", "started": time.time(),
           "host": {"platform": platform.platform(), "python": sys.version.split()[0]}}
    sampler = pipe = wl = None
    try:
        client = C.es()
        conn = C.pg()
        rng = random.Random(cfg["seed"])
        # ---- build
        dbz_mode = cfg.get("pipeline_kind") == "dbz"
        t0 = time.time()
        if dbz_mode:
            from . import dbz as D
            pipe = D.DbzPipeline(cfg.get("sink_extra"), partitions=cfg.get("partitions", 1))
            pipe.reset()
        C.apply_schema(conn)
        if cfg.get("no_triggers"):     # control run: no identity-token trigger and no tombstone trigger (no verifier can run)
            conn.execute("DROP TRIGGER docs_gen_t ON docs; DROP TRIGGER docs_tomb_t ON docs")
        if cfg.get("fp_stored"):
            C.apply_fp_schema(conn)
        C.seed_pg(conn, cfg["n_keys"], cfg["body_bytes"], seed=cfg["seed"])
        if dbz_mode:
            D.DbzPipeline.prepare_source(conn, cfg.get("partitions", 1))
            D.DbzPipeline.dbz_index(client, cfg.get("shards", C.SHARDS), cfg.get("refresh_interval", "1s"))
        else:
            C.recreate_index(client, C.INDEX, cfg.get("shards", C.SHARDS), 0, cfg.get("refresh_interval", "1s"), fp=cfg.get("fp", False))
        res["build"] = C.bulk_load(client, C.pg(False), ext_version=0 if dbz_mode else 1, fp=cfg.get("fp", False))
        res["build"]["seed_s"] = round(time.time() - t0, 2)
        victims, fmap, extras = choose_victims(cfg, conn, rng)
        res["victims"] = victims; res["extras"] = extras
        # ---- start system under test
        pc = cfg.get("pipeline", {})
        if dbz_mode:
            pipe.start()
            res["dbz_status_start"] = pipe.status()
            if cfg.get("method") == "bracket_frontier":
                res["partition_check"] = pipe.validate_partitions()
        else:
            pipe = Pipeline(workers=pc.get("workers", 4), batch=pc.get("batch", 500), mode=pc.get("mode", "keyed_versioned"),
                            delay_ms=tuple(pc.get("delay_ms", (0, 0))), victims=fmap,
                            transient_fail_p=pc.get("transient_fail_p", 0.0), crash_after_batch=pc.get("crash_after_batch"),
                            seed=cfg["seed"], fp=cfg.get("fp", False))
            pipe.start()
        sampler = Sampler(slot="dbz_slot" if dbz_mode else None); sampler.start()
        wc = cfg.get("workload", {})
        wl = Workload(cfg["n_keys"], cfg["body_bytes"], workers=wc.get("workers", 8), ops_per_sec=wc.get("ops_per_sec", 800),
                      duration_s=cfg["duration_s"], seed=cfg["seed"], mix=wc.get("mix"), hot_n=wc.get("hot_n", 50),
                      p_hot=wc.get("p_hot", 0.0), p_long=wc.get("p_long", 0.0), long_s=wc.get("long_s", 2.0),
                      p_multi=wc.get("p_multi", 0.1), victims=victims,
                      start_delay_s=1.0)
        # reserve extras' keys too so the workload never touches them
        wl.reserved |= {e["id"] for e in extras}
        wl.start()
        t_wl0 = wl.t_start
        pipe.stalls = [(t_wl0 + a, t_wl0 + b) for a, b in pc.get("stalls", [])]
        pipe.stall_workers = pc.get("stall_workers")
        # ---- verification loop
        method = cfg["method"]; mp = cfg.get("method_params", {})
        rounds, flagged_log = [], []        # flagged_log: (t, key, kind)
        canary = None
        if method in ("bracket_canary", "bracket_agelag"):
            canary = V.Canary(client, period_s=mp.get("canary_period_s", 0.25), restrict_workers=mp.get("canary_workers"), nworkers=pc.get("workers", 4))
            res["canary_seeded"] = canary.seed()
            canary.start()
        if method == "bracket_frontier":
            session = V.FrontierSession(client, pipe, timeout=mp.get("frontier_timeout", 60.0), grace_s=mp.get("grace_s", 3.0))
        elif method == "bracket_agelag":
            session = V.AgeLagSession(client, canary, grace_s=mp.get("grace_s", 3.0), slack_s=mp.get("slack_s", 2.0))
        else:
            session = (V.BracketSession(client, grace_s=mp.get("grace_s", 3.0), lock_after=mp.get("lock_after"), canary=canary)
                       if method in BRACKETS else None)
        injected = set()
        if dbz_mode:        # sink stalls fire from their own timer threads at fixed offsets (independent of the verify loop)
            import threading as _th
            def _timer(f):
                while time.time() < t_wl0 + f["at_s"]:
                    time.sleep(0.02)
                res.setdefault("dbz_fault_events", []).append({"t": time.time(), "type": "sink_stall", "dur_s": f["dur_s"], "planned_at_s": f["at_s"]})
                pipe.stall_sink(f["dur_s"])
            for f in cfg.get("dbz_faults", []):
                if f.get("type") == "sink_stall":
                    f["done"] = True
                    _th.Thread(target=_timer, args=(f,), daemon=True).start()
        t_end_verify = lambda: wl.finished()
        next_v = time.time() + cfg.get("verify_start_s", 3.0) + 1.0
        period = cfg.get("verify_period_s", 5.0)
        # optional deterministic schedule (seconds after workload start), identical for every method of a scenario: the first
        # len(sched) cycles start at these times (or immediately after the previous cycle if it overran), then the normal period.
        sched = list(cfg.get("cycle_at_s", []))
        if sched:
            next_v = t_wl0 + sched.pop(0)
        verify_errors = []
        while True:
            now = time.time()
            for e in extras:                                   # direct destination writes
                if e["id"] not in injected and now - t_wl0 >= e["at_s"]:
                    if e["kind"] == "corrupt_body":
                        client.update(index=C.INDEX, id=e["id"], refresh=False, doc={"body": "corrupted-at-destination"})
                        e["injected_unix"] = time.time(); injected.add(e["id"]); continue
                    _doc = {"id": e["id"], "title": "injected", "body": "injected-directly-at-destination",
                            "status": "PUBLISHED", "version": 1}
                    if cfg.get("fp"):
                        _doc.update(C.fp_fields(e["id"], "injected", "injected-directly-at-destination", "PUBLISHED", 1))
                    client.index(index=C.INDEX, id=e["id"], refresh=False, document=_doc)
                    e["injected_unix"] = time.time(); injected.add(e["id"])
            if dbz_mode:
                for f in cfg.get("dbz_faults", []):
                    if not f.get("done") and now - t_wl0 >= f["at_s"]:
                        f["done"] = True
                        if f.get("type") == "sink_stall":
                            import threading as _th
                            _th.Thread(target=pipe.stall_sink, args=(f["dur_s"],), daemon=True).start()
                            res.setdefault("dbz_fault_events", []).append({"t": time.time(), "type": "sink_stall", "dur_s": f["dur_s"]})
                        else:
                            res.setdefault("dbz_fault_events", []).append(pipe.inject_topic_loss(f.get("pause_s", 2.0)))
            if wl.finished() and len(injected) == len(extras):
                break
            if now >= next_v:
                try:
                    _verify_cycle(client, pipe, method, mp, session, rounds, flagged_log, cfg, ctx={"wl": wl})
                except Exception as ex:
                    verify_errors.append(f"{type(ex).__name__}: {ex}\n{traceback.format_exc()[-600:]}")
                next_v = (t_wl0 + sched.pop(0)) if sched else time.time() + period
            time.sleep(0.05)
        wl.join(60)
        applied_wl_end, t_wl_end = pipe.stats["applied_events"], time.time()      # for a rate that excludes the verification tail
        if dbz_mode:
            pipe.fault_log = [{"id": v["id"], "t": v["committed_unix"]} for v in wl.victim_log if v.get("fault") == "poison"]
        if canary is not None:
            canary.stop(); canary.join(5)
            lg = [l for _, l in canary.log]
            res["canary"] = {"samples": len(lg), "lag_p50": pct(sorted(lg), .5) if lg else None, "lag_p99": pct(sorted(lg), .99) if lg else None,
                             "lag_max": max(lg) if lg else None, "errors": canary.errors[:5],
                             "timeline": [[round(t - t_wl0, 2), round(l, 3)] for t, l in canary.log[::4]]}
        res["t_wl0"] = t_wl0
        res["workload"] = {"counts": [dict(c) for c in wl.counts], "errors": wl.errors,
                           "victim_log": wl.victim_log}
        lat = sorted(x[1] for w in wl.txn_lat for x in w)
        if lat:
            res["workload"]["write_latency_s"] = {"n": len(lat), "p50": pct(lat, .5), "p95": pct(lat, .95), "p99": pct(lat, .99),
                                                  "p999": pct(lat, .999), "max": lat[-1]}
            slow = sorted((x for w in wl.txn_lat for x in w), key=lambda x: -x[1])[:200]
            res["workload"]["slowest_txns"] = [[round(a, 4), round(b, 4), c] for a, b, c in slow]
        # ---- quiesce: marker + drain, then final-state ground truth
        t_q0 = time.time()
        nonce = "end-" + str(time.time())
        c2 = C.pg(); c2.execute("SELECT pg_logical_emit_message(true,'verify',%s)", (nonce,)); c2.close()
        pipe.wait_marker(nonce, 120)
        drained = pipe.drain(300)
        res["drain"] = {"seconds": round(time.time() - t_q0, 2), "drained": drained}
        if canary is not None:
            canary.quiesced = bool(drained)
        final = V.quiescent_exact(client)
        if cfg.get("fp_stored"):        # P33: stored fingerprints must equal a recomputation from the row fields
            _dc, _tc = C.pg().execute(C.FP_CHECK_SQL).fetchone()
            res["fp_consistency"] = {"docs_mismatching": int(_dc), "tomb_mismatching": int(_tc)}
        res["final_exact"] = {"flagged": len(final["flagged"]), "detail_counts": _count(final["detail"].values()),
                              "total_s": final["total_s"], "checked": final["checked"]}
        final_defects = final["detail"]
        # post-quiescence verification sweep with the method under test (coverage should reach 100%)
        post = []
        if method in BRACKETS:
            for _ in range(2):
                post.append(session.run_full().summary()); time.sleep(mp.get("grace_s", 3.0) + 0.2)
            post.extend(r.summary() for r in session.run_rechecks(max_rounds=3, pause_s=0.3))
            res["post_quiescence"] = {"rounds": post, "verdict": session.verdict(), "divergent": len(session.divergent),
                                      "pending": len(session.pending())}
        # ---- scoring
        if session is not None:
            res["bracket_cycles"] = session.cycle_log
            if hasattr(session, "frontier_log"):
                fl = [x for x in session.frontier_log if x]
                res["frontier"] = {"rounds": len(fl), "ok": sum(1 for x in fl if x["ok"]),
                                   "wait_s": [round(x["wait_s"], 2) for x in fl]}
        res["scoring"] = _score(cfg, victims, extras, final_defects, flagged_log, rounds, session, pipe)
        # refinement of "false flag" for pipelines whose defects can heal (a later write to the key repairs it): a flagged key that
        # is healthy at the end is split into (a) a write to the key committed after the flag => possibly a true transient defect
        # that healed, (b) NO later write => the pipeline caught up on its own => a lag artefact (an unambiguous false flag).
        ff = res["scoring"].pop("_first_flag")
        last_write = {}
        for w in wl.oracle:
            for rec in w:
                if rec[1] > last_write.get(rec[2], 0): last_write[rec[2]] = rec[1]
        nf = [k for k in ff if k not in final_defects]
        res["scoring"]["false_flags_no_later_write"] = sum(1 for k in nf if last_write.get(k, 0) <= ff[k])
        res["scoring"]["false_flags_healed_by_write"] = len(nf) - res["scoring"]["false_flags_no_later_write"]
        res["verifier_rounds"] = rounds
        res["verify_errors"] = verify_errors
        res["pipeline"] = {"stats": pipe.stats, "errors": pipe.errors, "hold_log": pipe.hold_log,
                           "fault_log_count": len(pipe.fault_log), "fault_log": pipe.fault_log[:2000],
                           "lag_p50": pct(pipe.lag_s, .5), "lag_p95": pct(pipe.lag_s, .95), "lag_p99": pct(pipe.lag_s, .99),
                           "lag_max": max(pipe.lag_s) if len(pipe.lag_s) else None,
                           "applied_per_s": pipe.stats["applied_events"] / max(1e-9, (time.time() - t_wl0)),
                           "applied_per_s_workload": applied_wl_end / max(1e-9, (t_wl_end - t_wl0))}
        # lag timeline (1s buckets) for plots
        buckets = {}
        for t, l in zip(pipe.lag_t, pipe.lag_s):
            buckets.setdefault(int(t - t_wl0), []).append(l)
        res["pipeline"]["lag_timeline"] = {str(k): [round(sum(v) / len(v), 4), round(max(v), 4)] for k, v in sorted(buckets.items())}
        res["resources"] = sampler.rows
        # oracle log (client-side) for independent audits
        RAW.mkdir(parents=True, exist_ok=True)
        with gzip.open(RAW / f"{name}.oracle.jsonl.gz", "wt") as f:
            for w in wl.oracle:
                for rec in w:
                    f.write(json.dumps(rec) + "\n")
        res["status"] = "ok"
        if verify_errors or pipe.errors or wl.errors:
            res["status"] = "ok_with_errors"
    except Exception as ex:
        res["status"] = "failed"; res["failure"] = f"{type(ex).__name__}: {ex}"; res["traceback"] = traceback.format_exc()
    finally:
        for o, m in ((pipe, "stop"), (sampler, "stop")):
            try:
                if o: getattr(o, m)()
            except Exception:
                pass
        if wl:
            wl.stop.set()
        res["finished"] = time.time()
        C.write_json(RAW / f"{name}.json", res)
    return res


def _count(vals):
    d = {}
    for v in vals:
        d[v] = d.get(v, 0) + 1
    return d


def _verify_cycle(client, pipe, method, mp, session, rounds, flagged_log, cfg, ctx=None):
    if method == "none":      # control: no verifier
        return
    t = time.time()
    if method in BRACKETS:
        if method == "bracket_pac":      # measurement-only: certificate(s) from a sampled pool, then the full bracket as reference
            for n_s in mp.get("ns", [300, 3000, mp.get("pool_n", 20000)]):     # the largest one is the pool used for offline sub-sampling
                rounds.append(V.sampled_certificate(client, n_s, mp.get("delta", 0.01), mp.get("grace_s", 3.0),
                                                    seed=cfg["seed"] * 100 + len([x for x in rounds if x.get("kind") == "pac"])))
            if mp.get("dst_n"):               # destination-side sample (index-only orphans / stale extras are invisible to the source frame)
                rounds.append(V.sampled_certificate(client, mp["dst_n"], mp.get("delta", 0.01), mp.get("grace_s", 3.0),
                                                    seed=cfg["seed"] * 100 + 50 + len(rounds), frame="dst"))
            for eps in mp.get("seq_eps", []):  # sequential certificate for target error rates eps
                rounds.append(V.sequential_certificate(client, eps, mp.get("delta", 0.01), mp.get("seq_batch", 500), mp.get("seq_max", 20000),
                                                       mp.get("grace_s", 3.0), seed=cfg["seed"] * 100 + 70 + len(rounds)))
        if method in ("bracket_bucket", "bracket_bucket_stored", "bracket_bucket_sweep"):
            # bracket_bucket_sweep: stored-fingerprint buckets, but every `sweep_every`-th cycle is a full per-key round
            n_cyc = session.__dict__.setdefault("_bucket_cycles", 0); session._bucket_cycles = n_cyc + 1
            if method == "bracket_bucket_sweep" and n_cyc % mp.get("sweep_every", 4) == mp.get("sweep_every", 4) - 1:
                r = session.run_full(); sm = r.summary(); sm["sweep"] = True; rounds.append(sm)
            else:
                summ, _drill = V.bucket_cycle(session, client, stored=(method != "bracket_bucket")); rounds.append(summ)
        else:
            r = session.run_full(); rounds.append(r.summary())
        before = set(session.divergent)
        for rr in session.run_rechecks(max_rounds=mp.get("recheck_rounds", 8), pause_s=mp.get("recheck_pause_s", 0.5)):
            rounds.append(rr.summary())
        for t_ev, k_ev, _typ in session.divergent_events[session.__dict__.setdefault("_logged_n", 0):]:
            if not any(x[1] == k_ev for x in flagged_log):
                flagged_log.append((t_ev, k_ev, "DIVERGENT"))
        session._logged_n = len(session.divergent_events)
        session.cycle_log.append({"t": time.time(), "pending_changed": len(session.unresolved_changed),
                                  "pending_suspect": len(session.suspect), "divergent": len(session.divergent),
                                  "locked": sum(x.get("locked", 0) for x in rounds[-8:] if x.get("kind") == "recheck")})
        for k, d in session.divergent.items():
            if k not in before or True:
                if not any(x[1] == k for x in flagged_log):
                    flagged_log.append((d["flagged_at"], k, "DIVERGENT"))
        return
    if method == "naive":
        r = V.naive_live(client)
    elif method == "tolerance":
        r = V.tolerance_window(client, mp.get("window_s", 2.0), mp.get("retries", 2))
    elif method == "sampling":
        r = V.sampling(client, mp.get("n", 5000))
    elif method == "ledger":
        r = V.ledger_restricted(client)
    elif method == "fence":
        r = V.fence_align(client, pipe)
    elif method == "fence_freeze":
        r = V.fence_freeze(client, ctx["wl"], pipe)
    else:
        raise ValueError(method)
    tt = r["t_start"] + r["total_s"]
    rec = {k: v for k, v in r.items() if k not in ("flagged", "detail")}
    if "detail" in r and len(r["detail"]) <= 400:
        rec["flagged_detail"] = {str(k): v for k, v in r["detail"].items()}
    rec["flagged_n"] = len(r["flagged"])
    rounds.append(rec)
    for k in r["flagged"]:
        flagged_log.append((tt, k, "FLAGGED"))


def _score(cfg, victims, extras, final_defects, flagged_log, rounds, session, pipe):
    vic_keys = {v["id"]: v for v in victims}
    ext_keys = {e["id"]: e for e in extras}
    expected_defects = {}
    for v in victims:
        expected_defects[v["id"]] = expected_effect(v)
    for e in extras:
        expected_defects[e["id"]] = "extra"
    exp, fin = set(expected_defects), set(final_defects)
    first_flag = {}
    for t, k, kind in sorted(flagged_log):
        first_flag.setdefault(k, t)
    onset = {}
    for rec in pipe.fault_log:
        onset.setdefault(rec["id"], rec["t"])
    for e in extras:
        if "injected_unix" in e:
            onset[e["id"]] = e["injected_unix"]
    tp = [k for k in first_flag if k in fin]
    fp = [k for k in first_flag if k not in fin]
    det = {}
    for k in exp:
        if k in first_flag and k in onset:
            det[k] = round(first_flag[k] - onset[k], 3)
    out = {
        "expected_defects": len(exp), "final_defects": len(fin),
        "expected_not_in_final": sorted(exp - fin)[:20], "unexplained_final": sorted(fin - exp)[:20],
        "unexplained_final_n": len(fin - exp),
        "flagged_unique_keys": len(first_flag), "true_flags": len(tp), "false_flags_not_in_final": len(fp),
        "false_flag_examples": sorted(fp)[:10],
        "expected_detected": len([k for k in exp if k in first_flag]),
        "final_detected": len([k for k in fin if k in first_flag]),
        "_first_flag": first_flag,
        "detection_latency_s": det,
        "detection_latency_p50": pct(list(det.values()), .5), "detection_latency_max": max(det.values()) if det else None,
    }
    if session is not None:
        # A key verified at a PIT captured AFTER the fault's onset, while it is truly defective, would be a
        # soundness violation. (Verification before onset is legitimate and ignored.)
        vb = getattr(session, "verified_buckets_log", [])
        lv = lambda k: max([session.last_verified.get(k, 0)] + [t for t, bs in vb if (k % C.BK) in bs])
        out["bracket_unsound_verified_on_defect"] = sorted(
            k for k in exp if k in fin and lv(k) > onset.get(k, float("inf")))[:20]
        out["bracket_pending_final"] = len(session.pending())
        out["bracket_divergent"] = len(session.divergent)
    return out


def load_config(path):
    return json.loads(Path(path).read_text())
