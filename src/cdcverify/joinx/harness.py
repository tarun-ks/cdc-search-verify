"""One run of the join-derived-documents experiment: seed, start pipeline + workload, run verification cycles, final exact check."""
from __future__ import annotations

import json
import time
from pathlib import Path

from . import schema as S
from . import verify as V
from .pipeline import JoinPipeline
from .workload import JoinWorkload
from .. import common as C

RAW = C.ROOT / "results" / "raw"


def run(cfg: dict, out: Path | None = None) -> dict:
    t_begin = time.time()
    res = {"cfg": cfg, "started": t_begin, "status": "running"}
    conn, client = C.pg(), C.es()
    pipe = wl = None
    try:
        S.apply(conn)
        S.seed(conn, cfg["n_items"], cfg["n_cats"], cfg.get("hub_share", 0.15), cfg["seed"])
        ladder = []
        if cfg.get("canaries"):
            S.seed_canaries(conn)
            tg = tuple(cfg.get("ladder_targets", (1, 100, 1000, 4000)))
            ladder = ([(S.ONE_CAT, 1)] if cfg.get("one_item_rung") else []) + S.ladder_cats(conn, tg[1:] if cfg.get("one_item_rung") else tg)
            res["ladder"] = ladder
        S.recreate_index(client)
        pipe = JoinPipeline(mode=cfg["mode"], workers=cfg.get("workers", 4), cap=cfg.get("cap", 1000),
                            jitter_ms=cfg.get("jitter_ms", 300), apply_rate=cfg.get("apply_rate", 0.0), seed=cfg["seed"],
                            lanes=cfg.get("lanes", False), fan_min=cfg.get("fan_min", 200))
        pipe.start(conn)
        res["initial_docs"] = pipe.initial_docs
        time.sleep(1.0)
        wl = JoinWorkload(cfg["n_items"], cfg["n_cats"], writers=cfg.get("writers", 6), ops_per_sec=cfg.get("ops_per_sec", 500.0),
                          duration_s=cfg["duration_s"], seed=cfg["seed"], hub_period_s=cfg.get("hub_period_s", 5.0),
                          cat_rate=cfg.get("cat_rate", 1.0), launch_rate=cfg.get("launch_rate", 2.0),
                          flip_rate=cfg.get("flip_rate", 0.2), ladder=[c for c, _n in ladder],
                          ladder_period_s=cfg.get("ladder_period_s", 2.0))
        wl.start()
        can_i = can_c = None
        if cfg.get("canaries"):
            from .canary import ItemCanary, CatCanary
            can_i, can_c = ItemCanary(0.25), CatCanary(1.0)
            can_i.start(); can_c.start()
        vconn = C.pg()
        vclient = C.es()
        res["cycles"] = []
        gap = cfg.get("gap_s", 3.0)
        import threading
        stalls = list(cfg.get("stall_at", []))          # offsets (s after start) at which the apply stage is frozen for stall_s
        def _stall(off):
            while time.time() < wl.t_start + off:
                time.sleep(0.02)
            pipe.pause_until = time.monotonic() + cfg.get("stall_s", 12.0)
        for off in stalls:
            threading.Thread(target=_stall, args=(off,), daemon=True).start()
        fthreads = []
        for at in cfg["cycles_at"]:
            while time.time() < wl.t_start + at:
                time.sleep(0.05)
            rounds = []
            nr = cfg.get("n_rounds", 3)
            fr_box = {}
            for k in range(nr):
                t_next = time.time() if k == 0 else rounds[-1]["t_a"] + gap
                while time.time() < t_next:
                    time.sleep(0.02)
                rounds.append(V.bracket_round(vconn, vclient))
                if k == 0 and can_i is not None:
                    cand = V.age_candidates(rounds[0])
                    t_q = time.time()
                    ages_a = V.commit_ages(vconn, cand)
                    t_q = (t_q + time.time()) / 2
                if k == 0 and cfg.get("frontier"):
                    # white-box tier runs in parallel on its own connections, reusing round A's S1 snapshot
                    def _fr(s1=rounds[0]["s1"], box=fr_box):
                        c2, e2 = C.pg(), C.es()
                        try:
                            box["fr"] = V.frontier_round(c2, e2, s1, timeout=cfg.get("frontier_timeout", 60.0))
                        except Exception as e:
                            box["err"] = f"{type(e).__name__}: {e}"
                        finally:
                            c2.close(); e2.close()
                    th = threading.Thread(target=_fr, daemon=True); th.start()
            fn = V.evaluate_adaptive if nr > 6 else V.evaluate_drain if nr == 6 else V.evaluate_cycle
            vics = list(pipe.victims)
            ev = V.evaluate_drain(rounds, vics, want_sets=True) if (cfg.get("frontier") and nr == 6) else fn(rounds, vics)
            mature_set = ev.pop("_mature_set", None)
            if cfg.get("frontier"):
                th.join(cfg.get("frontier_timeout", 60.0) + 30)
                ev["frontier"] = V.score_frontier(fr_box.get("fr"), vics, mature_set or set())
                if "err" in fr_box:
                    ev["frontier"]["error"] = fr_box["err"]
                ev["frontier"]["t_since_A_s"] = round(time.time() - rounds[0]["t_a"], 1)
            if can_i is not None:
                ev2 = V.evaluate_cycle(rounds, vics, want_sets=True)
                mature2, vmap2 = ev2.pop("_mature_set"), ev2.pop("_vmap")
                sig = cfg.get("age_slack_s", 2.0)
                lag_item = can_i.max_lag
                lag_cat = lambda t0, t1: max(can_i.max_lag(t0, t1), can_c.max_lag(t0, t1))
                fs = {"age_item": V.age_flags(rounds[0], ages_a, t_q, lag_item, sig),
                      "age_cat": V.age_flags(rounds[0], ages_a, t_q, lag_cat, sig)}
                ev.update(V.score_sets(fs, rounds, vics, mature2, vmap2, V.classify_round(rounds[0])))
                ev["_age_candidates"] = len(ages_a)
                ev["_lag_item_max"] = round(max([l for t, l in can_i.log if rounds[0]["t_a"] - 10 <= t <= rounds[0]["t_pit"]] or [0]), 2)
                ev["_lag_cat_max"] = round(max([l for t, l in can_c.log if rounds[0]["t_a"] - 10 <= t <= rounds[0]["t_pit"]] or [0]), 2)
            ev["_at"] = at
            ev["_victims_so_far"] = len(pipe.victims)
            ev["_queue"] = sum(q.qsize() for q in pipe._queues)
            res["cycles"].append(ev)
        while time.time() < wl.t_start + cfg["duration_s"] + 0.5:
            time.sleep(0.05)
        wl.join(30)
        if can_i is not None:
            can_i.stop(); can_c.stop()
            res["canary_errors"] = (can_i.errors + can_c.errors)[:5]
            res["ladder_log"] = list(wl.ladder_log)
            res["hub_log"] = list(wl.hub_log)
        res["workload"] = dict(wl.counts); res["workload_errors"] = wl.errors
        res["drained"] = pipe.drain(timeout=180.0, settle=1.5)
        fe = V.exact_final(vconn, vclient, ids=True)
        res["final_exact"] = {k: v for k, v in fe.items() if k != "ids"}
        vids = {v["id"] for v in pipe.victims}
        res["final_defective_in_victims"] = sum(1 for i in fe["ids"] if i in vids)
        res["victims"] = len(pipe.victims)
        res["victim_ids_distinct"] = len({v["id"] for v in pipe.victims})
        res["pipeline_stats"] = dict(pipe.stats)
        res["pipeline_errors"] = list(pipe.errors)
        res["fanouts"] = pipe.fanout_durations()
        res["status"] = "ok" if not pipe.errors and not wl.errors else "ok_with_errors"
    except Exception as e:
        import traceback
        res["status"] = "failed"; res["error"] = f"{type(e).__name__}: {e}"; res["trace"] = traceback.format_exc()
    finally:
        try:
            if wl is not None:
                wl.stop.set()
            if pipe is not None:
                pipe.stop()
            conn.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=%s", (S.SLOT,))
        except Exception as e:
            res["cleanup_error"] = str(e)
    res["wall_s"] = round(time.time() - t_begin, 1)
    if out is not None:
        C.write_json(out, res)
    return res
