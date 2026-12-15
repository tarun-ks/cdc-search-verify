"""Pitfall catalogue on the Debezium -> Kafka -> Confluent ES sink stack.

One scenario = fresh schema + seeded table + bulk-loaded index + fresh connector pair, an ACTION, quiescence, the exact
final-state comparison (ground truth) and two verifiers (FrontierSession, BracketSession) scored against it."""
from __future__ import annotations

import random
import subprocess
import threading
import time

from . import common as C
from . import dbz as D
from . import verifiers as V

N = 3000
BIG = "(SELECT string_agg(md5(random()::text || d.id::text || g::text), '') FROM generate_series(1,256) g)"   # 8,192 hex chars per row


def _wait_http(url, timeout=120):
    import urllib.request
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            urllib.request.urlopen(url, timeout=3).read(); return True
        except Exception:
            time.sleep(2)
    return False


def _wait_running(pipe, timeout=150):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            st = pipe.status()
            ok = all(isinstance(s, dict) and s["connector"]["state"] == "RUNNING" and s["tasks"] and all(t["state"] == "RUNNING" for t in s["tasks"])
                     for s in st.values())
            if ok:
                return True
        except Exception:
            pass
        time.sleep(2)
    return False


class Mixed(threading.Thread):
    """Plain mixed writer (updates, flips, deletes, re-inserts) at ~ops/s for secs seconds."""

    def __init__(self, secs, ops, seed, n=N, writers=4):
        super().__init__(daemon=True)
        self.secs, self.ops, self.seed, self.n, self.writers = secs, ops, seed, n, writers
        self.counts = {"update": 0, "flip": 0, "delete": 0, "insert": 0, "err": 0}
        self.lock = threading.Lock()

    def _w(self, wid):
        rng = random.Random(self.seed * 100 + wid)
        c = C.pg()
        t_end = time.time() + self.secs
        gap = self.writers / self.ops
        i = 0
        while time.time() < t_end:
            k = rng.randint(1, self.n); r = rng.random(); i += 1
            try:
                if r < 0.70:
                    c.execute("UPDATE docs SET title=%s, body=%s, version=version+1 WHERE id=%s", (f"t-{wid}-{i}", f"b-{wid}-{i}" * 8, k)); kind = "update"
                elif r < 0.80:
                    c.execute("UPDATE docs SET status = CASE WHEN status='PUBLISHED' THEN 'DRAFT' ELSE 'PUBLISHED' END WHERE id=%s", (k,)); kind = "flip"
                elif r < 0.90:
                    c.execute("DELETE FROM docs WHERE id=%s", (k,)); kind = "delete"
                else:
                    c.execute("INSERT INTO docs (id,title,body,status,version) VALUES (%s,%s,%s,'PUBLISHED',1) ON CONFLICT (id) DO NOTHING",
                              (k, f"ins-{wid}-{i}", "inserted" * 8)); kind = "insert"
                with self.lock:
                    self.counts[kind] += 1
            except Exception:
                with self.lock:
                    self.counts["err"] += 1
            time.sleep(gap)
        c.close()

    def run(self):
        ts = [threading.Thread(target=self._w, args=(w,)) for w in range(self.writers)]
        [t.start() for t in ts]; [t.join() for t in ts]


# ------------------------------------------------------------------------------------------------ scenarios
def s_control(ctx):
    m = Mixed(15, 300, ctx["seed"]); m.start(); m.join(); ctx["wl"] = m.counts


def s_pk_update(ctx):
    c = C.pg()
    with c.transaction():
        c.execute("UPDATE docs SET id = id + 10000000 WHERE id %% 15 = 0 AND id <= %s", (N,))


def s_truncate(ctx):
    c = C.pg()
    c.execute("TRUNCATE docs")
    c.execute("INSERT INTO docs (id,title,body,status,version) VALUES (%s,'marker-0','marker','PUBLISHED',1)", (D.MARKER_ID,))
    for cid in ctx["pipe"].canaries:
        c.execute("INSERT INTO docs (id,title,body,status,version) VALUES (%s,'canary-0','canary','PUBLISHED',1)", (cid,))
    for k in range(10001, 10101):
        c.execute("INSERT INTO docs (id,title,body,status,version) VALUES (%s,%s,'new-after-truncate','PUBLISHED',1)", (k, f"post-trunc-{k}"))


def s_toast(ctx):
    c = C.pg()
    c.execute("UPDATE docs SET title = title || '-v2' WHERE id <= 1000")


def s_connect_restart(ctx):
    m = Mixed(15, 300, ctx["seed"]); m.start()
    time.sleep(5)
    subprocess.run(["docker", "restart", "cdcproj-connect"], capture_output=True, timeout=120)
    ctx["restarted_at"] = time.time()
    m.join()
    ctx["wl"] = m.counts
    _wait_http(D.CONNECT + "/")
    ctx["recovered"] = _wait_running(ctx["pipe"], 150)


def s_slot_gap(ctx):
    D._req("DELETE", f"/connectors/{D.SRC}")
    time.sleep(2)
    m = Mixed(5, 300, ctx["seed"]); m.start(); m.join(); ctx["wl"] = m.counts
    c = C.pg()
    try:
        c.execute("SELECT pg_drop_replication_slot('dbz_slot')")
        ctx["slot_dropped"] = True
    except Exception as e:
        ctx["slot_dropped"] = f"{type(e).__name__}: {e}"[:200]
    code, body = D._req("PUT", f"/connectors/{D.SRC}/config", D.source_config())
    ctx["recreate"] = code
    try:
        ctx["recovered"] = _wait_running(ctx["pipe"], 90)
    except Exception:
        ctx["recovered"] = False


def s_hot_storm(ctx):
    stop = time.time() + 15
    cnt = [0]
    lock = threading.Lock()

    def w(wid):
        rng = random.Random(ctx["seed"] * 10 + wid); c = C.pg(); i = 0
        while time.time() < stop:
            i += 1
            try:
                c.execute("UPDATE docs SET title=%s, version=version+1 WHERE id=%s", (f"hot-{wid}-{i}", rng.randint(1, 20)))
                with lock:
                    cnt[0] += 1
            except Exception:
                pass
        c.close()
    ts = [threading.Thread(target=w, args=(i,)) for i in range(8)]
    [t.start() for t in ts]; [t.join() for t in ts]
    ctx["wl"] = {"hot_updates": cnt[0]}


def s_oversize(ctx):
    c = C.pg()
    for i in range(1, 201):
        c.execute("UPDATE docs SET title=%s WHERE id=%s", (f"pre-{i}", i))
    time.sleep(1)
    c.execute("INSERT INTO docs (id,title,body,status,version) VALUES (50000,'big', repeat('x',1500000),'PUBLISHED',1)")
    time.sleep(2)
    for i in range(201, 401):
        c.execute("UPDATE docs SET title=%s WHERE id=%s", (f"post-{i}", i))
    ctx["post_writes"] = 200


def s_es_restart(ctx):
    m = Mixed(15, 300, ctx["seed"]); m.start()
    time.sleep(5)
    subprocess.run(["docker", "restart", "cdcproj-es"], capture_output=True, timeout=180)
    m.join(); ctx["wl"] = m.counts
    _wait_http("http://localhost:19200/_cluster/health", 120)
    time.sleep(3)
    ctx["recovered"] = _wait_running(ctx["pipe"], 150)


SCENARIOS = {"P0_control": s_control, "P1_pk_update": s_pk_update, "P2_truncate": s_truncate, "P3_toast": s_toast,
             "P5_connect_restart": s_connect_restart, "P6_slot_gap": s_slot_gap, "P7_hot_storm": s_hot_storm,
             "P11_oversize": s_oversize, "P15_es_restart": s_es_restart}
SINKS = {"default": {}, "ordered": {"max.in.flight.requests": "1"}}


def _verify(session_cls, client, pipe, label):
    t0 = time.time()
    kw = dict(timeout=20.0, grace_s=3.0) if session_cls is V.FrontierSession else dict(grace_s=3.0)
    s = session_cls(client, pipe, **kw) if session_cls is V.FrontierSession else session_cls(client, **kw)
    s.run_full()
    time.sleep(3.3)
    s.run_full()
    s.run_rechecks(max_rounds=6, pause_s=0.5)
    out = {"label": label, "divergent": set(s.divergent), "pending": len(s.pending()), "seconds": round(time.time() - t0, 1)}
    if hasattr(s, "frontier_log"):
        fl = [x for x in s.frontier_log if x]
        out["frontier_ok"] = sum(1 for x in fl if x["ok"]); out["frontier_rounds"] = len(fl)
    return out


def run(scenario, sink, seed, prelude=False):
    res = {"scenario": scenario, "sink": sink, "seed": seed, "started": time.time(), "status": "running"}
    conn = client = pipe = None
    try:
        client, conn = C.es(), C.pg()
        pipe = D.DbzPipeline(SINKS[sink], partitions=1)
        pipe.reset()
        C.apply_schema(conn)
        C.seed_pg(conn, 1000 if scenario == "P3_toast" else N, 256, seed=seed)
        if scenario == "P3_toast":
            conn.execute(f"UPDATE docs d SET body = {BIG}")
        D.DbzPipeline.prepare_source(conn, 1)
        D.DbzPipeline.dbz_index(client, 3, "1s")
        res["build"] = C.bulk_load(client, C.pg(False), ext_version=0)
        for attempt in (1, 2):                      # a stale Connect source offset from a prior run can fail the first start
            try:
                pipe.start(); break
            except RuntimeError as e:
                if attempt == 2 or "change stream" not in str(e):
                    raise
                res["start_retry"] = str(e)[:120]
                pipe.reset(); time.sleep(3)
                C.apply_schema(conn); C.seed_pg(conn, 1000 if scenario == "P3_toast" else N, 256, seed=seed)
                D.DbzPipeline.prepare_source(conn, 1); D.DbzPipeline.dbz_index(client, 3, "1s")
                res["build"] = C.bulk_load(client, C.pg(False), ext_version=0)
        if prelude:      # one throwaway change first, so the scenario's own events have topic offsets >= 1 (preload version is 0)
            conn.execute("INSERT INTO docs (id,title,body,status,version) VALUES (99999999,'prelude','prelude','PUBLISHED',1)")
            res["prelude_drained"] = bool(pipe.drain(60))
            res["prelude"] = True
        ctx = {"seed": seed, "pipe": pipe}
        t_a = time.time()
        SCENARIOS[scenario](ctx)
        res["action_s"] = round(time.time() - t_a, 1)
        res["ctx"] = {k: v for k, v in ctx.items() if k not in ("pipe",)}
        # ---- quiescence
        res["drained"] = bool(pipe.drain(90))
        try:
            res["status_end"] = {n: {"connector": s["connector"]["state"], "tasks": [(t["state"], (t.get("trace") or "")[:160]) for t in s["tasks"]]}
                                 for n, s in pipe.status().items() if isinstance(s, dict)}
        except Exception as e:
            res["status_end"] = f"{type(e).__name__}: {e}"
        for _ in range(3):
            try:
                ex = V.quiescent_exact(client); break
            except Exception as e:
                res["exact_retry"] = str(e)[:100]; time.sleep(5)
        det = ex["detail"]
        res["exact"] = {"defective": len(det), "types": {t: sum(1 for v in det.values() if v == t) for t in set(det.values())},
                        "sample": sorted(det)[:8], "checked": ex["checked"]}
        D_ = set(det)
        for cls, label in ((V.FrontierSession, "frontier"), (V.BracketSession, "bracket")):
            try:
                r = _verify(cls, client, pipe, label)
                div = r.pop("divergent")
                r.update({"flagged": len(div), "true": len(div & D_), "false": len(div - D_), "false_ids": sorted(div - D_)[:5], "missed_ids": sorted(D_ - div)[:5],
                          "recall": (len(div & D_) / len(D_)) if D_ else None})
                res[label] = r
            except Exception as e:
                res[label] = {"error": f"{type(e).__name__}: {e}"}
        res["status"] = "ok"
    except Exception as e:
        import traceback
        res["status"] = "failed"; res["error"] = f"{type(e).__name__}: {e}"; res["trace"] = traceback.format_exc()[-800:]
    finally:
        try:
            if pipe is not None:
                pipe.stop()
        except Exception:
            pass
    res["wall_s"] = round(time.time() - res["started"], 1)
    return res
