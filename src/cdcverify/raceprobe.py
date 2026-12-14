"""RaceProbe: active, adaptive probing of a CDC -> search-index pipeline for ORDERING RACES.

Instead of scanning the index, write small adversarial operation schedules on private tracer keys (ids >= TRACER_BASE, which flow through
the same publication and pipeline), wait for the tracer key to settle, and compare its final searchable state with the exact expected
state (tracer keys are private and quiescent, so the oracle is exact). Failure probability is estimated as a function of the
inter-operation gap g with Wilson intervals; the edge of the race window is found by bisection; failing schedules are reduced to a
smaller reproducer by dropping operations. Cost: a few hundred tracer writes, no scan of production data.

Patterns (final expected state in brackets):
  del_reins      INSERT k; wait g; DELETE k; wait g; INSERT k (v2)         [present v2]    delete -> re-insert race
  del_reins_warm (k exists and has settled)  DELETE k; wait g; INSERT k    [present v2]    minimal form of the above
  upd_upd        INSERT k; wait g; UPDATE k (v2)                           [present v2]    two quick updates
  flip           INSERT k (published); wait g; UPDATE status DRAFT; wait g; UPDATE status PUBLISHED (v3)   [present v3]  predicate exit/enter
  ins_del        INSERT k; wait g; DELETE k                                [absent]        insert -> delete
"""
from __future__ import annotations

import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from . import common as C

TRACER_BASE = 7_000_000_000
_counter = [0]
_lock = threading.Lock()


def _next_key():
    with _lock:
        _counter[0] += 1
        return TRACER_BASE + _counter[0]


def wilson(k, n, z=1.96):
    if n == 0:
        return (0.0, 1.0)
    p = k / n
    d = 1 + z * z / n
    c = p + z * z / (2 * n)
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return ((c - h) / d, (c + h) / d)


def _sleep(s):
    if s <= 0:
        return
    end = time.perf_counter() + s
    if s > 0.004:
        time.sleep(s - 0.002)
    while time.perf_counter() < end:
        pass


def _title(k, v):
    return f"probe-{k}-v{v}"


def _ins(conn, k, v, status="PUBLISHED"):
    conn.execute("INSERT INTO docs (id,title,body,status,version) VALUES (%s,%s,%s,%s,%s)", (k, _title(k, v), "probe", status, v))


def run_schedule(pattern, k, g, settle_s=6.0, client=None):
    """Execute one schedule on tracer key k with gap g (seconds). Returns dict(measured_gap_s, ok, final, expected, settle_s)."""
    conn = C.pg()
    t_commit = []
    try:
        if pattern == "del_reins_warm":
            _ins(conn, k, 1)
            _wait_present(client, k, _title(k, 1), settle_s)
            t0 = time.perf_counter()
            conn.execute("DELETE FROM docs WHERE id=%s", (k,)); t_commit.append(time.perf_counter())
            _sleep(g)
            _ins(conn, k, 2); t_commit.append(time.perf_counter())
            exp = ("present", _title(k, 2))
        elif pattern == "del_reins":
            _ins(conn, k, 1); t_commit.append(time.perf_counter())
            _sleep(g)
            conn.execute("DELETE FROM docs WHERE id=%s", (k,)); t_commit.append(time.perf_counter())
            _sleep(g)
            _ins(conn, k, 2); t_commit.append(time.perf_counter())
            exp = ("present", _title(k, 2))
        elif pattern == "upd_upd":
            _ins(conn, k, 1); t_commit.append(time.perf_counter())
            _sleep(g)
            conn.execute("UPDATE docs SET title=%s, version=2 WHERE id=%s", (_title(k, 2), k)); t_commit.append(time.perf_counter())
            exp = ("present", _title(k, 2))
        elif pattern == "flip":
            _ins(conn, k, 1); t_commit.append(time.perf_counter())
            _sleep(g)
            conn.execute("UPDATE docs SET status='DRAFT', version=2, title=%s WHERE id=%s", (_title(k, 2), k)); t_commit.append(time.perf_counter())
            _sleep(g)
            conn.execute("UPDATE docs SET status='PUBLISHED', version=3, title=%s WHERE id=%s", (_title(k, 3), k)); t_commit.append(time.perf_counter())
            exp = ("present", _title(k, 3))
        elif pattern == "ins_del":
            _ins(conn, k, 1); t_commit.append(time.perf_counter())
            _sleep(g)
            conn.execute("DELETE FROM docs WHERE id=%s", (k,)); t_commit.append(time.perf_counter())
            exp = ("absent", None)
        else:
            raise ValueError(pattern)
    finally:
        conn.close()
    # the gap that matters is between the LAST two commits (the racing pair)
    mg = t_commit[-1] - t_commit[-2] if len(t_commit) >= 2 else 0.0
    ok, final = _wait_final(client, k, exp, settle_s)
    return {"key": k, "pattern": pattern, "gap_req_s": g, "gap_s": mg, "ok": ok, "final": final, "expected": list(exp)}


def _get(client, k):
    try:
        r = client.get(index=C.INDEX, id=str(k))
        return r["_source"].get("title")
    except Exception as e:
        if getattr(e, "status_code", None) == 404 or "NotFound" in type(e).__name__:
            return None
        raise


def _wait_present(client, k, title, timeout):
    d = time.time() + timeout
    while time.time() < d:
        if _get(client, k) == title:
            return True
        time.sleep(0.05)
    return False


def _wait_final(client, k, exp, timeout):
    d = time.time() + timeout
    cur = None
    while time.time() < d:
        cur = _get(client, k)
        if (exp[0] == "absent" and cur is None) or (exp[0] == "present" and cur == exp[1]):
            # require stability for one more poll (a late reordered event would flip it)
            time.sleep(0.25)
            cur2 = _get(client, k)
            if cur2 == cur:
                return True, cur
        time.sleep(0.05)
    return False, cur


def trial_batch(client, pattern, g, n, settle_s=6.0, parallel=12):
    keys = [_next_key() for _ in range(n)]
    with ThreadPoolExecutor(parallel) as ex:
        res = list(ex.map(lambda k: run_schedule(pattern, k, g, settle_s, client), keys))
    fails = sum(1 for r in res if not r["ok"])
    return {"pattern": pattern, "gap_req_s": g, "n": n, "fails": fails, "rate": fails / n, "wilson95": wilson(fails, n),
            "measured_gap_median_s": sorted(r["gap_s"] for r in res)[len(res) // 2], "examples": [r for r in res if not r["ok"]][:3]}


def estimate_window(client, pattern, grid=(0.0, 0.005, 0.01, 0.02, 0.04, 0.08, 0.16), m=24, settle_s=6.0, thr=0.05, bisect_iters=4):
    """Failure curve over a gap grid, then bisection for the largest gap whose failure rate still exceeds thr."""
    curve = [trial_batch(client, pattern, g, m, settle_s) for g in grid]
    failing = [c for c in curve if c["rate"] > thr and c["wilson95"][0] > 0]
    edge = None
    if failing:
        lo = max(c["gap_req_s"] for c in failing)                 # still failing
        higher = [c["gap_req_s"] for c in curve if c["gap_req_s"] > lo]
        hi = min(higher) if higher else None                       # first grid gap above that was clean
        extra = []
        if hi is not None:
            for _ in range(bisect_iters):
                mid = (lo + hi) / 2
                b = trial_batch(client, pattern, mid, m, settle_s); extra.append(b)
                if b["rate"] > thr and b["wilson95"][0] > 0:
                    lo = mid
                else:
                    hi = mid
            edge = {"last_failing_gap_s": lo, "first_clean_gap_s": hi, "midpoint_s": (lo + hi) / 2}
        else:
            edge = {"last_failing_gap_s": lo, "first_clean_gap_s": None, "midpoint_s": None}
        curve += extra
    return {"pattern": pattern, "curve": sorted(curve, key=lambda c: c["gap_req_s"]), "edge": edge, "thr": thr, "m": m}


def predicted_unordered_fail(g, jitter_s=0.060, workers=4):
    """Closed form for the 'unordered' reference pipeline on an idle system: events of one key go to independent uniformly random workers;
    each batch waits U(0, jitter) before applying; the pair is mis-ordered iff the first event's delay exceeds the second's by more than
    the gap. P = (1 - 1/workers) * (1 - g/jitter)^2 / 2 for 0 <= g <= jitter (apply time and queueing ignored)."""
    if g >= jitter_s:
        return 0.0
    return (1 - 1 / workers) * (1 - g / jitter_s) ** 2 / 2
