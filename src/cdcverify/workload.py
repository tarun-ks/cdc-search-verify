"""Seeded concurrent source workload . Writers own disjoint key partitions (id % workers) so the experiment is deterministic in its
*operation plan* even though thread interleaving is not.

Ground truth. Every committed operation is recorded client-side (the oracle log) with the time bracket around
COMMIT and the unique write token `gen` returned by the database. The oracle never reads the pipeline's ledger.
Designated VICTIM writes (one per reserved key, key never touched again) let the harness state exactly which keys
carry a permanent defect once a fault is injected on that write's event.
"""
from __future__ import annotations

import random
import threading
import time

from . import common as C

VICTIM_VERSION_BASE = 1_000_000


def mk_body(rng, nbytes):
    unit = "%032x" % rng.getrandbits(128)
    return (unit * (nbytes // 32 + 1))[:nbytes]


class Workload:
    def __init__(self, n_keys, body_bytes, workers=8, ops_per_sec=800.0, duration_s=30.0, seed=7,
                 mix=None, hot_n=50, p_hot=0.0, p_long=0.0, long_s=2.0, p_multi=0.1,
                 victims=None, start_delay_s=0.0):
        self.n_keys, self.body_bytes, self.W = n_keys, body_bytes, workers
        self.ops_per_sec, self.duration_s, self.seed = ops_per_sec, duration_s, seed
        self.mix = mix or {"update": 0.55, "flip": 0.15, "delete": 0.10, "reinsert": 0.10, "insert": 0.10}
        self.hot_n, self.p_hot, self.p_long, self.long_s, self.p_multi = hot_n, p_hot, p_long, long_s, p_multi
        self.victims = victims or []   # list of dict(id, type, at_s) ; reserved keys
        self.reserved = {v["id"] for v in self.victims}
        # long-transaction key pool: the highest 40 ids owned by each worker; never touched by the main path
        self.long_pool = {}
        for w in range(workers):
            owned = list(range(w + 1, n_keys + 1, workers))[-40:]
            self.long_pool[w] = owned
            self.reserved |= set(owned)
        self.long_threads = []
        self.stop = threading.Event()
        self.threads = []
        self.oracle = [[] for _ in range(workers)]
        self.txn_lat = [[] for _ in range(workers)]   # (t_begin, seconds begin->commit done, [key ids]) per ordinary txn
        self.counts = [dict(update=0, flip=0, delete=0, reinsert=0, insert=0, victim=0, miss=0, long=0, err=0)
                       for _ in range(workers)]
        self.victim_log = []
        self.frozen = threading.Event()
        self.idle = [threading.Event() for _ in range(workers)]
        self.t_start = None
        self.errors = []
        self.start_delay_s = start_delay_s

    def start(self):
        self.t_start = time.time() + self.start_delay_s
        for w in range(self.W):
            t = threading.Thread(target=self._run_safe, args=(w,), daemon=True, name=f"wl{w}")
            t.start(); self.threads.append(t)

    def _run_safe(self, w):
        try:
            self._run(w)
        except Exception as e:
            self.errors.append(f"wl{w}: {type(e).__name__}: {e}")

    def join(self, timeout=None):
        for t in self.threads:
            t.join(timeout)
        for t in list(self.long_threads):      # long transactions run in their own threads; wait for their commit
            t.join(timeout)

    def freeze(self, timeout=10.0):
        """Stop issuing new transactions and wait until every writer is idle between transactions."""
        self.frozen.set()
        t0 = time.time()
        while time.time() - t0 < timeout:
            if all(i.is_set() or not t.is_alive() for i, t in zip(self.idle, self.threads)):
                return True
            time.sleep(0.002)
        return False

    def thaw(self):
        self.frozen.clear()

    def finished(self):
        return not any(t.is_alive() for t in self.threads)

    # ------------------------------------------------------------------
    def _pick(self, rng, w, deleted):
        owned_n = (self.n_keys - (w + 1)) // self.W + 1     # ids w+1, w+1+W, ... <= n_keys
        for _ in range(20):
            if self.p_hot and rng.random() < self.p_hot:
                i = rng.randrange(min(self.hot_n, max(owned_n, 1)))
            else:
                i = rng.randrange(max(owned_n, 1))
            kid = w + 1 + i * self.W if w + 1 + i * self.W <= self.n_keys else None
            if kid is None or kid in deleted or kid in self.reserved:
                continue
            return kid
        return None

    def _run(self, w):
        rng = random.Random(self.seed * 1000 + w)
        conn = C.pg(autocommit=False)
        deleted: list[int] = []
        deleted_set: set[int] = set()
        next_new = self.n_keys + 1
        while next_new % self.W != (w + 1) % self.W:          # worker w owns ids == w+1 (mod W)
            next_new += 1
        my_victims = sorted([v for v in self.victims if v["id"] % self.W == (w + 1) % self.W],
                            key=lambda v: v["at_s"])
        vi = 0
        interval = self.W / self.ops_per_sec
        nxt = self.t_start
        kinds = list(self.mix.keys()); weights = [self.mix[k] for k in kinds]
        cnt = self.counts[w]
        while not self.stop.is_set():
            now = time.time()
            if self.frozen.is_set():                  # write freeze (baseline for pipelines that cannot hold intake)
                self.idle[w].set(); time.sleep(0.002); nxt = time.time(); continue
            self.idle[w].clear()
            if now - self.t_start >= self.duration_s and vi >= len(my_victims):
                break
            if now < nxt:
                time.sleep(min(nxt - now, 0.05)); continue
            nxt += interval
            try:
                if vi < len(my_victims) and now - self.t_start >= my_victims[vi]["at_s"]:
                    self._victim(conn, w, my_victims[vi], rng, cnt); vi += 1
                    continue
                if now - self.t_start >= self.duration_s:
                    time.sleep(0.05); continue
                if self.p_long and rng.random() < self.p_long and self.long_pool[w]:
                    lt = threading.Thread(target=self._long_txn, args=(w, rng.getrandbits(32)), daemon=True)
                    lt.start(); self.long_threads.append(lt); cnt["long"] += 1
                ops_in_txn = 1 + (1 if rng.random() < self.p_multi else 0)
                rec = []
                t_b = time.time()
                long_txn = False
                for _ in range(ops_in_txn):
                    kind = rng.choices(kinds, weights)[0]
                    if kind == "reinsert" and not deleted:
                        kind = "update"
                    if kind == "insert":
                        kid = next_new
                        r = self._do(conn, "insert", kid, rng, w)
                        next_new += self.W
                    elif kind == "reinsert":
                        kid = deleted.pop(rng.randrange(len(deleted))); deleted_set.discard(kid)
                        r = self._do(conn, "reinsert", kid, rng, w)
                    else:
                        kid = self._pick(rng, w, deleted_set)
                        if kid is None:
                            continue
                        r = self._do(conn, kind, kid, rng, w)
                    if r is None:
                        cnt["miss"] += 1; continue
                    rec.append((kind, kid, r))
                if long_txn and rec:
                    cnt["long"] += 1; time.sleep(self.long_s)
                t_c0 = time.time()
                conn.commit()
                t_c1 = time.time()
                self.txn_lat[w].append((t_b, t_c1 - t_b, [x[1] for x in rec]))
                for kind, kid, r in rec:
                    cnt[kind] += 1
                    if kind == "delete":
                        deleted.append(kid); deleted_set.add(kid)
                    self.oracle[w].append((t_c0, t_c1, kid, kind) + r)
            except Exception as e:
                conn.rollback(); cnt["err"] += 1
                if cnt["err"] < 5:
                    self.errors.append(f"wl{w} op error: {type(e).__name__}: {e}")
        conn.close()

    def _long_txn(self, w, seed):
        """A transaction that writes, stays open for long_s seconds, then commits. Keys come from a private pool."""
        try:
            rng = random.Random(seed)
            conn = C.pg(autocommit=False)
            kid = rng.choice(self.long_pool[w])
            r = self._do(conn, "update", kid, rng, w)
            time.sleep(self.long_s)
            t_c0 = time.time(); conn.commit(); t_c1 = time.time()
            if r is not None:
                self.oracle[w].append((t_c0, t_c1, kid, "update") + r)
            conn.close()
        except Exception as e:
            self.errors.append(f"long txn w{w}: {type(e).__name__}: {e}")

    def _do(self, conn, kind, kid, rng, w):
        """Returns (gen, status, version, digest|None) or None if the row did not exist."""
        body = mk_body(rng, self.body_bytes)
        title = f"title-{kid}-{rng.getrandbits(32):08x}"
        cur = conn.cursor()
        if kind == "update":
            cur.execute("UPDATE docs SET title=%s, body=%s, version=version+1, updated_at=clock_timestamp() "
                        "WHERE id=%s RETURNING gen, status, version", (title, body, kid))
        elif kind == "flip":
            cur.execute("UPDATE docs SET status=CASE WHEN status='PUBLISHED' THEN 'DRAFT' ELSE 'PUBLISHED' END, "
                        "title=%s, body=%s, version=version+1 WHERE id=%s RETURNING gen, status, version", (title, body, kid))
        elif kind in ("insert", "reinsert"):
            cur.execute("INSERT INTO docs (id,title,body,status,version) VALUES (%s,%s,%s,'PUBLISHED',1) "
                        "RETURNING gen, status, version", (kid, title, body))
        elif kind == "delete":
            cur.execute("DELETE FROM docs WHERE id=%s RETURNING id", (kid,))
            if cur.fetchone() is None:
                return None
            cur.execute("SELECT gen FROM tomb WHERE id=%s", (kid,))
            g = cur.fetchone()                      # no tombstone row when the control run has no triggers
            return (g[0] if g else 0, None, None, None)
        row = cur.fetchone()
        if row is None:
            return None
        gen, status, ver = row
        dig = C.doc_digest(kid, title, body, status, ver) if status == "PUBLISHED" else None
        return (gen, status, ver, dig)

    def _victim(self, conn, w, v, rng, cnt):
        kid, typ = v["id"], v["type"]
        ver = VICTIM_VERSION_BASE + kid % 1000
        body = mk_body(rng, self.body_bytes)
        title = f"victim-{kid}-{rng.getrandbits(24):06x}"
        cur = conn.cursor()
        t0 = time.time()
        if typ == "update":
            cur.execute("UPDATE docs SET title=%s, body=%s, version=%s WHERE id=%s RETURNING gen,status",
                        (title, body, ver, kid))
        elif typ == "flip_draft":
            cur.execute("UPDATE docs SET status='DRAFT', title=%s, body=%s, version=%s WHERE id=%s RETURNING gen,status",
                        (title, body, ver, kid))
        elif typ == "flip_pub":
            cur.execute("UPDATE docs SET status='PUBLISHED', title=%s, body=%s, version=%s WHERE id=%s RETURNING gen,status",
                        (title, body, ver, kid))
        elif typ == "insert":
            cur.execute("INSERT INTO docs (id,title,body,status,version) VALUES (%s,%s,%s,'PUBLISHED',%s) "
                        "RETURNING gen,status", (kid, title, body, ver))
        elif typ == "delete":
            cur.execute("DELETE FROM docs WHERE id=%s RETURNING id", (kid,))
        else:
            raise ValueError(typ)
        row = cur.fetchone()
        conn.commit()
        cnt["victim"] += 1
        self.victim_log.append({"id": kid, "type": typ, "version": ver, "committed_unix": time.time(),
                                "t_begin": t0, "gen": row[0] if row and typ != "delete" else None,
                                "fault": v.get("fault")})
