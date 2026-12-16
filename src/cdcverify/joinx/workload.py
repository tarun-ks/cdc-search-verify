"""Seeded source workload for the join-derived documents experiment (threads, one connection each).
Operations: item title update, item move (changes the referenced category), item archive/restore, item insert,
category rename (fan-out to all its items), periodic HUB category update (large fan-out), category launch (one
transaction inserts a new category and k items that reference it), rare category deactivate/activate (fan-out
delete / reinsert). Every committed write is counted; the oracle for correctness is the verifier's own source read."""
from __future__ import annotations

import random
import threading
import time

from . import schema as S
from .. import common as C


class JoinWorkload:
    def __init__(self, n_items, n_cats, writers=6, ops_per_sec=500.0, duration_s=40.0, seed=7, hub_period_s=5.0,
                 cat_rate=1.0, launch_rate=2.0, flip_rate=0.2, launch_k=(2, 8), start_delay_s=0.5, ladder=(), ladder_period_s=2.0):
        self.n_items, self.n_cats, self.W = n_items, n_cats, writers
        self.ops_per_sec, self.duration_s, self.seed = ops_per_sec, duration_s, seed
        self.hub_period_s, self.cat_rate, self.launch_rate, self.flip_rate = hub_period_s, cat_rate, launch_rate, flip_rate
        self.launch_k = launch_k
        self.ladder, self.ladder_period_s = list(ladder), ladder_period_s   # E13: category ids renamed in turn
        self.ladder_log = []        # (t_commit, cat_id)
        self.stop = threading.Event()
        self.threads = []
        self.errors = []
        self.counts = {k: 0 for k in ("update", "move", "flip", "insert", "cat", "hub", "launch", "catflip", "ladder", "err")}
        self.hub_log = []           # (t_commit, n_items_in_hub_at_that_time_unknown) times of hub updates
        self.t_start = None
        self.start_delay_s = start_delay_s
        self._lock = threading.Lock()

    def start(self):
        self.t_start = time.time() + self.start_delay_s
        for w in range(self.W):
            self._spawn(self._item_writer, w)
        self._spawn(self._cat_writer, 0)

    def _spawn(self, fn, w):
        def run():
            try:
                fn(w)
            except Exception as e:
                self.errors.append(f"{fn.__name__}{w}: {type(e).__name__}: {e}")
        t = threading.Thread(target=run, daemon=True, name=f"jw{fn.__name__}{w}")
        t.start(); self.threads.append(t)

    def _bump(self, k):
        with self._lock:
            self.counts[k] += 1

    def _end(self):
        return self.t_start + self.duration_s

    def _item_writer(self, w):
        rng = random.Random(self.seed * 1000 + w)
        conn = C.pg(autocommit=False)
        period = self.W / self.ops_per_sec
        nxt = self.t_start
        while not self.stop.is_set() and time.time() < self._end():
            now = time.time()
            if now < nxt:
                time.sleep(min(nxt - now, 0.05)); continue
            nxt += period * rng.uniform(0.5, 1.5)
            r = rng.random()
            try:
                if r < 0.72:
                    i = rng.randint(1, self.n_items)
                    conn.execute("UPDATE jitem SET title = %s WHERE id = %s", (f"t{rng.getrandbits(40):x}", i)); k = "update"
                elif r < 0.82:
                    i = rng.randint(1, self.n_items); c = rng.randint(2, self.n_cats)
                    conn.execute("UPDATE jitem SET cat_id = %s WHERE id = %s", (c, i)); k = "move"
                elif r < 0.90:
                    i = rng.randint(1, self.n_items)
                    conn.execute("UPDATE jitem SET status = CASE status WHEN 'PUBLISHED' THEN 'ARCHIVED' ELSE 'PUBLISHED' END "
                                 "WHERE id = %s", (i,)); k = "flip"
                else:
                    c = rng.randint(2, self.n_cats)
                    conn.execute("INSERT INTO jitem (id, title, cat_id, status) VALUES (nextval('jitem_id_seq'), %s, %s, 'PUBLISHED')",
                                 (f"t{rng.getrandbits(40):x}", c)); k = "insert"
                conn.commit(); self._bump(k)
            except Exception as e:
                conn.rollback(); self._bump("err"); self.errors.append(f"item: {type(e).__name__}: {e}"[:200]); time.sleep(0.05)
        conn.close()

    def _cat_writer(self, _w):
        rng = random.Random(self.seed * 1000 + 999)
        conn = C.pg(autocommit=False)
        t_hub = self.t_start + self.hub_period_s * 0.5
        t_cat = self.t_start; t_launch = self.t_start; t_flip = self.t_start + 3
        t_lad = self.t_start + 1.0; lad_i = 0
        ver = 0
        while not self.stop.is_set() and time.time() < self._end():
            now = time.time()
            try:
                if now >= t_hub:
                    ver += 1
                    conn.execute("UPDATE jcat SET name = %s, tier = (tier + 1) %% 5 WHERE cat_id = %s", (f"hub-v{ver}", S.HUB))
                    conn.commit(); self._bump("hub"); self.hub_log.append(time.time()); t_hub += self.hub_period_s
                elif self.ladder and now >= t_lad:
                    c = self.ladder[lad_i % len(self.ladder)]; lad_i += 1; ver += 1
                    conn.execute("UPDATE jcat SET name = %s WHERE cat_id = %s", (f"cat-{c}-v{ver}", c))
                    conn.commit(); self._bump("ladder"); self.ladder_log.append((time.time(), c)); t_lad += self.ladder_period_s
                elif now >= t_cat and self.cat_rate > 0:
                    c = rng.randint(2, self.n_cats); ver += 1
                    conn.execute("UPDATE jcat SET name = %s WHERE cat_id = %s", (f"cat-{c}-v{ver}", c))
                    conn.commit(); self._bump("cat"); t_cat = now + rng.expovariate(self.cat_rate)
                elif now >= t_launch and self.launch_rate > 0:
                    k = rng.randint(*self.launch_k)
                    cid = conn.execute("SELECT nextval('jcat_id_seq')").fetchone()[0]
                    conn.execute("INSERT INTO jcat (cat_id, name, tier) VALUES (%s, %s, %s)", (cid, f"cat-{cid}-v0", cid % 5))
                    for _ in range(k):
                        conn.execute("INSERT INTO jitem (id, title, cat_id, status) VALUES (nextval('jitem_id_seq'), %s, %s, 'PUBLISHED')",
                                     (f"t{rng.getrandbits(40):x}", cid))
                    conn.commit(); self._bump("launch"); t_launch = now + rng.expovariate(self.launch_rate)
                elif now >= t_flip and self.flip_rate > 0:
                    c = rng.randint(2, min(self.n_cats, 60))
                    conn.execute("UPDATE jcat SET active = NOT active WHERE cat_id = %s", (c,))
                    conn.commit(); self._bump("catflip"); t_flip = now + rng.expovariate(self.flip_rate)
                else:
                    time.sleep(0.01)
            except Exception as e:
                conn.rollback(); self._bump("err"); self.errors.append(f"cat: {type(e).__name__}: {e}"[:200]); time.sleep(0.05)
        conn.close()

    def join(self, timeout=None):
        for t in self.threads:
            t.join(timeout)
