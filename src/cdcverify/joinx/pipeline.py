"""The join pipeline UNDER TEST: logical decoding (pgoutput) of two tables -> in-memory join state -> Elasticsearch.

Document D(item) = (title, cat_id, cat_name, cat_tier), present iff item.status = PUBLISHED and its category is active.
A change to an ITEM row re-emits that item's document; a change to a CATEGORY row re-emits the documents of ALL items that
reference it (fan-out). State (items, categories, items-by-category) lives in the joiner thread, as in a stream-table join.
Emitted documents carry the two tokens they were built from (stamp_item, stamp_cat) - the verifier may use them for diagnosis.
Writes use external_gte versions drawn from a pipeline-local counter in emission order (per-key order is preserved by
key-partitioned workers); the source LSN cannot be the version because a join output depends on two source streams.

Modes (anomaly generators with exact, logged victims; the verifier never reads the victim log):
  healthy       one ordered stream, whole transactions applied atomically (declared atomicity: transaction).
  fanout_cap    healthy, but a category change re-emits only the first `cap` items of the category (page-size bug).
  skew_keep     item and category parts of each transaction are consumed by independent streams with random delay
                U(0, jitter_ms); unmatched items are RETAINED (left-join state), so every document heals: only transient.
  skew_drop     as skew_keep, but an item event whose category is not (yet) known is dropped without being stored
                (stream-table inner-join semantics): a permanent loss.
`apply_rate` (docs/s, total) throttles the apply stage so that a large fan-out takes visible time (lag amplification).
"""
from __future__ import annotations

import heapq
import queue
import random
import threading
import time

from . import schema as S
from .. import common as C
from ..pipeline import Parser


class JoinPipeline:
    def __init__(self, mode="healthy", workers=4, batch=500, cap=1000, jitter_ms=300, apply_rate=0.0, seed=1, lanes=False, fan_min=200):
        assert mode in ("healthy", "fanout_cap", "skew_keep", "skew_drop")
        self.mode, self.nworkers, self.batch, self.cap = mode, workers, batch, cap
        self.jitter_s = jitter_ms / 1000.0
        self.apply_rate = apply_rate
        self.rng = random.Random(seed)
        self.client = C.es(pool=workers * 2 + 4)
        self.cats, self.items, self.by_cat, self.emitted = {}, {}, {}, {}
        self._stop = threading.Event()
        self._heap, self._hseq = [], 0
        self._hlock = threading.Lock()
        self._queues = [queue.Queue() for _ in range(workers)]
        self._lowq = [queue.Queue() for _ in range(workers)]   # E13: low-priority lane for fan-out documents
        self.lanes, self.fan_min = lanes, fan_min
        self._seq = 1
        self.threads, self.errors = [], []
        self.victims = []                 # dicts: t, id, item_gen, cat_gen, why
        self.fanouts = []                 # dicts: t_start, n, t_done (filled by the joiner when emitted, workers when applied)
        self.stats = dict(read_txns=0, emitted=0, bulk=0, bulk_errors=0, dropped_unmatched=0, capped=0)
        self._reader_idle = threading.Event()
        self._inflight = 0
        self._ilock = threading.Lock()
        self.last_applied_t = 0.0
        self.applied_log = []             # (time, max seq applied by a bulk call), for fan-out duration estimates
        # E10: frontier export (white-box progress signal) and fault injection
        self.pause_until = 0.0            # monotonic time until which workers stall (stall-and-resume injection)
        self._cur_lsn = None              # lsn of the unit the joiner is processing
        self._unit_log = []               # (lsn, seq_hi) of processed units whose ops may still be un-acked
        self._read_through = 0            # end lsn of the last transaction read by the reader (pushed before this is set)
        self._disp = [0] * workers        # highest seq dispatched to worker w
        self._ack = [0] * workers         # highest seq acked (bulk returned) by worker w
        self._canary = {}                 # canary row gen -> lsn at which the joiner processed it
        self._mver = 1
        self.frontier_log = []            # (time, F_lsn, canary_done_gen) as published

    # ----------------------------------------------------------------------------------- doc construction
    def _content(self, i):
        it = self.items.get(i)
        if it is None or it["status"] != "PUBLISHED":
            return None
        c = self.cats.get(it["cat_id"])
        if c is None or not c["active"]:
            return None
        return (it["title"], it["cat_id"], c["name"], c["tier"])

    def _doc(self, i):
        ct = self._content(i)
        if ct is None:
            return None
        it, c = self.items[i], self.cats[self.items[i]["cat_id"]]
        return {"id": i, "title": ct[0], "cat_id": ct[1], "cat_name": ct[2], "cat_tier": ct[3],
                "stamp_item": it["gen"], "stamp_cat": c["gen"]}

    # ----------------------------------------------------------------------------------- start / stop
    def start(self, conn):
        """Create the slot BEFORE loading the state so that nothing committed in between is lost; the caller keeps the source
        quiescent until start() returns."""
        conn.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (S.SLOT,))
        for r in conn.execute("SELECT cat_id, name, tier, active, gen FROM jcat").fetchall():
            self.cats[r[0]] = {"name": r[1], "tier": r[2], "active": r[3], "gen": r[4], "lsn": 0}
        for r in conn.execute("SELECT id, title, cat_id, status, gen FROM jitem").fetchall():
            self.items[r[0]] = {"title": r[1], "cat_id": r[2], "status": r[3], "gen": r[4], "lsn": 0}
            self.by_cat.setdefault(r[2], set()).add(r[0])
        from elasticsearch import helpers

        def gen():
            for i in self.items:
                d = self._doc(i)
                self.emitted[i] = self._content(i)
                if d is not None:
                    yield {"_op_type": "index", "_index": S.INDEX, "_id": i, "version": 1, "version_type": "external_gte",
                           "_source": d}
        ok = 0
        for success, _ in helpers.streaming_bulk(self.client, gen(), chunk_size=5000, raise_on_error=False, max_retries=0,
                                                 request_timeout=180):
            ok += int(success)
        self.client.indices.refresh(index=S.INDEX)
        self._seq = 2
        self.initial_docs = ok
        for fn, name in ((self._reader, "reader"), (self._joiner, "joiner")):
            self._spawn(fn, name)
        for w in range(self.nworkers):
            self._spawn(self._worker, f"worker{w}", w)
        self._spawn(self._publisher, "publisher")

    def _spawn(self, fn, name, *a):
        def run():
            try:
                fn(*a)
            except Exception as e:
                self.errors.append(f"{name}: {type(e).__name__}: {e}")
        t = threading.Thread(target=run, daemon=True, name=name)
        t.start(); self.threads.append(t)

    def stop(self):
        self._stop.set()
        for t in self.threads:
            t.join(timeout=10)
        self.client.close()

    # ----------------------------------------------------------------------------------- reader
    def _push(self, ready, unit):
        with self._hlock:
            self._hseq += 1
            heapq.heappush(self._heap, (ready, self._hseq, unit))

    def _reader(self):
        conn = C.pg()
        parser = Parser()
        cur = None
        while not self._stop.is_set():
            rows = conn.execute(
                "SELECT lsn::text, data FROM pg_logical_slot_get_binary_changes(%s, NULL, 3000, 'proto_version','1',"
                "'publication_names',%s)", (S.SLOT, S.PUB)).fetchall()
            if not rows:
                self._reader_idle.set(); time.sleep(0.02); continue
            self._reader_idle.clear()
            for _lsn, data in rows:
                m = parser.parse(bytes(data))
                k = m[0]
                if k == "B":
                    cur = {"item": [], "cat": []}
                elif k in "IUD" and cur is not None and m[1] in ("jitem", "jcat"):
                    cur["item" if m[1] == "jitem" else "cat"].append((k, m[3] if m[3] is not None else m[2]))
                elif k == "C" and cur is not None:
                    end_lsn = m[2]
                    self.stats["read_txns"] += 1
                    now = time.monotonic()
                    if self.mode in ("healthy", "fanout_cap"):
                        self._push(now, ("both", end_lsn, cur["item"] + cur["cat"]))
                    else:
                        for part in ("item", "cat"):
                            if cur[part]:
                                self._push(now + self.rng.uniform(0, self.jitter_s), (part, end_lsn, cur[part]))
                    self._read_through = max(self._read_through, end_lsn)
                    cur = None

    # ----------------------------------------------------------------------------------- joiner
    def _joiner(self):
        while not self._stop.is_set():
            with self._hlock:
                unit = None
                if self._heap and self._heap[0][0] <= time.monotonic():
                    unit = heapq.heappop(self._heap)[2]
                    self._cur_lsn = unit[1]
            if unit is None:
                time.sleep(0.005); continue
            seq_hi = self._process(*unit)
            with self._hlock:
                if seq_hi is not None:
                    self._unit_log.append((unit[1], seq_hi))
                self._cur_lsn = None

    def _process(self, kind, lsn, rows):
        affected = set()
        direct = set()
        fan_ids = []
        fan_cid = None
        victims_pending = []
        for op, tup in rows:
            if "cat_id" in tup and "name" in tup:                 # category row
                cid = int(tup["cat_id"])
                old = self.cats.get(cid)
                if old is not None and old["lsn"] > lsn:
                    continue
                self.cats[cid] = {"name": tup["name"], "tier": int(tup["tier"]), "active": tup["active"] == "t",
                                  "gen": int(tup["gen"]), "lsn": lsn}
                if cid == 0:                                       # verifier canary row (never has members, never emitted)
                    self._canary[int(tup["gen"])] = lsn
                members = sorted(self.by_cat.get(cid, ()))
                fan_total = len(members)
                if self.mode == "fanout_cap" and len(members) > self.cap:
                    victims_pending.extend((m, None) for m in members[self.cap:]); members = members[:self.cap]
                    self.stats["capped"] += 1
                fan_ids.append(fan_total)
                if fan_cid is None or fan_total > max(fan_ids[:-1] or [0]):
                    fan_cid = cid
                affected.update(members)
            else:                                                  # item row
                i = int(tup["id"])
                old = self.items.get(i)
                if old is not None and old["lsn"] > lsn:
                    continue
                cid = int(tup["cat_id"])
                if self.mode == "skew_drop" and cid not in self.cats:
                    self.stats["dropped_unmatched"] += 1          # inner-join semantics: no match -> record dropped, not stored
                    victims_pending.append((i, int(tup["gen"])))
                    continue
                if old is not None:
                    self.by_cat.get(old["cat_id"], set()).discard(i)
                self.items[i] = {"title": tup["title"], "cat_id": cid, "status": tup["status"], "gen": int(tup["gen"]), "lsn": lsn}
                self.by_cat.setdefault(cid, set()).add(i)
                affected.add(i); direct.add(i)
        # logged victims: items whose CORRECT document differs from what the pipeline last emitted for them. Correctness is
        # judged against the pipeline's own (possibly stale/partial) state for capped fan-out, against the DB for dropped items.
        for i, row_gen in victims_pending:
            it = self.items.get(i)
            if it is None:                                         # dropped item never stored: the row itself is the victim
                self.victims.append({"t": time.time(), "id": i, "item_gen": row_gen, "cat_gen": None, "why": self.mode})
                continue
            c = self.cats.get(it["cat_id"])
            exp = self._content(i)
            if exp != self.emitted.get(i):
                self.victims.append({"t": time.time(), "id": i, "item_gen": it["gen"], "cat_gen": c["gen"] if c else None,
                                     "why": self.mode})
        # emission
        t0 = time.time()
        ops = []
        for i in affected:
            d = self._doc(i)
            self.emitted[i] = self._content(i)
            ops.append((i, d, self._seq)); self._seq += 1
        for (i, d, s) in ops:
            self._disp[i % self.nworkers] = s
            lane = self._lowq if (self.lanes and i not in direct) else self._queues
            lane[i % self.nworkers].put((i, d, s))
        self.stats["emitted"] += len(ops)
        big = max(fan_ids) if fan_ids else 0
        if big >= self.fan_min:
            self.fanouts.append({"t_start": t0, "n": big, "cat": fan_cid, "last_seq": ops[-1][2] if ops else None})
        return ops[-1][2] if ops else None

    # ----------------------------------------------------------------------------------- workers
    def _worker(self, w):
        q = self._queues[w]
        lowq = self._lowq[w]
        per_worker_rate = (self.apply_rate / self.nworkers) if self.apply_rate else 0.0
        while not self._stop.is_set():
            try:
                first = q.get(timeout=0.05) if not self.lanes else q.get_nowait()
                src = q
            except queue.Empty:
                if not self.lanes:
                    continue
                try:
                    first = lowq.get_nowait(); src = lowq
                except queue.Empty:
                    time.sleep(0.004); continue
            items = [first]
            t_end = time.monotonic() + 0.015
            while len(items) < self.batch and time.monotonic() < t_end:
                try:
                    items.append(src.get_nowait())
                except queue.Empty:
                    time.sleep(0.002)
            while time.monotonic() < self.pause_until and not self._stop.is_set():
                time.sleep(0.05)
            t0 = time.monotonic()
            with self._ilock:
                self._inflight += 1
            ops = []
            for i, d, s in items:
                if d is None:
                    ops.append({"delete": {"_index": S.INDEX, "_id": i, "version": s, "version_type": "external_gte"}})
                else:
                    ops.append({"index": {"_index": S.INDEX, "_id": i, "version": s, "version_type": "external_gte"}})
                    ops.append(d)
            try:
                r = self.client.bulk(operations=ops)
                self.stats["bulk"] += 1
                if r.get("errors"):
                    for it in r["items"]:
                        st = list(it.values())[0]
                        if st.get("status", 200) >= 400 and st.get("status") != 404:
                            self.stats["bulk_errors"] += 1
            except Exception as e:
                self.errors.append(f"worker{w}: {type(e).__name__}: {e}")
            finally:
                with self._ilock:
                    self._inflight -= 1
                self._ack[w] = max(s for _, _, s in items)
            self.last_applied_t = time.time()
            if per_worker_rate:
                need = len(items) / per_worker_rate - (time.monotonic() - t0)
                if need > 0:
                    time.sleep(need)
            self.applied_log.append((time.time(), max(s for _, _, s in items)))

    # ----------------------------------------------------------------------------------- frontier publisher (white-box tier)
    def frontier(self):
        """(F_lsn, canary_done_gen): every source transaction with end lsn <= F_lsn has been read, joined and ALL of its
        Elasticsearch operations have been acknowledged by the bulk API (not necessarily searchable yet)."""
        pend = [self._ack[w] for w in range(self.nworkers) if self._ack[w] < self._disp[w]]
        a_seq = min(pend) if pend else 1 << 62
        with self._hlock:
            self._unit_log = [u for u in self._unit_log if u[1] > a_seq]
            lsns = [h[2][1] for h in self._heap] + [u[0] for u in self._unit_log]
            if self._cur_lsn is not None:
                lsns.append(self._cur_lsn)
            rt = self._read_through
        f = (min(lsns) - 1) if lsns else rt
        done = max([g for g, l in self._canary.items() if l <= f] or [0])
        return f, done

    def _publisher(self):
        client = C.es()
        while not self._stop.is_set():
            f, done = self.frontier()
            doc = {"id": -1, "title": "_frontier", "cat_id": 0, "cat_name": "_", "cat_tier": 0, "stamp_item": done, "stamp_cat": f}
            try:
                self._mver += 1
                client.index(index=S.INDEX, id=-1, document=doc, version=self._mver, version_type="external_gte")
                self.frontier_log.append((time.time(), f, done))
            except Exception as e:
                self.errors.append(f"publisher: {type(e).__name__}: {e}")
            time.sleep(0.1)

    # ----------------------------------------------------------------------------------- drain
    def idle(self):
        with self._hlock:
            h = len(self._heap)
        qs = sum(q.qsize() for q in self._queues) + sum(q.qsize() for q in self._lowq)
        with self._ilock:
            inf = self._inflight
        return self._reader_idle.is_set() and h == 0 and qs == 0 and inf == 0

    def drain(self, timeout=120.0, settle=1.0):
        t0 = time.time(); ok_since = None
        while time.time() - t0 < timeout:
            if self.idle():
                ok_since = ok_since or time.time()
                if time.time() - ok_since >= settle:
                    self.client.indices.refresh(index=S.INDEX)
                    return True
            else:
                ok_since = None
            time.sleep(0.05)
        return False

    def fanout_durations(self):
        """Approximate t_done of each large fan-out: first time a bulk call applied a seq >= the fan-out's last seq (workers
        run in parallel, so this is a lower bound of the time the slowest worker finished)."""
        out = []
        log = sorted(self.applied_log)
        for f in self.fanouts:
            t_done = next((t for t, sq in log if f["last_seq"] is not None and sq >= f["last_seq"] and t >= f["t_start"]), None)
            out.append({"t_start": f["t_start"], "n": f["n"], "cat": f.get("cat"), "seconds": None if t_done is None else round(t_done - f["t_start"], 3)})
        return out
