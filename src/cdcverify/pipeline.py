"""The pipeline UNDER TEST: PostgreSQL logical decoding (pgoutput) -> filtered/transformed docs -> Elasticsearch.

Design (deliberately ordinary, at-least-once):
  * reader   peeks the slot (pg_logical_slot_peek_binary_changes), parses pgoutput, dispatches whole
             transactions in WAL order;
  * workers  apply events in bulk requests, partitioned by key (healthy) or randomly (the `unordered`
             fault mode); healthy mode uses external versioning with the commit end-LSN so replays and
             races are idempotent;
  * ledger   workers record each applied event in PG table `ledger` (the pipeline's own ack record);
  * advancer moves the slot's confirmed position over the longest fully-applied prefix of transactions.
Projection F: status == 'PUBLISHED' -> index {id,title,body,status,version}; otherwise (or on DELETE) -> delete.

Fault injection is explicit and logged. A fault names a *victim event* (id, op, version) chosen by the
harness, so ground truth for "what is permanently wrong" is exact. Every injected fault is appended to the
fault log with its timestamp; the verifier never reads that log.

Control API for the snapshot-alignment BASELINE (hold/release); the proposed verifier does not use it.
"""
from __future__ import annotations

import array
import json
import queue
import random
import struct
import threading
import time
from dataclasses import dataclass, field

from . import common as C

PG_EPOCH_OFFSET = 946684800  # seconds between 1970-01-01 and 2000-01-01


# ----------------------------------------------------------------------------- pgoutput parsing
def _cstr(b: bytes, i: int):
    j = b.index(b"\x00", i)
    return b[i:j].decode(), j + 1


def _tuple(b: bytes, i: int, cols):
    (n,) = struct.unpack_from(">H", b, i)
    i += 2
    out = {}
    for c in range(n):
        kind = chr(b[i]); i += 1
        if kind in "nu":
            out[cols[c]] = None if kind == "n" else "__UNCHANGED__"
        else:
            (ln,) = struct.unpack_from(">I", b, i); i += 4
            out[cols[c]] = b[i:i + ln].decode(); i += ln
    return out, i


class Parser:
    def __init__(self):
        self.rel = {}

    def parse(self, data: bytes):
        t = chr(data[0])
        if t == "B":
            final_lsn, ts, xid = struct.unpack_from(">QqI", data, 1)
            return ("B", final_lsn, ts / 1e6 + PG_EPOCH_OFFSET, xid)
        if t == "C":
            _, commit_lsn, end_lsn, ts = struct.unpack_from(">BQQq", data, 1)
            return ("C", commit_lsn, end_lsn)
        if t == "R":
            (relid,) = struct.unpack_from(">I", data, 1)
            ns, i = _cstr(data, 5); name, i = _cstr(data, i)
            i += 1
            (n,) = struct.unpack_from(">H", data, i); i += 2
            cols = []
            for _ in range(n):
                i += 1
                cn, i = _cstr(data, i)
                i += 8
                cols.append(cn)
            self.rel[relid] = (name, cols)
            return ("R",)
        if t in "IUD":
            (relid,) = struct.unpack_from(">I", data, 1)
            name, cols = self.rel[relid]
            i = 5
            old = None
            if t in "UD" and chr(data[i]) in "KO":
                old, i = _tuple(data, i + 1, cols)
            new = None
            if t in "IU":
                assert chr(data[i]) == "N"
                new, i = _tuple(data, i + 1, cols)
            return (t, name, old, new)
        if t == "M":
            i = 1 + 1 + 8
            prefix, i = _cstr(data, i)
            (ln,) = struct.unpack_from(">I", data, i); i += 4
            return ("M", prefix, data[i:i + ln].decode())
        return ("?", t)


@dataclass(eq=False)
class Event:
    id: int
    op: str               # 'upsert' | 'delete'
    doc: dict | None      # projected doc (None for delete or predicate-excluded)
    version: int | None   # application version field of the row (for fault targeting only)
    lsn: int              # txn end lsn: external version
    commit_unix: float
    txn: "Txn" = None
    gen: int = 0          # pipeline generation (crash/restart)
    wgen: int = 0         # source write token (gen column) of this change; 0 for deletes


@dataclass(eq=False)
class Txn:
    xid: int
    end_lsn: int = 0
    commit_unix: float = 0.0
    events: list = field(default_factory=list)
    markers: list = field(default_factory=list)
    total: int = 0
    done: int = 0
    read_unix: float = 0.0


class CrashInjected(Exception):
    pass


def xid8_of(x32: int, xmax: int) -> int:
    """Reconstruct the 64-bit xid8 for a 32-bit xid seen in the stream, relative to a snapshot's xmax.
    Xids at or after xmax are FUTURE (not visible); only xids far above xmax belong to the previous epoch."""
    cand = ((xmax >> 32) << 32) | x32
    return cand - (1 << 32) if cand > xmax + (1 << 31) else cand


def parse_snapshot(s: str):
    xmin, xmax, xip = s.split(":")
    return int(xmin), int(xmax), {int(v) for v in xip.split(",") if v}


def visible_in(x32: int, snap) -> bool:
    xmin, xmax, xip = snap
    x = xid8_of(x32, xmax)
    return x < xmin or (x < xmax and x not in xip)


# ----------------------------------------------------------------------------- pipeline
class Pipeline:
    def __init__(self, index=C.INDEX, workers=4, batch=500, mode="keyed_versioned",
                 delay_ms=(0, 0), victims=None, transient_fail_p=0.0, crash_after_batch=None,
                 seed=1, peek_rows=20000, log_dir=None, ledger=True, fp=False):
        self.index = index
        self.nworkers = workers
        self.batch = batch
        self.mode = mode                      # 'keyed_versioned' (healthy) | 'unordered'
        self.delay_ms = delay_ms
        self.victims = victims or {}          # (id, op, version|None) -> fault kind
        self.transient_fail_p = transient_fail_p
        self.crash_after_batch = crash_after_batch
        self.rng = random.Random(seed)
        self.peek_rows = peek_rows
        self.fp = fp                          # carry digest/bucket fingerprint fields in the projected document
        self._peek_n = peek_rows
        self.ledger_on = ledger
        self.log_dir = log_dir
        self.client = C.es(pool=workers * 4 + 4)

        self._stop = threading.Event()
        self._lock = threading.RLock()
        self._slot_lock = threading.Lock()   # PG refuses advance while another session peeks the slot
        self._txns: list[Txn] = []
        self._queues = [queue.Queue() for _ in range(workers)]
        self._inflight = 0
        self._hold = False
        self._held: list[Txn] = []
        self._hold_t0 = None
        self.hold_log = []                    # [{duration_s, held_txns, held_events}]
        self._markers = {}
        self._cursor = 0
        self._gen = 0
        self._batches = 0
        self._crashed_once = False
        self.threads = []
        self.paused = threading.Event()       # set => reader stops reading (used by tests)
        self.fault_log = []
        self.stats = dict(read_txns=0, read_events=0, applied_events=0, bulk_calls=0, bulk_items_failed=0,
                          retries=0, permanent_failures=0, dead_letters=0, crashes=0, stale_gen_dropped=0)
        self.lag_t = array.array("d")
        self.lag_s = array.array("d")
        self.errors = []
        self.stalls = []                      # [(t_abs_start, t_abs_end)]: simulated pipeline slowdowns (apply blocked)
        self.stall_workers = None             # None: a stall blocks every worker; else only these worker numbers (key-selective lag)

    # ---- lifecycle
    def start(self):
        conn = C.pg()
        conn.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=%s",
                     (C.SLOT,))
        conn.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (C.SLOT,))
        conn.close()
        self.clock_off = C.clock_offset(C.pg())
        for target, name in [(self._reader, "reader"), (self._advancer, "advancer")]:
            self._spawn(target, name)
        for w in range(self.nworkers):
            self._spawn(self._worker, f"worker{w}", w)

    def _spawn(self, fn, name, *a):
        def run():
            try:
                fn(*a)
            except Exception as e:  # surfaced in results; never silent
                self.errors.append(f"{name}: {type(e).__name__}: {e}")
        t = threading.Thread(target=run, name=name, daemon=True)
        t.start()
        self.threads.append(t)

    def stop(self):
        self._stop.set()
        for t in self.threads:
            t.join(timeout=10)
        self.client.close()

    # ---- fault log
    def _log_fault(self, kind, ev, effect):
        rec = {"t": time.time(), "kind": kind, "id": ev.id, "op": ev.op, "version": ev.version,
               "lsn": ev.lsn, "effect": effect}
        self.fault_log.append(rec)

    def _victim_kind(self, ev):
        return self.victims.get((ev.id, ev.op, ev.version if ev.op == "upsert" else None))

    # ---- reader
    def _peek(self, conn):
        n = self._peek_n
        return conn.execute(
            "SELECT (lsn - '0/0'::pg_lsn)::bigint, xid::text::bigint, data "
            "FROM pg_logical_slot_peek_binary_changes(%s, NULL, %s, 'proto_version','1',"
            "'publication_names',%s,'messages','true')", (C.SLOT, n, C.PUB)).fetchall()

    def _reader(self):
        conn = C.pg()
        parser = Parser()
        while not self._stop.is_set():
            if self.paused.is_set():
                time.sleep(0.01); continue
            with self._slot_lock:
                rows = self._peek(conn)
            cur = None
            produced = 0
            for _lsn, _xid, data in rows:
                m = parser.parse(bytes(data))
                k = m[0]
                if k == "B":
                    cur = Txn(xid=m[3], commit_unix=m[2] - self.clock_off)
                elif k == "M" and cur is not None:
                    cur.markers.append((m[1], m[2]))
                elif k in "IUD" and cur is not None and m[1] == "docs":
                    cur.events.append(self._to_event(k, m, cur))
                elif k == "C" and cur is not None:
                    cur.end_lsn = m[2]
                    if cur.end_lsn > self._cursor:
                        self._cursor = cur.end_lsn
                        produced += 1
                        cur.read_unix = time.time()
                        self._dispatch(cur)
                    cur = None
            if not produced:
                if len(rows) >= self._peek_n:
                    # read-ahead window saturated by already-dispatched, unconfirmed txns (held or stalled): widen it, otherwise
                    # the reader can never reach a later marker and a hold that waits for that marker deadlocks.
                    self._peek_n *= 2
                time.sleep(0.01)

    def _to_event(self, k, m, txn):
        if k == "D":
            return Event(int(m[2]["id"]), "delete", None, None, 0, txn.commit_unix)
        row = m[3]
        if "__UNCHANGED__" in row.values():
            raise RuntimeError("unchanged TOAST column in pgoutput; workload must rewrite body")
        ver = int(row["version"])
        if row["status"] == "PUBLISHED":
            doc = {"id": int(row["id"]), "title": row["title"], "body": row["body"],
                   "status": row["status"], "version": ver}
            if self.fp:
                doc.update(C.fp_fields(doc["id"], doc["title"], doc["body"], doc["status"], doc["version"]))
            return Event(int(row["id"]), "upsert", doc, ver, 0, txn.commit_unix, wgen=int(row["gen"]))
        return Event(int(row["id"]), "upsert", None, ver, 0, txn.commit_unix, wgen=int(row["gen"]))  # excluded => delete

    def _dispatch(self, t: Txn):
        for e in t.events:
            e.lsn = t.end_lsn
            e.txn = t
        t.total = len(t.events)
        self.stats["read_txns"] += 1
        self.stats["read_events"] += t.total
        with self._lock:
            self._txns.append(t)
            for pfx, content in t.markers:
                if pfx == "verify":
                    self._markers[content] = (t.end_lsn, time.time())
            if self._hold:
                self._held.append(t)
                return
        self._enqueue(t)

    def _enqueue(self, t: Txn):
        for e in t.events:
            vk = self._victim_kind(e)
            if vk == "loss":
                self._log_fault("loss", e, "event dropped by reader before ack; slot advances past it")
                with self._lock:
                    t.done += 1
                continue
            e.gen = self._gen
            w = (e.id % self.nworkers) if self.mode == "keyed_versioned" else self.rng.randrange(self.nworkers)
            self._queues[w].put(e)

    # ---- workers
    def _worker(self, w):
        q = self._queues[w]
        conn = C.pg()
        rng = random.Random(1000 + w)
        while not self._stop.is_set():
            batch = []
            try:
                batch.append(q.get(timeout=0.05))
            except queue.Empty:
                continue
            while len(batch) < self.batch:
                try:
                    batch.append(q.get_nowait())
                except queue.Empty:
                    break
            with self._lock:
                self._inflight += 1
            try:
                batch = [e for e in batch if e.gen == self._gen] or []
                if batch:
                    now = time.time()
                    for a, b in self.stalls:
                        if a <= now < b and (self.stall_workers is None or w in self.stall_workers):
                            time.sleep(b - now)
                    if self.delay_ms[1] > 0:
                        time.sleep(rng.uniform(*self.delay_ms) / 1000.0)
                    self._apply(batch, conn)
            except CrashInjected:
                self._restart()
            except Exception as ex:
                self.errors.append(f"worker{w}: {type(ex).__name__}: {ex}")
            finally:
                with self._lock:
                    self._inflight -= 1

    def _apply(self, batch, conn):
        ops, sent, ledger_rows = [], [], []
        for e in batch:
            vk = self._victim_kind(e)
            if vk == "applyfail_ack":
                self._log_fault("applyfail_ack", e, "apply skipped but recorded as success")
                ledger_rows.append((e.lsn, e.id, True, e.wgen)); continue
            ext = {"version": e.lsn, "version_type": "external_gte"} if self.mode == "keyed_versioned" else {}
            if e.doc is None:
                ops.append({"delete": {"_index": self.index, "_id": e.id, **ext}})
            else:
                doc = dict(e.doc)
                if vk == "mixed_bulk":
                    doc["version"] = "not-an-int"          # real mapper_parsing_exception from ES
                    self._log_fault("mixed_bulk", e, "item rejected by ES; batch-level handler records success")
                ops.append({"index": {"_index": self.index, "_id": e.id, **ext}}); ops.append(doc)
            sent.append(e)
        permanent_fail_ids = set()
        if ops:
            pending_ops, pending_ev = ops, sent
            for attempt in range(6):
                self.stats["bulk_calls"] += 1
                resp = self.client.bulk(operations=pending_ops, refresh=False)
                retry_ops, retry_ev, i = [], [], 0
                for e, item in zip(pending_ev, resp["items"]):
                    r = next(iter(item.values()))
                    st = r["status"]
                    inject = self.transient_fail_p and attempt == 0 and self.rng.random() < self.transient_fail_p
                    if inject or st in (429, 503):
                        retry_ev.append(e); self.stats["retries"] += 1
                    elif st in (200, 201, 404, 409):     # 409 = superseded by a newer external version
                        pass
                    else:
                        self.stats["bulk_items_failed"] += 1
                        if self._victim_kind(e) != "mixed_bulk":
                            permanent_fail_ids.add(e.id); self.stats["dead_letters"] += 1
                if not retry_ev:
                    break
                # rebuild ops for the retry subset
                retry_ops = []
                for e in retry_ev:
                    ext = {"version": e.lsn, "version_type": "external_gte"} if self.mode == "keyed_versioned" else {}
                    if e.doc is None:
                        retry_ops.append({"delete": {"_index": self.index, "_id": e.id, **ext}})
                    else:
                        retry_ops.append({"index": {"_index": self.index, "_id": e.id, **ext}}); retry_ops.append(e.doc)
                pending_ops, pending_ev = retry_ops, retry_ev
                time.sleep(0.02 * (attempt + 1))
            else:
                for e in pending_ev:
                    permanent_fail_ids.add(e.id); self.stats["dead_letters"] += 1
        if self.crash_after_batch is not None and not self._crashed_once:
            with self._lock:
                self._batches += 1
                hit = self._batches >= self.crash_after_batch
                if hit:
                    self._crashed_once = True
            if hit:
                for e in batch[:3]:
                    self._log_fault("crash_replay", e, "crash after ES apply, before ledger/ack; will be redelivered")
                raise CrashInjected()
        now = time.time()
        for e in batch:
            if e.id in permanent_fail_ids:
                ledger_rows.append((e.lsn, e.id, False, e.wgen))
            elif self._victim_kind(e) != "applyfail_ack":
                ledger_rows.append((e.lsn, e.id, True, e.wgen))
            self.lag_t.append(now); self.lag_s.append(now - e.commit_unix)
        if self.ledger_on and ledger_rows:
            conn.execute("INSERT INTO ledger (lsn,id,ok,gen) SELECT * FROM unnest(%s::bigint[],%s::bigint[],%s::bool[],%s::bigint[])",
                         ([r[0] for r in ledger_rows], [r[1] for r in ledger_rows], [r[2] for r in ledger_rows],
                          [r[3] for r in ledger_rows]))
        with self._lock:
            for e in batch:
                if e.gen == self._gen:
                    e.txn.done += 1
            self.stats["applied_events"] += len(batch)

    def _restart(self):
        """Simulated process crash + restart: in-memory state lost; re-read from the slot's confirmed position."""
        with self._lock:
            self.stats["crashes"] += 1
            self._gen += 1
            for q in self._queues:
                while True:
                    try: q.get_nowait()
                    except queue.Empty: break
            self._txns = []
            self._held = []
            self._cursor = 0

    # ---- advancer
    def _advancer(self):
        conn = C.pg()
        confirmed = 0
        while not self._stop.is_set():
            time.sleep(0.2)
            last = None
            with self._lock:
                while self._txns and self._txns[0].done >= self._txns[0].total and \
                        id(self._txns[0]) not in {id(h) for h in self._held}:
                    last = self._txns.pop(0).end_lsn
            if last and last > confirmed:
                with self._slot_lock:
                    conn.execute("SELECT pg_replication_slot_advance(%s, %s::pg_lsn)", (C.SLOT, C.to_lsn_text(last)))
                confirmed = last

    # ---- control API (baseline only)
    def hold(self):
        with self._lock:
            self._hold, self._hold_t0 = True, time.time()

    def wait_marker(self, nonce, timeout=60.0):
        d = time.time() + timeout
        while time.time() < d:
            with self._lock:
                if nonce in self._markers:
                    return self._markers[nonce]
            time.sleep(0.005)
        return None

    def thread_stacks(self):
        import sys as _sys, traceback as _tb, threading as _th
        out = {}
        frames = _sys._current_frames()
        for t in _th.enumerate():
            if t.name.startswith(("worker", "reader", "advancer")) and t.ident in frames:
                out[t.name] = "".join(_tb.format_stack(frames[t.ident])[-5:])[-900:]
        return out

    def debug_state(self):
        with self._lock:
            held = set(map(id, self._held))
            undone = [(t.done, t.total) for t in self._txns if id(t) not in held and t.done < t.total]
            return {"stacks": self.thread_stacks(), "inflight": self._inflight, "undone_txns": len(undone), "undone_examples": undone[:5],
                    "held": len(self._held), "hold": self._hold, "gen": self._gen}

    def wait_idle(self, timeout=120.0):
        """All dispatched, non-held transactions fully applied and no batch in flight."""
        d = time.time() + timeout
        while time.time() < d:
            with self._lock:
                held = set(map(id, self._held))
                busy = self._inflight > 0 or any(
                    t.done < t.total for t in self._txns if id(t) not in held)
            if not busy:
                return True
            time.sleep(0.005)
        return False

    def release_visible(self, snap):
        """Release held txns visible in snapshot `snap` (in WAL order); keep the rest held."""
        with self._lock:
            rel = [t for t in self._held if visible_in(t.xid, snap)]
            self._held = [t for t in self._held if not visible_in(t.xid, snap)]
        for t in rel:
            self._enqueue(t)
        return len(rel), len(self._held)

    def resume(self):
        with self._lock:
            rest = list(self._held); self._held = []
            self._hold = False
            dur = time.time() - self._hold_t0 if self._hold_t0 else 0.0
            self.hold_log.append({"duration_s": dur, "held_txns": len(rest),
                                  "held_events": sum(len(t.events) for t in rest)})
        for t in rest:
            self._enqueue(t)

    # ---- observability
    def backlog(self):
        with self._lock:
            return sum(t.total - t.done for t in self._txns)

    def drain(self, timeout=300.0, quiet_txns=0):
        """Wait until every read transaction is applied (used at end of runs)."""
        d = time.time() + timeout
        while time.time() < d:
            if self.backlog() == 0 and self._inflight == 0 and not self._held:
                return True
            time.sleep(0.05)
        return False
