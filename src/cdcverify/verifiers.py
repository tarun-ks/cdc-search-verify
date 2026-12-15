"""Verifiers: the proposed BRACKET protocol and the comparison baselines.

Everything here reads (a) PostgreSQL under REPEATABLE READ snapshots and (b) the ACTUAL searchable state of
Elasticsearch through a refreshed point-in-time view, scanning _source and recomputing digests locally.
The proposed protocol never reads the pipeline's ledger or any event stream; the ledger-based baseline does.

Bracket round (real-time order, enforced by program order and measured):
    S1 snapshot  <  explicit refresh  <  PIT open  <  S2 snapshot
A key is VERIFIED iff its source identity token (row gen, tombstone gen) is identical at S1 and S2 (so no write
to it happened in the bracket) AND the PIT document digest equals the expected projection of the S1 row.
Keys whose token differs are CHANGED (unresolved this round, never counted verified). Stable keys that mismatch are
BEHIND-or-DEFECT; a key becomes DIVERGENT only if the same unchanged source token mismatches in two rounds at
least `grace_s` apart (so legitimate lag shorter than grace cannot be flagged). Anything else is INCONCLUSIVE.
"""
from __future__ import annotations

import random
import threading
import time
import uuid
from dataclasses import dataclass, field
from concurrent.futures import ThreadPoolExecutor

from . import common as C
from .pipeline import parse_snapshot

VERIFIED, CHANGED, MISMATCH = "VERIFIED", "CHANGED", "MISMATCH"


class IncompleteScan(Exception):
    """The destination enumeration may not cover the full searchable population. The round is INCONCLUSIVE."""


# ----------------------------------------------------------------------------- reads
def begin_snapshot(conn):
    """Open a REPEATABLE READ READ ONLY transaction; the snapshot is taken by the first statement, which
    returns the snapshot text. Caller must pass a fresh non-autocommit connection."""
    import psycopg
    conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
    conn.read_only = True
    return conn.execute("SELECT pg_current_snapshot()::text").fetchone()[0]


def read_source_full(conn):
    """Return (row_gen, digest_or_None, tomb_gen). Runs inside the already-open snapshot."""
    rows = {}
    with conn.cursor(name="srcfull") as cur:
        cur.itersize = 20000
        cur.execute(f"SELECT id, gen, CASE WHEN {C.PROJECTION_PREDICATE} THEN {C.DIGEST_SQL} END FROM docs")
        for i, g, d in cur:
            rows[i] = (g, d)
    tomb = dict(conn.execute("SELECT id, gen FROM tomb").fetchall())
    return rows, tomb


def read_source_tokens(conn):
    rows = {}
    with conn.cursor(name="srctok") as cur:
        cur.itersize = 50000
        cur.execute("SELECT id, gen FROM docs")
        for i, g in cur:
            rows[i] = g
    tomb = dict(conn.execute("SELECT id, gen FROM tomb").fetchall())
    return rows, tomb


def read_source_subset(conn, ids, digest=True):
    ids = list(ids)
    if digest:
        r = conn.execute(f"SELECT id, gen, CASE WHEN {C.PROJECTION_PREDICATE} THEN {C.DIGEST_SQL} END "
                         "FROM docs WHERE id = ANY(%s)", (ids,)).fetchall()
        rows = {i: (g, d) for i, g, d in r}
    else:
        rows = {i: g for i, g in conn.execute("SELECT id, gen FROM docs WHERE id = ANY(%s)", (ids,)).fetchall()}
    tomb = dict(conn.execute("SELECT id, gen FROM tomb WHERE id = ANY(%s)", (ids,)).fetchall())
    return rows, tomb


def open_pit(client, index=C.INDEX):
    return client.open_point_in_time(index=index, keep_alive="15m")["id"]


def scan_pit(client, pit, ids=None, size=5000):
    """Enumerate the searchable population of the PIT view; digest recomputed from returned _source."""
    out = {}
    after = None
    chunks = [None] if ids is None else [ids[i:i + 5000] for i in range(0, len(ids), 5000)]
    for ch in chunks:
        after = None
        while True:
            kw = dict(size=size if ch is None else len(ch) + 1, pit={"id": pit, "keep_alive": "15m"},
                      sort=[{"_shard_doc": "asc"}], source=list(C.FIELDS), track_total_hits=False)
            kw["query"] = {"match_all": {}} if ch is None else {"terms": {"id": ch}}
            if after is not None:
                kw["search_after"] = after
            resp = client.search(**kw)
            sh = resp.get("_shards", {})
            if resp.get("timed_out") or sh.get("failed", 0) or sh.get("successful", 0) != sh.get("total", -1):
                raise IncompleteScan(f"shards={sh} timed_out={resp.get('timed_out')}")
            hits = resp["hits"]["hits"]
            if not hits:
                break
            for h in hits:
                s = h["_source"]
                out[int(h["_id"])] = C.doc_digest(s.get("id"), s.get("title"), s.get("body"), s.get("status"),
                                                  s.get("version"))
            after = hits[-1]["sort"]
            if ch is not None:
                break
    return out


# ----------------------------------------------------------------------------- bracket
@dataclass
class RoundResult:
    kind: str
    t_s1: float = 0.0
    t_refresh: float = 0.0
    t_pit: float = 0.0
    t_s2: float = 0.0
    t_end: float = 0.0
    universe: int = 0
    verified: int = 0
    changed: dict = field(default_factory=dict)          # id -> token at S1
    mismatch: dict = field(default_factory=dict)         # id -> (type, token)
    bracket_s: float = 0.0
    read_s: float = 0.0
    notes: dict = field(default_factory=dict)
    verified_ids: set = field(default_factory=set)

    def summary(self):
        mt = {}
        for _, (t, _) in self.mismatch.items():
            mt[t] = mt.get(t, 0) + 1
        return {"kind": self.kind, "t_s1": self.t_s1, "universe": self.universe, "verified": self.verified,
                "changed": len(self.changed), "mismatch": len(self.mismatch), "mismatch_types": mt,
                "bracket_s": round(self.bracket_s, 4), "read_s": round(self.read_s, 3),
                "total_s": round(self.t_end - self.t_s1, 3), **self.notes}


def classify(src1, tomb1, src2, tomb2, es_view, restrict=None):
    """Pure function: the heart of the protocol. src1: id->(gen,digest|None); src2: id->gen."""
    ids = set(src1) | set(tomb1) | set(src2) | set(tomb2) | set(es_view)
    if restrict is not None:
        ids &= set(restrict)
    verified, changed, mismatch = set(), {}, {}
    for k in ids:
        t1 = (src1[k][0] if k in src1 else None, tomb1.get(k))
        t2 = (src2.get(k), tomb2.get(k))
        if t1 != t2:
            changed[k] = t1
            continue
        want = src1[k][1] if k in src1 else None
        have = es_view.get(k)
        if want == have:
            verified.add(k)
        else:
            typ = "missing" if have is None else ("extra" if want is None else "stale")
            mismatch[k] = (typ, t1)
    return ids, verified, changed, mismatch


def take_row_locks(ids, timeout_ms=300):
    """Hybrid mode: FOR SHARE row locks (writers to these rows wait) in a READ COMMITTED transaction. Returns
    (conn, locked_ids). Only existing rows can be locked; if the lock cannot be taken within timeout_ms the
    attempt is abandoned (round proceeds as a plain bracket round, which is still sound)."""
    lc = C.pg(False)
    lc.execute(f"SET lock_timeout = {int(timeout_ms)}")
    try:
        rows = lc.execute("SELECT id FROM docs WHERE id = ANY(%s) ORDER BY id FOR SHARE", (sorted(ids),)).fetchall()
        return lc, {r[0] for r in rows}
    except Exception:
        try: lc.rollback(); lc.close()
        except Exception: pass
        return None, set()


def bracket_round(client, subset=None, index=C.INDEX, pool=None, lock_ids=None, after_s1=None):
    """One bracketed round. subset=None -> whole population; else a targeted re-check of those ids.
    lock_ids (hybrid): rows share-locked from before S1 until after S2 so they cannot change inside the bracket."""
    r = RoundResult("full" if subset is None else "recheck")
    c1, c2 = C.pg(False), C.pg(False)
    lc, locked = (take_row_locks(lock_ids) if lock_ids else (None, set()))
    t_lock0 = time.time()
    if lock_ids:
        r.notes["lock_requested"] = len(lock_ids)
        r.notes["locked"] = len(locked)
    try:
        begin_snapshot(c1);                        r.t_s1 = time.time()
        if after_s1 is not None:                   # frontier hook (canary commit + wait until searchable), strictly after S1
            r.notes["frontier"] = after_s1()
        client.indices.refresh(index=index);       r.t_refresh = time.time()
        pit = open_pit(client, index);             r.t_pit = time.time()
        begin_snapshot(c2);                        r.t_s2 = time.time()
        if lc is not None:
            try:
                lc.rollback(); lc.close()
            except Exception:
                pass
            r.notes["lock_hold_s"] = round(time.time() - t_lock0, 4)
            lc = None
        r.bracket_s = r.t_s2 - r.t_s1
        t0 = time.time()
        if subset is None:
            with ThreadPoolExecutor(3) as ex:
                f1 = ex.submit(read_source_full, c1)
                f2 = ex.submit(read_source_tokens, c2)
                f3 = ex.submit(scan_pit, client, pit)
                (src1, tomb1), (src2, tomb2), es_view = f1.result(), f2.result(), f3.result()
            ids, ver, chg, mis = classify(src1, tomb1, src2, tomb2, es_view)
        else:
            sub = sorted(subset)
            src1, tomb1 = read_source_subset(c1, sub, True)
            s2, tomb2 = read_source_subset(c2, sub, False)
            es_view = scan_pit(client, pit, ids=sub)
            ids, ver, chg, mis = classify(src1, tomb1, s2, tomb2, es_view, restrict=sub)
        r.read_s = time.time() - t0
        r.universe, r.verified, r.changed, r.mismatch, r.verified_ids = len(ids), len(ver), chg, mis, ver
        try:
            client.close_point_in_time(id=pit)
        except Exception:
            pass
    finally:
        for c in (c1, c2, lc):
            if c is None: continue
            try: c.rollback(); c.close()
            except Exception: pass
    r.t_end = time.time()
    return r


class BracketSession:
    """Multi-round protocol state: tracks mismatching stable tokens and applies the grace rule."""

    def __init__(self, client, grace_s=3.0, index=C.INDEX, lock_after=None, canary=None):
        self.client, self.grace_s, self.index = client, grace_s, index
        self.canary = canary              # optional lag evidence: DIVERGENT requires measured lag < grace over the last `grace` seconds
        self.lock_after = lock_after      # hybrid: re-check attempts >= lock_after share-lock still-CHANGED rows
        self.suspect = {}          # id -> (token, first_seen_unix, type)
        self.divergent = {}        # id -> dict(type, token, first_seen, flagged_at)
        self.rounds = []
        self.ever_verified = set()
        self.last_verified = {}      # id -> unix time of the PIT capture in the latest round that verified it
        self.unresolved_changed = set()
        self.divergent_events = []   # (t, key, type) at the moment a DIVERGENT verdict is first issued (even if the key later heals)
        self._ever_flagged = set()
        self.lag_blocked = set()   # keys whose DIVERGENT verdict was withheld because the canary showed lag >= grace
        self.cycle_log = []        # per verification cycle: what remained unresolved after the re-check rounds

    def ingest(self, r: RoundResult):
        self.rounds.append(r.summary())
        for k in r.verified_ids:
            self.suspect.pop(k, None)
            self.unresolved_changed.discard(k)
            self.divergent.pop(k, None)    # a defect that is gone at a verified boundary is not "present"
        self.ever_verified |= r.verified_ids
        for k in r.verified_ids:
            self.last_verified[k] = r.t_pit
        for k, tok in r.changed.items():
            self.unresolved_changed.add(k)
        for k, (typ, tok) in r.mismatch.items():
            self.unresolved_changed.discard(k)
            prev = self.suspect.get(k)
            if prev is not None and prev[0] == tok:
                if r.t_s1 - prev[1] >= self.grace_s and k not in self.divergent:
                    if self.canary is not None and self.canary.max_lag(max(prev[1], r.t_pit - self.grace_s), r.t_pit) >= self.grace_s:
                        self.lag_blocked.add(k)           # pipeline demonstrably behind during the interval: stay INCONCLUSIVE
                    else:
                        self.lag_blocked.discard(k)
                        self.divergent[k] = {"type": typ, "token": tok, "first_seen": prev[1], "flagged_at": r.t_pit}
                        if k not in self._ever_flagged:
                            self._ever_flagged.add(k); self.divergent_events.append((r.t_pit, k, typ))
            else:
                self.suspect[k] = (tok, r.t_s1, typ)

    def pending(self):
        return set(self.suspect) | set(self.unresolved_changed)

    def verdict(self):
        if self.divergent:
            return "DIVERGENT"
        if self.pending():
            return "INCONCLUSIVE"
        return "CONSISTENT"

    def run_full(self):
        r = bracket_round(self.client, None, self.index); self.ingest(r); return r

    def run_rechecks(self, max_rounds=3, pause_s=0.0):
        out = []
        for attempt in range(max_rounds):
            sub = self.pending()
            if not sub:
                break
            if pause_s: time.sleep(pause_s)
            lock = (set(self.unresolved_changed) & sub) if (self.lock_after is not None and attempt >= self.lock_after) else None
            r = bracket_round(self.client, sub, self.index, lock_ids=lock); self.ingest(r); out.append(r)
        return out


class FrontierSession(BracketSession):
    """Like BracketSession, but every round (full or re-check) first waits for the pipeline's frontier (per-partition canaries
    searchable, see DbzPipeline.frontier_wait). If the wait succeeded, a token-stable mismatch is DIVERGENT at once (no grace); if it
    timed out the round is handled by the ordinary grace rule (INCONCLUSIVE until the grace has passed)."""

    def __init__(self, client, pipe, timeout=60.0, **kw):
        super().__init__(client, grace_s=kw.pop("grace_s", 3.0), **kw)
        self.pipe, self.timeout = pipe, timeout
        self.frontier_log = []

    def _round(self, subset):
        r = bracket_round(self.client, subset, self.index, after_s1=lambda: self.pipe.frontier_wait(self.timeout))
        self.frontier_log.append(r.notes.get("frontier"))
        if r.notes.get("frontier", {}).get("ok"):
            self.rounds.append(r.summary())
            for k in r.verified_ids:
                self.suspect.pop(k, None); self.unresolved_changed.discard(k); self.divergent.pop(k, None)
                self.last_verified[k] = r.t_pit
            self.ever_verified |= r.verified_ids
            for k in r.changed:
                self.unresolved_changed.add(k)
            for k, (typ, tok) in r.mismatch.items():
                self.unresolved_changed.discard(k)
                if k not in self.divergent:
                    self.divergent[k] = {"type": typ, "token": tok, "first_seen": r.t_s1, "flagged_at": r.t_pit}
                    if k not in self._ever_flagged:
                        self._ever_flagged.add(k); self.divergent_events.append((r.t_pit, k, typ))
        else:
            self.ingest(r)
        return r

    def run_full(self):
        return self._round(None)

    def run_rechecks(self, max_rounds=3, pause_s=0.0):
        out = []
        for attempt in range(max_rounds):
            sub = self.pending()
            if not sub:
                break
            if pause_s: time.sleep(pause_s)
            out.append(self._round(sub))
        return out


# ----------------------------------------------------------------------------- bucketed bracket (data movement O(B), not O(N))
_PUB = C.PROJECTION_PREDICATE
# Per-key token = (docs.gen, tomb.gen). Its 60-bit hash is split in three 20-bit chunks that are SUMMED per bucket: an ORDER-INDEPENDENT
# additive multiset hash. (A per-bucket max(gen) test is UNSOUND: gens are drawn at statement time, not commit time, so a transaction that
# drew a small gen before S1 and commits between S1 and S2 changes the bucket without changing its max. Only identity of tokens may be used.)
_TOKH = f"('x' || substr(md5(coalesce(d.id, t.id)::text || ':' || coalesce(d.gen, -1)::text || ':' || coalesce(t.gen, -1)::text), 1, 15))::bit(60)::bigint"
BUCKET_SRC_SQL = f"""
SELECT b, sum((th >> 40) & 1048575), sum((th >> 20) & 1048575), sum(th & 1048575), count(*), count(*) FILTER (WHERE pub),
       coalesce(sum((h >> 40) & 1048575) FILTER (WHERE pub), 0),
       coalesce(sum((h >> 20) & 1048575) FILTER (WHERE pub), 0),
       coalesce(sum(h & 1048575) FILTER (WHERE pub), 0)
FROM (SELECT coalesce(d.id, t.id) % {C.BK} AS b, {_TOKH} AS th, coalesce(d.pub, false) AS pub, coalesce(d.h, 0) AS h
      FROM (SELECT id, gen, ({_PUB}) AS pub,
                   CASE WHEN {_PUB} THEN ('x' || substr({C.DIGEST_SQL}, 1, 15))::bit(60)::bigint ELSE 0 END AS h FROM docs) d
           FULL JOIN tomb t ON d.id = t.id) u
GROUP BY b"""
BUCKET_TOK_SQL = f"""
SELECT b, sum((th >> 40) & 1048575), sum((th >> 20) & 1048575), sum(th & 1048575)
FROM (SELECT coalesce(d.id, t.id) % {C.BK} AS b, {_TOKH} AS th FROM docs d FULL JOIN tomb t ON d.id = t.id) u GROUP BY b"""


# Stored-fingerprint variant : per-row token/content fingerprints are maintained by triggers at write time (C.FP_SCHEMA_SQL),
# so the source side is a plain GROUP BY over stored integers. Token chunks are per ROW VERSION (docs row and tomb row hashed separately and
# summed), still identity-only and additive. n_keys counts docs rows + tomb rows (a key with both counts twice; used for coverage only).
STORED_SRC_SQL = f"""
SELECT b, sum(t0), sum(t1), 0, sum(n), sum(np), sum(s0), sum(s1), sum(s2) FROM (
  SELECT id % {C.BK} AS b, ft0 AS t0, ft1 AS t1, 1 AS n, CASE WHEN {_PUB} THEN 1 ELSE 0 END AS np, fh0 AS s0, fh1 AS s1, fh2 AS s2 FROM docs
  UNION ALL SELECT id % {C.BK}, ft0, ft1, 1, 0, 0, 0, 0 FROM tomb) u GROUP BY b"""
STORED_TOK_SQL = f"""
SELECT b, sum(t0), sum(t1), 0 FROM (SELECT id % {C.BK} AS b, ft0 AS t0, ft1 AS t1 FROM docs
  UNION ALL SELECT id % {C.BK}, ft0, ft1 FROM tomb) u GROUP BY b"""


def es_bucket_aggs(client, pit):
    """Per-bucket (doc count, sum h0, sum h1, sum h2) of the searchable view, computed server-side on the PIT."""
    resp = client.search(pit={"id": pit, "keep_alive": "15m"}, size=0, track_total_hits=False, aggs={"b": {
        "terms": {"field": "bk", "size": C.BK, "shard_size": C.BK},
        "aggs": {"s0": {"sum": {"field": "h0"}}, "s1": {"sum": {"field": "h1"}}, "s2": {"sum": {"field": "h2"}}}}})
    sh = resp.get("_shards", {})
    if resp.get("timed_out") or sh.get("failed", 0) or sh.get("successful", 0) != sh.get("total", -1):
        raise IncompleteScan(f"shards={sh} timed_out={resp.get('timed_out')}")
    return {int(b["key"]): (b["doc_count"], int(b["s0"]["value"]), int(b["s1"]["value"]), int(b["s2"]["value"]))
            for b in resp["aggregations"]["b"]["buckets"]}


def classify_buckets(src1, tok2, dst):
    """Pure. src1: bucket -> (tok0, tok1, tok2, n_keys, n_pub, s0, s1, s2) at S1; tok2: bucket -> (tok0, tok1, tok2) at S2;
    dst: bucket -> (n_docs, s0, s1, s2) in the PIT view. tok* are chunk sums of per-key token hashes (identity only, no ordering is
    used): equal at S1 and S2 <=> (up to hash collision) no key of the bucket changed its token inside the bracket."""
    verified, changed, mismatch = set(), set(), set()
    for b in set(src1) | set(tok2) | set(dst):
        t1 = tuple(src1[b][0:3]) if b in src1 else None
        t2 = tuple(tok2[b]) if b in tok2 else None
        if t1 != t2:
            changed.add(b); continue
        want = tuple(src1[b][4:8]) if b in src1 else (0, 0, 0, 0)
        have = tuple(dst.get(b, (0, 0, 0, 0)))
        (verified if want == have else mismatch).add(b)
    return verified, changed, mismatch


def es_ids_in_buckets(client, pit, buckets, size=5000):
    out, after = set(), None
    bl = sorted(buckets)
    while True:
        kw = dict(size=size, pit={"id": pit, "keep_alive": "15m"}, sort=[{"_shard_doc": "asc"}], source=False, track_total_hits=False,
                  query={"terms": {"bk": bl}})
        if after is not None:
            kw["search_after"] = after
        hits = client.search(**kw)["hits"]["hits"]
        if not hits:
            return out
        out |= {int(h["_id"]) for h in hits}
        after = hits[-1]["sort"]


def bucket_cycle(session, client, index=C.INDEX, stored=False):
    """One bucketed verification cycle: bucket-level bracket round, then key-level bracket round restricted to the keys of the
    buckets that were not verified. Verified buckets verify all their keys (up to the digest collision probability). Returns the
    cycle summary (shaped like a 'full' round) and the drill-down RoundResult (or None)."""
    t0 = time.time()
    c1, c2 = C.pg(False), C.pg(False)
    pit = None
    try:
        begin_snapshot(c1); t_s1 = time.time()
        client.indices.refresh(index=index); t_ref = time.time()
        pit = open_pit(client, index); t_pit = time.time()
        begin_snapshot(c2); t_s2 = time.time()
        r0 = time.time()
        src1 = {row[0]: tuple(int(x) for x in row[1:]) for row in c1.execute(STORED_SRC_SQL if stored else BUCKET_SRC_SQL).fetchall()}
        tok2 = {row[0]: tuple(int(x) for x in row[1:]) for row in c2.execute(STORED_TOK_SQL if stored else BUCKET_TOK_SQL).fetchall()}
        dst = es_bucket_aggs(client, pit)
        verified, changed, mismatch = classify_buckets(src1, tok2, dst)
        bad = changed | mismatch
        src_ids = set()
        if bad:
            src_ids = {row[0] for row in c1.execute(
                f"SELECT id FROM docs WHERE id %% {C.BK} = ANY(%s) UNION SELECT id FROM tomb WHERE id %% {C.BK} = ANY(%s)",
                (sorted(bad), sorted(bad))).fetchall()}
            src_ids |= es_ids_in_buckets(client, pit, bad)
        read_s = time.time() - r0
    finally:
        for c in (c1, c2):
            try: c.rollback(); c.close()
            except Exception: pass
        if pit is not None:
            try: client.close_point_in_time(id=pit)
            except Exception: pass
    n_total = sum(v[3] for v in src1.values())
    n_ver_keys = sum(src1[b][3] for b in verified if b in src1)
    # suspects / unresolved keys that sit in verified buckets are verified now
    carry = {k for k in (session.pending() | set(session.divergent)) if (k % C.BK) in verified}
    pseudo = RoundResult("bucket"); pseudo.t_s1, pseudo.t_pit, pseudo.verified_ids = t_s1, t_pit, carry
    session.ingest(pseudo); session.rounds.pop()
    session.verified_buckets_log = getattr(session, "verified_buckets_log", [])
    session.verified_buckets_log.append((t_pit, frozenset(verified)))
    r1 = None
    if src_ids:
        r1 = bracket_round(client, src_ids, index); session.ingest(r1)
    summ = {"kind": "full", "t_s1": t_s1, "universe": n_total, "verified": n_ver_keys + (len(r1.verified_ids) if r1 else 0),
            "changed": len(r1.changed) if r1 else 0, "mismatch": len(r1.mismatch) if r1 else 0, "mismatch_types": {},
            "bracket_s": round(t_s2 - t_s1, 4), "read_s": round(read_s, 3), "total_s": round(time.time() - t0, 3),
            "buckets": C.BK, "buckets_verified": len(verified), "buckets_changed": len(changed), "buckets_mismatch": len(mismatch),
            "drill_keys": len(src_ids)}
    return summ, r1


# ----------------------------------------------------------------------------- sampled certificate (cost independent of N)
def cp_upper(k, n, delta):
    """One-sided Clopper-Pearson upper confidence bound (level 1-delta) on a Bernoulli rate after k 'bad' out of n."""
    from scipy.stats import beta
    return 1.0 if k >= n else float(beta.ppf(1 - delta, k + 1, n - k))


def cp_lower(k, n, delta):
    from scipy.stats import beta
    return 0.0 if k <= 0 else float(beta.ppf(delta, k, n - k + 1))


def sample_dest_ids(client, n_target, index=C.INDEX, seed=0):
    """Bernoulli sample of the searchable documents (each doc kept independently with prob p = n_target / N_dest) using
    function_score random_score + min_score; returns (ids, N_dest). Size is random (~n_target); given the size the sample is uniform.
    Limited to the 10,000-hit result window."""
    n_dest = client.count(index=index)["count"]
    p = min(1.0, n_target / max(1, n_dest))
    q = {"function_score": {"query": {"match_all": {}}, "random_score": {"seed": int(seed), "field": "_seq_no"},
                            "boost_mode": "replace"}}
    resp = client.search(index=index, query=q, min_score=1.0 - p if p < 1.0 else 0.0, size=min(10000, max(1, int(p * n_dest * 1.5) + 50)),
                         source=False, track_total_hits=True)
    ids = [int(h["_id"]) for h in resp["hits"]["hits"]]
    return ids, n_dest


def sampled_certificate(client, n, delta=0.01, grace_s=3.0, seed=0, index=C.INDEX, canary=None, slack_s=1.0, frame="src", ids=None):
    """PAC-style certificate on the share of keys whose searchable state differs from the source, from n uniformly sampled keys.
    Population = keys present in the source (docs) or deleted (tomb) when the sample is drawn; keys inserted later and destination-only
    keys that never existed in the source are OUT of scope (the latter need a destination-side sample).
    Each sampled key gets the sound bracket verdict: VERIFIED (proved equal), DIVERGENT (same token mismatching in two rounds >= grace
    apart, relative to the lag contract) or INCONCLUSIVE (still changing / not yet confirmed). Divergent keys are a subset of
    DIVERGENT u INCONCLUSIVE, so with probability >= 1-delta over the sampling: divergent_share <= CP_upper(d + u, n, delta).
    Cost depends on n, not on the population size; `first_round_unverified` is what a single un-bracketed compare would have to count."""
    t0 = time.time()
    if ids is not None:                       # caller supplies the (already uniformly drawn) keys, e.g. a prefix of a random permutation
        pop = None
    elif frame == "dst":                      # destination-side frame: searchable documents (covers index-only orphans / stale extras)
        ids, pop = sample_dest_ids(client, n, index, seed)
    else:                                     # source-side frame: keys present or deleted (tombstoned) at draw time
        c = C.pg(False)
        c.execute("SELECT setseed(%s)", ((seed % 1000003) / 1000003.0,))
        ids = [r[0] for r in c.execute("SELECT id FROM (SELECT id FROM docs UNION SELECT id FROM tomb) u ORDER BY random() LIMIT %s", (n,)).fetchall()]
        pop = c.execute("SELECT (SELECT count(*) FROM docs) + (SELECT count(*) FROM tomb)").fetchone()[0]
        c.rollback(); c.close()
    sess = BracketSession(client, grace_s, index, canary=canary)
    sub = set(ids)
    r = bracket_round(client, sub, index); sess.ingest(r)
    first_unverified = len(sub) - len(r.verified_ids)
    deadline = r.t_s1 + grace_s + slack_s
    while sess.pending() - set(sess.divergent) and time.time() < deadline:
        sess.run_rechecks(max_rounds=1, pause_s=0.25)
    div = set(sess.divergent) & sub
    inc = (sess.pending() - div) & sub
    ver = len(sub) - len(div) - len(inc)
    k = len(div) + len(inc)
    by_type = {}
    for k_ in div:
        t_ = sess.divergent[k_]["type"]; by_type[t_] = by_type.get(t_, 0) + 1
    extra_bad = by_type.get("extra", 0) + sum(1 for k_ in inc if sess.suspect.get(k_, (None, None, None))[2] in ("extra", None))
    return {"kind": "pac" if frame == "src" else "pac_dst", "t_start": t0, "t_s1": r.t_s1, "n": len(sub), "population": pop, "delta": delta,
            "verified": ver, "divergent_by_type": by_type, "extra_or_unknown_bad": extra_bad,
            "divergent": len(div), "inconclusive": len(inc), "first_round_unverified": first_unverified,
            "ucb_bad": cp_upper(k, len(sub), delta), "ucb_naive": cp_upper(first_unverified, len(sub), delta),
            "lcb_divergent": cp_lower(len(div), len(sub), delta), "total_s": round(time.time() - t0, 3), "seed": seed}


def sequential_certificate(client, eps, delta=0.01, batch=500, max_n=20000, grace_s=3.0, seed=0, index=C.INDEX, canary=None):
    """Sequential decision 'is the share of divergent keys <= eps?'. Keys are processed in batches taken from ONE random permutation
    (every prefix is a uniform sample without replacement). After batch j (cumulative n_j keys, b_j not-provably-equal, d_j DIVERGENT)
    both one-sided Clopper-Pearson bounds are evaluated at level delta_j = delta / (2 j (j+1)); the sum over j and over the two sides is
    <= delta, so by a union bound all statements below hold simultaneously with probability >= 1 - delta, which makes them valid under
    the data-dependent stopping rule:
        CERTIFIED  when UCB(b_j) <= eps      (divergent share <= eps; needs no lag contract, INCONCLUSIVE counts as bad)
        VIOLATED   when LCB(d_j) >  eps      (divergent share > eps;  relies on the lag contract through DIVERGENT)
        UNDECIDED  at max_n.
    Price of anytime validity: a clean index needs about 2x the keys of a fixed-n design that knew eps in advance; the gain is that a
    dirty index is declared VIOLATED after a few hundred keys. `first_divergent_n` records when the first confirmed defect appeared."""
    t0 = time.time()
    c = C.pg(False)
    c.execute("SELECT setseed(%s)", ((seed % 1000003) / 1000003.0,))
    ids = [r[0] for r in c.execute("SELECT id FROM (SELECT id FROM docs UNION SELECT id FROM tomb) u ORDER BY random() LIMIT %s", (max_n,)).fetchall()]
    c.rollback(); c.close()
    n_cum = b_cum = d_cum = 0
    steps, first_div_n = [], None
    outcome = "UNDECIDED"
    for j, off in enumerate(range(0, len(ids), batch), start=1):
        chunk = ids[off:off + batch]
        cert = sampled_certificate(client, len(chunk), delta, grace_s, seed=seed, index=index, canary=canary, ids=chunk)
        n_cum += cert["n"]; b_cum += cert["divergent"] + cert["inconclusive"]; d_cum += cert["divergent"]
        if d_cum and first_div_n is None:
            first_div_n = n_cum
        dj = delta / (2 * j * (j + 1))
        u, lo = cp_upper(b_cum, n_cum, dj), cp_lower(d_cum, n_cum, dj)
        steps.append({"j": j, "n": n_cum, "bad": b_cum, "divergent": d_cum, "ucb": u, "lcb_div": lo, "t": round(time.time() - t0, 3)})
        if u <= eps:
            outcome = "CERTIFIED"; break
        if lo > eps:
            outcome = "VIOLATED"; break
    return {"kind": "seq_cert", "t_start": t0, "t_s1": t0, "eps": eps, "delta": delta, "batch": batch, "outcome": outcome,
            "n_used": n_cum, "bad": b_cum, "divergent": d_cum, "first_divergent_n": first_div_n,
            "ucb_final": steps[-1]["ucb"] if steps else 1.0, "steps": steps, "total_s": round(time.time() - t0, 3), "seed": seed}


# ----------------------------------------------------------------------------- canary (lag evidence)
CANARY_BASE = 9_000_000_000


class Canary(threading.Thread):
    """End-to-end lag probe that is independent of the pipeline's own bookkeeping: it writes a few dedicated rows in the
    source (ordinary UPDATEs) and watches for each new value to become SEARCHABLE in the index. lag(t) = age of the oldest
    canary write not yet searchable (0 if none). Used only to decide whether a persistent mismatch may be reported as
    DIVERGENT (the lag contract is then measured, not assumed). Assumption A_canary: the canary's path is not selectively
    faster than that of the keys under test (it shares the queue); violated by key-selective lag. It is evidence, not proof."""

    def __init__(self, client, index=C.INDEX, n=8, period_s=0.25, restrict_workers=None, nworkers=4):
        super().__init__(daemon=True, name="canary")
        self.client, self.index, self.n, self.period = client, index, n, period_s
        if restrict_workers is None:
            self.ids = [CANARY_BASE + i for i in range(n)]
        else:        # test only: route canaries to the given pipeline workers (id % nworkers), to violate or satisfy A_canary on purpose
            self.ids = [CANARY_BASE + j for j in range(10 * n) if (CANARY_BASE + j) % nworkers in restrict_workers][:n]
        self.stop_ev = threading.Event()
        self.pending = {}                 # id -> list[(nonce, t_commit)] unobserved writes, oldest first
        self.log = []                     # (t, lag_s) samples
        self.errors = []
        self._seq = 0

    def seed(self, timeout=20.0):
        c = C.pg()
        for i in self.ids:
            c.execute("INSERT INTO docs (id,title,body,status,version) VALUES (%s,%s,%s,'PUBLISHED',1) "
                      "ON CONFLICT (id) DO UPDATE SET title=EXCLUDED.title", (i, f"canary-{i}-0", "canary"))
            self.pending[i] = [(f"canary-{i}-0", time.time())]
        c.close()
        t0 = time.time()
        while self.pending and time.time() - t0 < timeout:
            self._observe(); time.sleep(0.2)
        return not self.pending

    def _observe(self):
        try:
            hits = self.client.search(index=self.index, size=self.n, query={"ids": {"values": [str(i) for i in self.ids]}},
                                      source_includes=["title"], request_timeout=5)["hits"]["hits"]
        except Exception as ex:
            self.errors.append(f"{type(ex).__name__}: {ex}"[:200]); return
        seen = {int(h["_id"]): h["_source"].get("title") for h in hits}
        for i, lst in list(self.pending.items()):
            cur = seen.get(i)
            for j, (nonce, _t) in enumerate(lst):
                if cur == nonce:                  # this write (and every older one) is searchable; newer ones are still pending
                    del lst[:j + 1]
                    break
            if not lst:
                del self.pending[i]
        now = time.time()
        # lag = age of the OLDEST write not yet searchable. Re-writing a canary must not reset its age (an earlier version of this
        # code overwrote the timestamp, which capped the measured lag at the rewrite period and hid stalls longer than that).
        lag = max((now - lst[0][1] for lst in self.pending.values() if lst), default=0.0)
        self.log.append((now, lag))

    def run(self):
        c = C.pg()
        try:
            while not self.stop_ev.is_set():
                i = self.ids[self._seq % self.n]; self._seq += 1
                nonce = f"canary-{i}-{self._seq}"
                try:
                    c.execute("UPDATE docs SET title=%s, version=version+1 WHERE id=%s", (nonce, i))
                    self.pending.setdefault(i, []).append((nonce, time.time()))
                except Exception as ex:
                    self.errors.append(f"{type(ex).__name__}: {ex}"[:200])
                self._observe()
                self.stop_ev.wait(self.period)
        finally:
            try: c.close()
            except Exception: pass

    quiesced = False

    def max_lag(self, t0, t1):
        if self.quiesced:                      # writers stopped and the pipeline drained and was confirmed idle
            return 0.0
        v = [l for t, l in self.log if t0 <= t <= t1]
        return max(v) if v else float("inf")      # no evidence -> treat as unhealthy (conservative)

    def stop(self):
        self.stop_ev.set()



class AgeLagSession(BracketSession):
    """Bracket session with a per-key age-versus-lag rule for DIVERGENT (method `bracket_agelag`).

    A key whose token is stable across S1 and S2 but whose index copy mismatches is explained by pipeline lag if its last
    source commit is younger than the lag the pipeline showed since that commit. The lag is measured end to end on dedicated
    canary rows (Canary). If the commit is older than that lag plus `slack_s`, the change should be searchable by now, and
    the key is reported DIVERGENT in the first round that sees it, without waiting for a second round. Keys without a
    usable commit time fall back to the two-round rule of BracketSession (with the same canary gate). The rule rests on
    A_canary (the canary path is not selectively faster than the key's path) and on a pipeline that applies in arrival
    order per partition; `slack_s` covers one refresh interval plus apply jitter. VERIFIED is unaffected."""

    def __init__(self, client, canary, grace_s=3.0, slack_s=2.0, index=C.INDEX):
        super().__init__(client, grace_s=grace_s, index=index, canary=canary)
        self.slack_s = slack_s
        self.age_rule_flags = 0

    def _commit_ages(self, ids):
        """Seconds since the last commit that wrote each key (docs row, else tombstone), by PostgreSQL's own clock."""
        if not ids:
            return {}
        c = C.pg()
        try:
            q = "SELECT id, EXTRACT(EPOCH FROM clock_timestamp() - pg_xact_commit_timestamp(xmin)) FROM {} WHERE id = ANY(%s)"
            ages = {i: float(a) for i, a in c.execute(q.format("docs"), (sorted(ids),)).fetchall() if a is not None}
            rest = sorted(set(ids) - set(ages))
            if rest:
                ages.update({i: float(a) for i, a in c.execute(q.format("tomb"), (rest,)).fetchall() if a is not None})
            return ages
        finally:
            c.close()

    def ingest(self, r):
        super().ingest(r)
        cand = [k for k in r.mismatch if k not in self.divergent]
        if not cand:
            return
        ages = self._commit_ages(cand)
        now = time.time()
        for k in cand:
            a = ages.get(k)
            if a is None:
                continue
            w = now - a                                  # host-clock time of the key's last commit (duration based)
            if r.t_pit - w <= self.slack_s:
                continue
            if r.t_pit - w > self.canary.max_lag(w, r.t_pit) + self.slack_s:
                typ, tok = r.mismatch[k]
                self.divergent[k] = {"type": typ, "token": tok, "first_seen": r.t_s1, "flagged_at": r.t_pit, "rule": "age"}
                self.lag_blocked.discard(k)
                self.age_rule_flags += 1
                if k not in self._ever_flagged:
                    self._ever_flagged.add(k); self.divergent_events.append((r.t_pit, k, typ))

# ----------------------------------------------------------------------------- baselines
def _expected_from_src(rows):
    return {i: d for i, (g, d) in rows.items() if d is not None}


def naive_live(client, index=C.INDEX):
    """Snapshot the source, then refresh+scan the destination. Any mismatch is reported as divergence."""
    t0 = time.time()
    c = C.pg(False)
    begin_snapshot(c)
    src, tomb = read_source_full(c); c.rollback(); c.close()
    client.indices.refresh(index=index)
    pit = open_pit(client, index); view = scan_pit(client, pit); client.close_point_in_time(id=pit)
    want = _expected_from_src(src)
    bad = {k for k in set(want) | set(view) if want.get(k) != view.get(k)}
    return {"kind": "naive_live", "flagged": bad, "checked": len(set(want) | set(view)),
            "total_s": round(time.time() - t0, 3), "t_start": t0}


def tolerance_window(client, window_s=2.0, retries=2, index=C.INDEX):
    """naive compare, then re-read ONLY mismatching keys after `window_s`, `retries` times (DMS/Ghostferry-style).
    Re-reads are un-bracketed (that is what the heuristic does)."""
    t0 = time.time()
    r = naive_live(client, index)
    sus = set(r["flagged"])
    for _ in range(retries):
        if not sus: break
        time.sleep(window_s)
        c = C.pg(False); begin_snapshot(c)
        rows, tomb = read_source_subset(c, sorted(sus), True); c.rollback(); c.close()
        client.indices.refresh(index=index)
        pit = open_pit(client, index); view = scan_pit(client, pit, ids=sorted(sus)); client.close_point_in_time(id=pit)
        want = {i: d for i, (g, d) in rows.items() if d is not None}
        sus = {k for k in sus if want.get(k) != view.get(k)}
    return {"kind": f"tolerance_w{window_s}_r{retries}", "flagged": sus, "checked": r["checked"],
            "total_s": round(time.time() - t0, 3), "t_start": t0}


def sampling(client, n=5000, seed=0, index=C.INDEX):
    """Random sample of source keys compared on the searchable view. A MONITORING strategy, not verification."""
    t0 = time.time()
    c = C.pg(False); begin_snapshot(c)
    ids = [r[0] for r in c.execute(f"SELECT id FROM docs ORDER BY random() LIMIT {n}").fetchall()]
    rows, tomb = read_source_subset(c, ids, True); c.rollback(); c.close()
    client.indices.refresh(index=index)
    pit = open_pit(client, index); view = scan_pit(client, pit, ids=ids); client.close_point_in_time(id=pit)
    want = {i: d for i, (g, d) in rows.items() if d is not None}
    bad = {k for k in ids if want.get(k) != view.get(k)}
    return {"kind": f"sample_{n}", "flagged": bad, "checked": len(ids), "total_s": round(time.time() - t0, 3),
            "t_start": t0}


def ledger_restricted(client, index=C.INDEX):
    """The earlier proposal, implemented as described: source snapshot S, the pipeline's applied-ledger, then a PIT
    opened afterwards, no explicit refresh before it. Compares only keys whose CURRENT source token (id,gen) has
    an acked ledger row; skips the rest as 'pending/ahead' and counts them as fine. Extra ES keys are flagged."""
    t0 = time.time()
    c = C.pg(False); begin_snapshot(c)
    src, tomb = read_source_full(c)
    acked = {(i, g) for i, g in c.execute("SELECT id, gen FROM ledger WHERE ok").fetchall()}
    c.rollback(); c.close()
    pit = open_pit(client, index); view = scan_pit(client, pit); client.close_point_in_time(id=pit)
    flagged, skipped = set(), 0
    for k, (g, d) in src.items():
        if (k, g) not in acked:
            skipped += 1; continue
        if d != view.get(k):
            flagged.add(k)
    for k in set(view) - set(src):
        flagged.add(k)
    return {"kind": "ledger_restricted", "flagged": flagged, "checked": len(src) - skipped, "skipped_as_pending": skipped,
            "total_s": round(time.time() - t0, 3), "t_start": t0}


def fence_align(client, pipe, index=C.INDEX, timeout=300.0):
    """Correctly implemented snapshot alignment baseline (PostgreSQL adaptation of a stop-position design).
       hold new intake -> let pre-hold backlog apply -> S = REPEATABLE READ snapshot -> transactional logical
       message M committed after S -> wait until the pipeline has READ M -> apply exactly the held transactions
       visible in S (pg_visible_in_snapshot semantics on the Begin xid) -> hold the rest -> wait idle -> refresh
       -> PIT -> resume. dest searchable view == F(S) iff no defect. Source writes continue throughout."""
    r = {"kind": "fence_align", "t_start": time.time()}
    pipe.hold(); t_hold = time.time()
    ok = pipe.wait_idle(timeout)
    c = C.pg(False)
    snap_txt = begin_snapshot(c); t_s = time.time()
    nonce = uuid.uuid4().hex
    c2 = C.pg(); c2.execute("SELECT pg_logical_emit_message(true, 'verify', %s)", (nonce,)); c2.close()
    m = pipe.wait_marker(nonce, timeout)
    n_rel, n_held = pipe.release_visible(parse_snapshot(snap_txt))
    ok = ok and m is not None and pipe.wait_idle(timeout)
    t_idle = time.time()
    if not ok:
        r["debug_state_at_timeout"] = pipe.debug_state()
    client.indices.refresh(index=index)
    pit = open_pit(client, index); t_pit = time.time()
    pipe.resume(); t_resume = time.time()
    src, tomb = read_source_full(c); c.rollback(); c.close()
    view = scan_pit(client, pit); client.close_point_in_time(id=pit)
    want = _expected_from_src(src)
    bad = {k for k in set(want) | set(view) if want.get(k) != view.get(k)}
    mt = {}
    for k in bad:
        typ = "missing" if k not in view else ("extra" if k not in want else "stale")
        mt[typ] = mt.get(typ, 0) + 1
    detail = {k: ("missing" if k not in view else ("extra" if k not in want else "stale")) for k in bad}
    if not ok:       # alignment failed (timeout): the comparison is NOT a comparison at S -> INCONCLUSIVE, report nothing as defective
        r["inconclusive"] = True
        r["unaligned_mismatches"] = len(bad); bad = set(); mt = {}; detail = {}
    r.update(flagged=bad, checked=len(set(want) | set(view)), mismatch_types=mt, aligned=bool(ok),
             detail=detail,
             hold_s=round(t_resume - t_hold, 4), to_snapshot_s=round(t_s - t_hold, 4),
             to_idle_s=round(t_idle - t_hold, 4), released_visible=n_rel, held_after_release=n_held,
             total_s=round(time.time() - r["t_start"], 3))
    return r


def fence_freeze(client, wl, pipe, index=C.INDEX, timeout=120.0):
    """Global-cut baseline that needs NO pipeline support (works for a stock pipeline): freeze the source writers, wait until a
    marker row written after the freeze is SEARCHABLE (single ordered stream => earlier events applied), refresh, open the PIT,
    snapshot the source, thaw. Cost = application writes are stalled for the whole window (`hold_s`). It is the 'freeze source
    writes' instance of the ordering condition; it requires control over the writers, which a verifier usually lacks."""
    r = {"kind": "fence_freeze", "t_start": time.time()}
    ok = wl.freeze(); t_f = time.time()
    m = pipe.wait_marker(f"fz-{time.time()}", timeout)
    client.indices.refresh(index=index)
    pit = open_pit(client, index); t_pit = time.time()
    c = C.pg(False); begin_snapshot(c)
    wl.thaw(); t_th = time.time()
    pipe.hold_log.append({"duration_s": t_th - t_f, "held_events": 0, "kind": "write_freeze"})
    src, tomb = read_source_full(c); c.rollback(); c.close()
    view = scan_pit(client, pit); client.close_point_in_time(id=pit)
    want = _expected_from_src(src)
    bad = {k for k in set(want) | set(view) if want.get(k) != view.get(k)}
    mt = {}
    for k in bad:
        typ = "missing" if k not in view else ("extra" if k not in want else "stale")
        mt[typ] = mt.get(typ, 0) + 1
    r.update(flagged=bad, checked=len(set(want) | set(view)), mismatch_types=mt, aligned=bool(ok and m is not None),
             detail={k: ("missing" if k not in view else ("extra" if k not in want else "stale")) for k in bad},
             hold_s=round(t_th - t_f, 4), total_s=round(time.time() - r["t_start"], 3))
    return r


def quiescent_exact(client, index=C.INDEX):
    """Final-state comparison after writers stopped and the pipeline drained. Establishes the FINAL state only."""
    t0 = time.time()
    c = C.pg(False); begin_snapshot(c)
    src, tomb = read_source_full(c); c.rollback(); c.close()
    client.indices.refresh(index=index)
    pit = open_pit(client, index); view = scan_pit(client, pit); client.close_point_in_time(id=pit)
    want = _expected_from_src(src)
    detail = {}
    for k in set(want) | set(view):
        if want.get(k) != view.get(k):
            detail[k] = "missing" if k not in view else ("extra" if k not in want else "stale")
    return {"kind": "quiescent_exact", "flagged": set(detail), "detail": detail,
            "checked": len(set(want) | set(view)), "total_s": round(time.time() - t0, 3), "t_start": t0}
