"""Verifiers for join-derived documents. One verification CYCLE takes three bracketed rounds A, B, C spaced `gap` seconds apart;
all methods are evaluated on the SAME reads (paired comparison), each using only the information it is entitled to:

  naive         round A: any key whose document differs from the source expectation (no tokens, no repeat)
  tol_r2        keys that differ in A and in B (no tokens)                                  (retry/tolerance baseline)
  tol_r3        keys that differ in A, B and C (no tokens)
  bracket_rs    keys that differ in A and B while their READ-SET token (item gen, category id, category gen) is identical at
                S1 and S2 of both rounds: DIVERGENT; sound relative to the lag contract 'a healthy pipeline converges within gap'
  bracket_prog  as bracket_rs, but a stale key is DIVERGENT only if its category shows NO PROGRESS between rounds (no other
                token-stable key of that category was repaired); a category whose stale set is shrinking is INCONCLUSIVE until
                round C confirms stagnation. Needs no lag bound, only that a live fan-out repairs at least one key per gap.
Round protocol: S1 (REPEATABLE READ snapshot) < refresh < PIT open < S2 (second snapshot) < PIT read.
"""
from __future__ import annotations

import time

from . import schema as S
from .. import common as C

CONTENT_F = ("title", "cat_id", "cat_name", "cat_tier")


def read_source(conn):
    """One snapshot: id -> (token, expected content | None).  token = (item gen, cat_id, cat gen) is the key's read-set identity."""
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        rows = conn.execute(S.READ_SQL).fetchall()
    out = {}
    for i, ig, cid, cg, inproj, title, cname, tier in rows:
        out[i] = ((ig, cid, cg), (title, cid, cname, tier) if inproj else None)
    return out


def scan_pit(client, pit, size=10000, marker=None):
    """Scan the whole index through an already-open PIT: id -> (content tuple, stamp_item, stamp_cat)."""
    out, after = {}, None
    while True:
        kw = dict(size=size, pit={"id": pit, "keep_alive": "3m"}, sort=[{"id": "asc"}], query={"match_all": {}},
                  source_includes=list(CONTENT_F) + ["stamp_item", "stamp_cat", "id"], track_total_hits=False)
        if after is not None:
            kw["search_after"] = after
        r = client.search(**kw)
        hits = r["hits"]["hits"]
        if not hits:
            break
        for h in hits:
            s = h["_source"]
            if s["id"] < 0:                       # frontier marker document (id -1): not a projected key
                if marker is not None:
                    marker["done"], marker["f_lsn"] = s["stamp_item"], s["stamp_cat"]
                continue
            out[s["id"]] = ((s["title"], s["cat_id"], s["cat_name"], s["cat_tier"]), s["stamp_item"], s["stamp_cat"])
        after = hits[-1]["sort"]
        pit = r.get("pit_id", pit)
    return out


def read_dest(client):
    pit = client.open_point_in_time(index=S.INDEX, keep_alive="3m")["id"]
    try:
        return scan_pit(client, pit)
    finally:
        try:
            client.close_point_in_time(id=pit)
        except Exception:
            pass


def bracket_round(conn, client):
    """S1 < refresh < PIT open < S2, then the (slow) scan of the frozen PIT view."""
    t0 = time.time()
    s1 = read_source(conn)
    t1 = time.time()
    client.indices.refresh(index=S.INDEX)
    pit = client.open_point_in_time(index=S.INDEX, keep_alive="3m")["id"]
    t_pit = time.time()
    try:
        s2 = read_source(conn)
        dest = scan_pit(client, pit)
    finally:
        try:
            client.close_point_in_time(id=pit)
        except Exception:
            pass
    return {"t_a": t0, "t_s1": t1, "t_pit": t_pit, "t_end": time.time(), "s1": s1, "s2": s2, "dest": dest}


def classify_round(rd):
    """-> dict id -> ('V'|'C'|'M', token, exp, dest_content, stamps) ; V verified (tokens equal, doc == expectation), C changed token,
    M token-stable mismatch (stale, missing, extra, or wrong content). Orphans (document without any source key) are 'M' with token None."""
    s1, s2, dest = rd["s1"], rd["s2"], rd["dest"]
    out = {}
    for i, (tok, exp) in s1.items():
        t2 = s2.get(i)
        d = dest.get(i)
        dc = d[0] if d else None
        if t2 is None or t2[0] != tok:
            out[i] = ("C", tok, exp, dc, d)
        elif dc == exp:
            out[i] = ("V", tok, exp, dc, d)
        else:
            out[i] = ("M", tok, exp, dc, d)
    for i, d in dest.items():
        if i not in s1 and i not in s2:
            out[i] = ("M", None, None, d[0], d)
    return out


def naive_mismatch(rd):
    """Mismatches as a naive comparer sees them: dest vs the S1 expectation, tokens ignored."""
    s1, dest = rd["s1"], rd["dest"]
    bad = {}
    for i, (tok, exp) in s1.items():
        d = dest.get(i)
        dc = d[0] if d else None
        if dc != exp:
            bad[i] = tok
    for i, d in dest.items():
        if i not in s1:
            bad[i] = None
    return bad


def evaluate_cycle(rounds, victims, want_sets=False):
    """rounds = [A, B, C] raw rounds. Returns per-method results with exact scoring against the (private) victim log."""
    cls = [classify_round(r) for r in rounds]
    nm = [naive_mismatch(r) for r in rounds]
    A, B, C_ = cls
    cat_of = lambda c: c[1][1] if c[1] else None

    def stable_bad(c):                         # token-stable mismatches
        return {i for i, v in c.items() if v[0] == "M"}

    bad = [stable_bad(c) for c in cls]
    # bracket_rs: stale in A and B with identical tokens throughout (A.tok == B.tok; both rounds token-stable)
    rs = {i for i in bad[0] & bad[1] if A[i][1] == B[i][1]}
    # progress of category c between rounds X -> Y: some fan-out-stale (see catstale) token-stable key of c in X is verified in Y
    def catstale(v):
        """document is exactly the item's current version but was built from an OLDER category row: pure fan-out staleness"""
        d = v[4]
        return d is not None and v[1] is not None and d[1] == v[1][0] and d[2] != v[1][2]

    def progressed(X, Y):
        prog = set()
        for i, v in X.items():
            if v[0] == "M" and v[1] is not None and catstale(v):
                y = Y.get(i)
                if y is not None and y[0] == "V" and y[1] == v[1]:
                    prog.add(v[1][1])
        return prog
    pAB, pBC = progressed(A, B), progressed(B, C_)
    stuck_ab = {i for i in rs if A[i][1][1] not in pAB}
    prog_div = set(stuck_ab)
    rest = {i for i in rs if i not in stuck_ab}
    rs3 = {i for i in rest if i in bad[2] and C_[i][1] == A[i][1]}
    prog_div |= {i for i in rs3 if A[i][1][1] not in pBC}
    methods = {
        "naive": set(nm[0]),
        "tol_r2": set(nm[0]) & set(nm[1]),
        "tol_r3": set(nm[0]) & set(nm[1]) & set(nm[2]),
        "bracket_rs": rs,
        "bracket_prog": prog_div,
    }
    # exact scoring
    vmap = {}
    for v in victims:
        vmap.setdefault(v["id"], []).append(v)

    def is_real(i, tok):
        if tok is None:
            return False
        for v in vmap.get(i, ()):
            if v["item_gen"] == tok[0] and (v["cat_gen"] is None or v["cat_gen"] == tok[2]):
                return True
        return False

    tA = rounds[0]["t_a"]
    gap = rounds[1]["t_a"] - rounds[0]["t_a"]
    mature = set()
    for i, c in A.items():
        if c[0] == "M" and is_real(i, c[1]):
            vs = [v for v in vmap.get(i, ()) if v["item_gen"] == c[1][0] and (v["cat_gen"] is None or v["cat_gen"] == c[1][2])]
            b, c3 = B.get(i), C_.get(i)
            stable = b is not None and c3 is not None and b[1] == c[1] and c3[1] == c[1]   # a verifier cannot flag a key that is rewritten
            if stable and any(v["t"] <= tA - 2 * gap for v in vs):
                mature.add(i)
    res = {}
    for name, F in methods.items():
        tok = {i: (A[i][1] if i in A else None) for i in F}
        real = {i for i in F if is_real(i, tok.get(i) if tok.get(i) is not None else nm[0].get(i))}
        res[name] = {"flagged": len(F), "real": len(real), "false": len(F) - len(real),
                     "recall": (len(mature & F) / len(mature)) if mature else None, "mature": len(mature),
                     "false_ids": sorted(F - real)[:10]}
    res["_rounds"] = [{"n_src": len(r["s1"]), "n_dest": len(r["dest"]), "seconds": round(r["t_end"] - r["t_a"], 2),
                       "verified": sum(1 for v in c.values() if v[0] == "V"), "changed": sum(1 for v in c.values() if v[0] == "C"),
                       "mismatch": sum(1 for v in c.values() if v[0] == "M")} for r, c in zip(rounds, cls)]
    res["_progress_cats"] = {"AB": len(pAB), "BC": len(pBC)}
    if want_sets:
        res["_mature_set"] = mature
        res["_vmap"] = vmap
    return res


def exact_final(conn, client, ids=False):
    """Quiescent exact comparison: the set of keys whose document differs from the source (ground truth of the final state)."""
    s = read_source(conn)
    d = read_dest(client)
    bad = [i for i, (tok, exp) in s.items() if (d.get(i)[0] if d.get(i) else None) != exp]
    extra = [i for i in d if i not in s]
    return {"ids": bad + extra if ids else None, "n_src": len(s), "n_dest": len(d), "defective": len(bad) + len(extra), "sample": sorted(bad)[:10],
            "stale_stamp": sum(1 for i in bad if i in d), "missing": sum(1 for i in bad if i not in d), "extra": len(extra)}


DRAIN_TOL = 0.05      # fixed before the runs


def evaluate_drain(rounds, victims, want_sets=False):
    """Six rounds A..F. Adds to evaluate_cycle(A,B,C): tol_r6, rs_r6 and the drain-curve verdict (see the drain-curve rule)."""
    assert len(rounds) == 6
    base = evaluate_cycle(rounds[:3], victims, want_sets=True)
    mature, vmap = base.pop("_mature_set"), base.pop("_vmap")
    cls = [classify_round(r) for r in rounds]
    nm = [naive_mismatch(r) for r in rounds]

    def is_real(i, tok):
        if tok is None:
            return False
        for v in vmap.get(i, ()):
            if v["item_gen"] == tok[0] and (v["cat_gen"] is None or v["cat_gen"] == tok[2]):
                return True
        return False

    def score(F, tokmap):
        real = {i for i in F if is_real(i, tokmap.get(i))}
        return {"flagged": len(F), "real": len(real), "false": len(F) - len(real),
                "recall": (len(mature & F) / len(mature)) if mature else None, "mature": len(mature),
                "false_ids": sorted(F - real)[:10]}

    tol6 = set(nm[0])
    for m in nm[1:]:
        tol6 &= set(m)
    tok0 = {i: (cls[0][i][1] if i in cls[0] else None) for i in set(cls[0])}
    # Q: keys with the same token in all six rounds, never class C (orphans, token None, are excluded from Q and handled via M-in-all)
    Q = set(cls[0])
    for c in cls:
        Q = {i for i in Q if i in c and c[i][0] != "C" and c[i][1] == cls[0][i][1]}
    M = [{i for i in Q if cls[k][i][0] == "M"} for k in range(6)]
    n = [len(m) for m in M]
    rs6 = set(M[0])
    for m in M[1:]:
        rs6 &= m
    # orphans (destination-only documents): token None, stale in all rounds -> counted as stuck by rs6/drain
    orph = set(cls[0]) - set(s for s in Q)
    orph_all = {i for i in orph if cls[0][i][1] is None and all(i in c and c[i][1] is None and c[i][0] == "M" for c in cls)}
    rs6 |= orph_all
    if n[5] == 0 and not orph_all:
        verdict, drain = "VERIFIED", set()
    elif n[3] > 0 and abs(n[5] - n[3]) <= DRAIN_TOL * n[3]:
        verdict, drain = "DIVERGENT", (M[3] & M[4] & M[5]) | orph_all
    elif n[3] == 0 and n[5] > 0:
        verdict, drain = "INCONCLUSIVE", set()                  # stale set appeared late: growing
    else:
        verdict, drain = "INCONCLUSIVE", set()
    allt = {i: (cls[0][i][1] if i in cls[0] else None) for i in (tol6 | rs6 | drain)}
    for i in allt:
        if allt[i] is None and i in nm[0] and nm[0][i] is not None:
            allt[i] = nm[0][i]
    base["tol_r6"] = score(tol6, allt)
    base["rs_r6"] = score(rs6, allt)
    base["drain"] = score(drain, allt)
    base["drain"]["verdict"] = verdict
    base["_curve"] = {"n": n, "q": len(Q), "naive": [len(m) for m in nm]}
    if want_sets:
        base["_mature_set"] = mature
    base["_rounds"] = [{"n_src": len(r["s1"]), "n_dest": len(r["dest"]), "seconds": round(r["t_end"] - r["t_a"], 2),
                        "verified": sum(1 for v in c.values() if v[0] == "V"), "changed": sum(1 for v in c.values() if v[0] == "C"),
                        "mismatch": sum(1 for v in c.values() if v[0] == "M")} for r, c in zip(rounds, cls)]
    return base


def evaluate_adaptive(rounds, victims, min_rounds=6):
    """E9b: R rounds (R >= 6). The drain rule of E9 is applied to every prefix of k >= min_rounds rounds; the first prefix that is
    VERIFIED or flat (|n_k - n_{k-2}| <= 5% n_{k-2}) decides. Also reports fixed-horizon baselines at 6 and R rounds."""
    R = len(rounds)
    cls = [classify_round(r) for r in rounds]
    nm = [naive_mismatch(r) for r in rounds]
    base = evaluate_cycle(rounds[:3], victims, want_sets=True)
    mature, vmap = base.pop("_mature_set"), base.pop("_vmap")

    def is_real(i, tok):
        if tok is None:
            return False
        return any(v["item_gen"] == tok[0] and (v["cat_gen"] is None or v["cat_gen"] == tok[2]) for v in vmap.get(i, ()))

    def score(F):
        real = {i for i in F if is_real(i, cls[0][i][1] if i in cls[0] else nm[0].get(i))}
        return {"flagged": len(F), "real": len(real), "false": len(F) - len(real),
                "recall": (len(mature & F) / len(mature)) if mature else None, "mature": len(mature)}

    def stable_sets(k):                  # Q over rounds 0..k-1, per-round stale sets
        Q = set(cls[0])
        for c in cls[:k]:
            Q = {i for i in Q if i in c and c[i][0] != "C" and c[i][1] == cls[0][i][1]}
        return Q, [{i for i in Q if cls[j][i][0] == "M"} for j in range(k)]

    def fixed(k):
        tol = set(nm[0])
        for m in nm[1:k]:
            tol &= set(m)
        Q, M = stable_sets(k)
        rs = set(M[0])
        for m in M[1:]:
            rs &= m
        return {"tol": score(tol), "rs": score(rs)}

    res = {"naive": base["naive"], "tol_r3": base["tol_r3"], "bracket_prog": base["bracket_prog"]}
    f6, fR = fixed(6), fixed(R)
    res.update({"tol_r6": f6["tol"], "rs_r6": f6["rs"], f"tol_r{R}": fR["tol"], f"rs_r{R}": fR["rs"]})
    verdict, flags, stop = "INCONCLUSIVE", set(), R
    curve = None
    for k in range(min_rounds, R + 1):
        Q, M = stable_sets(k)
        n = [len(m) for m in M]
        curve = n
        if n[-1] == 0:
            verdict, flags, stop = "VERIFIED", set(), k
            break
        if n[-3] > 0 and abs(n[-1] - n[-3]) <= DRAIN_TOL * n[-3]:
            verdict, flags, stop = "DIVERGENT", M[-1] & M[-2] & M[-3], k
            break
    d = score(flags)
    d.update({"verdict": verdict, "stop_round": stop, "latency_s": round(rounds[stop - 1]["t_end"] - rounds[0]["t_a"], 1)})
    res["drain_adaptive"] = d
    # E9 six-round rule on the same reads (for pairing)
    Q6, M6 = stable_sets(6)
    n6 = [len(m) for m in M6]
    if n6[5] == 0:
        v6, f = "VERIFIED", set()
    elif n6[3] > 0 and abs(n6[5] - n6[3]) <= DRAIN_TOL * n6[3]:
        v6, f = "DIVERGENT", M6[3] & M6[4] & M6[5]
    else:
        v6, f = "INCONCLUSIVE", set()
    res["drain6"] = dict(score(f), verdict=v6)
    res["_curve"] = {"n_at_stop": curve, "naive": [len(m) for m in nm]}
    return res


CANARY_SQL = ("INSERT INTO jcat(cat_id, name, tier, active) VALUES (0, 'canary', 0, false) "
              "ON CONFLICT (cat_id) DO UPDATE SET name = EXCLUDED.name RETURNING gen")


def frontier_round(conn, client, s1, timeout=45.0, poll=0.5):
    """White-box tier. `s1` is a source snapshot taken BEFORE this call. Writes a canary row (its commit follows every commit
    visible in s1), then waits until the pipeline's published frontier says the canary and everything before it has been
    applied and acked, and the marker is searchable; then opens a PIT, reads a second snapshot s2 and scans.
    Returns None on timeout (verdict INCONCLUSIVE)."""
    t0 = time.time()
    with conn.transaction():
        g = conn.execute(CANARY_SQL).fetchone()[0]
    marker = {}
    while True:
        client.indices.refresh(index=S.INDEX)
        r = client.search(index=S.INDEX, query={"term": {"id": -1}}, size=1)
        hits = r["hits"]["hits"]
        if hits and hits[0]["_source"]["stamp_item"] >= g:
            break
        if time.time() - t0 > timeout:
            return None
        time.sleep(poll)
    pit = client.open_point_in_time(index=S.INDEX, keep_alive="3m")["id"]
    try:
        s2 = read_source(conn)
        dest = scan_pit(client, pit, marker=marker)
    finally:
        try:
            client.close_point_in_time(id=pit)
        except Exception:
            pass
    return {"t_a": t0, "t_s1": t0, "t_end": time.time(), "s1": s1, "s2": s2, "dest": dest, "wait_s": time.time() - t0, "canary": g}


def score_frontier(fr, victims, mature):
    """Verdict of the frontier method for one cycle: every key whose token is identical in s1 and s2 and whose document differs
    from the s1 expectation is DIVERGENT (no grace, no second round)."""
    if fr is None:
        return {"verdict": "INCONCLUSIVE", "flagged": 0, "real": 0, "false": 0, "recall": None, "mature": len(mature), "latency_s": None}
    cl = classify_round(fr)
    F = {i for i, v in cl.items() if v[0] == "M"}
    vmap = {}
    for v in victims:
        vmap.setdefault(v["id"], []).append(v)
    real = {i for i in F if cl[i][1] is not None and any(v["item_gen"] == cl[i][1][0] and (v["cat_gen"] is None or v["cat_gen"] == cl[i][1][2])
                                                        for v in vmap.get(i, ()))}
    return {"verdict": "DIVERGENT" if F else "VERIFIED", "flagged": len(F), "real": len(real), "false": len(F) - len(real),
            "recall": (len(mature & F) / len(mature)) if mature else None, "mature": len(mature), "latency_s": round(fr["wait_s"], 1),
            "false_ids": sorted(F - real)[:10]}


# ------------------------------------------------------------------------------------------------ E13: age-lag rule for joins
def commit_ages(conn, ids):
    """id -> (age of the key's last read-set commit in seconds, by PostgreSQL's clock; measured when the query runs, t_query).
    Read set = the item row and its category row; the age is that of the MORE RECENT of the two commits."""
    out = {}
    ids = sorted(ids)
    for k in range(0, len(ids), 20000):
        rows = conn.execute(
            "SELECT i.id, EXTRACT(EPOCH FROM clock_timestamp() - pg_xact_commit_timestamp(i.xmin)), "
            "EXTRACT(EPOCH FROM clock_timestamp() - pg_xact_commit_timestamp(c.xmin)) "
            "FROM jitem i LEFT JOIN jcat c ON c.cat_id = i.cat_id WHERE i.id = ANY(%s)", (ids[k:k + 20000],)).fetchall()
        for i, ai, ac in rows:
            a = [float(x) for x in (ai, ac) if x is not None]
            if a:
                out[i] = min(a)
    return out


def age_candidates(round_a):
    """Token-stable mismatching keys of a round that have a source key (orphans have no commit age)."""
    return [i for i, v in classify_round(round_a).items() if v[0] == "M" and v[1] is not None]


def age_flags(round_a, ages, t_query, lag_fn, slack_s=2.0):
    """Keys reported DIVERGENT in the first round that sees them: token-stable mismatch, and the last read-set commit is older
    than the lag shown since that commit plus the slack. lag_fn(t0, t1) = largest canary lag in [t0, t1]."""
    t_pit = round_a["t_pit"]
    out = set()
    for i, a in ages.items():
        w = t_query - a
        age = t_pit - w
        if age <= slack_s:
            continue
        if age > lag_fn(w, t_pit) + slack_s:
            out.add(i)
    return out


def score_sets(flag_sets, rounds, victims, mature, vmap, round_a_cls):
    """Score extra flag sets on the cycle's round A with the same rules as evaluate_cycle."""
    def is_real(i, tok):
        if tok is None:
            return False
        for v in vmap.get(i, ()):
            if v["item_gen"] == tok[0] and (v["cat_gen"] is None or v["cat_gen"] == tok[2]):
                return True
        return False
    res = {}
    for name, F in flag_sets.items():
        real = {i for i in F if is_real(i, round_a_cls[i][1] if i in round_a_cls else None)}
        res[name] = {"flagged": len(F), "real": len(real), "false": len(F) - len(real),
                     "recall": (len(mature & F) / len(mature)) if mature else None, "mature": len(mature),
                     "false_ids": sorted(F - real)[:10]}
    return res
