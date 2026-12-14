"""Randomised model of a JOIN-DERIVED search document and its verifier (no database, no stack load).

SCOPE / HONESTY NOTE
  This is a randomised (Monte-Carlo) check of the verdict logic of the "admissible-history" verifier for
  documents D(id) = f(item row, category row it references). It is NOT a proof and NOT evidence about real
  pipelines: the pipeline variants below are *generators of anomalies with known ground truth*. Its purpose is
  (1) to test that the verdict rules are sound against ground truth over millions of random histories, and
  (2) to show which anomalies each verifier can/cannot distinguish. Real-stack numbers come from the experiment
  family `join`.

Source model
  items: id -> (cid, title) | None ;  cats: cid -> name.   Every write bumps a per-row version token (identity only).
  A commit is a set of ops applied atomically at one instant; commit instants are totally ordered.
  Projection f(item, cats) = (title, cats[cid]) or None if the item is absent.

History ("slot") assumption
  The verifier owns a logical-decoding-like log of ALL commits since the start, in commit order. Therefore the set
  H(t) = { f(state_j)(id) : j <= commits before t } of projection values the key ever had is known.

Verdicts for key k from one round (S1 at a, ES read at r in (a,b), S2 at b)
  VERIFIED               tokens of {item k, referenced cat} equal at S1 and S2 and doc == f(state)  (exact)
  MISMATCH_QUIESCENT     tokens equal, doc != f(state)          -> DIVERGENT only after a second round >= grace later
  WINDOW_CONSISTENT      tokens changed, doc == f(state at some instant in [a,b]) (weaker: regular-register semantics)
  UNEXPLAINED            doc not in H(b): the doc is the projection of NO state the source ever had (fractured doc,
                         lost insert, corrupt content). Sound WITHOUT any lag contract, because a doc present at r
                         can only come from a state that existed before r.
  UNRESOLVED             everything else (changed, doc equals an older state)

Pipeline variants (anomaly generators)
  ordered      one FIFO stream, constant lag                      -> docs are always f(some prefix state): never fractured
  skew         per-table streams with independent lags           -> docs may mix item/cat versions that never coexisted
  fanout_drop  ordered, but each parent-triggered child update is dropped w.p. p   -> permanent staleness (history-explained)
  enrich       item events enriched with the CURRENT source category at arrival time (reselect-style time travel)
"""
from __future__ import annotations

import bisect
import random
from collections import Counter

HALF = {}              # id(states) -> per-commit half-transaction states (row-change granularity)
ROW_LEVEL = [False]    # declared atomicity contract: False = whole transactions, True = row-change prefixes
IDS = (0, 1, 2, 3)
CIDS = (0, 1)


# ----------------------------------------------------------------------------------------------- source history
def gen_history(rng: random.Random, T: int = 30, horizon: float = 100.0):
    """Returns (times, ops_per_commit, states, vers) where states[j] is the source state after commit j
    (states[0] initial), vers[j] a dict of per-row version counters after commit j."""
    items = {i: (rng.choice(CIDS), f"t{i}.0") for i in IDS}
    cats = {c: f"n{c}.0" for c in CIDS}
    iv = {i: 0 for i in IDS}
    cv = {c: 0 for c in CIDS}
    states = [(dict(items), dict(cats))]
    vers = [(dict(iv), dict(cv))]
    times = sorted(rng.uniform(1.0, horizon) for _ in range(T))
    commits = []
    mids = []          # per commit: projection-relevant intermediate states (after op 1 of a 2-op commit)
    n = 0
    for t in times:
        n += 1
        kind = rng.choices(["item", "cat", "move", "both", "del", "ins"], [4, 3, 1, 2, 1, 1])[0]
        ops = []
        i = rng.choice(IDS)
        c = rng.choice(CIDS)
        if kind == "item" and items[i] is not None:
            ops.append(("item", i, (items[i][0], f"t{i}.{n}")))
        elif kind == "cat":
            ops.append(("cat", c, f"n{c}.{n}"))
        elif kind == "move" and items[i] is not None:
            ops.append(("item", i, (1 - items[i][0], items[i][1])))
        elif kind == "both" and items[i] is not None:
            ops.append(("item", i, (items[i][0], f"t{i}.{n}")))
            cc = items[i][0]
            ops.append(("cat", cc, f"n{cc}.{n}"))
        elif kind == "del" and items[i] is not None:
            ops.append(("item", i, None))
        elif kind == "ins" and items[i] is None:
            ops.append(("item", i, (c, f"t{i}.{n}")))
        if not ops:
            ops.append(("cat", c, f"n{c}.{n}"))
        mid = []
        for k_op, op in enumerate(ops):
            if op[0] == "item":
                items[op[1]] = op[2]
                iv[op[1]] += 1
            else:
                cats[op[1]] = op[2]
                cv[op[1]] += 1
            if k_op < len(ops) - 1:
                mid.append((dict(items), dict(cats)))
        mids.append(mid)
        commits.append((t, ops))
        states.append((dict(items), dict(cats)))
        vers.append((dict(iv), dict(cv)))
    HALF[id(states)] = mids
    return times, commits, states, vers


def project(state, i):
    items, cats = state
    r = items.get(i)
    return None if r is None else (r[1], cats[r[0]])


def state_index(times, t):
    return bisect.bisect_right(times, t)          # number of commits with time <= t


# ----------------------------------------------------------------------------------------------- pipeline variants
def run_pipeline(rng, hist, variant, lag_i, lag_c, p_drop=0.0, eps=1e-6):
    times, commits, states, vers = hist
    items0, cats0 = states[0]
    # events with arrival times; FIFO per stream
    ev = []                                   # (arrival, seq, kind, key, payload)
    last = {"item": -1.0, "cat": -1.0, "all": -1.0}
    for j, (t, ops) in enumerate(commits):
        for op in ops:
            stream = "all" if variant in ("ordered", "fanout_drop") else op[0]
            lag = lag_i if (stream in ("item", "all")) else lag_c
            if variant in ("ordered", "fanout_drop"):
                lag = lag_i
            a = max(t + lag, last[stream] + eps)
            last[stream] = a
            ev.append((a, j, op))
    ev.sort(key=lambda x: (x[0], x[1]))
    bi = dict(items0)
    bc = dict(cats0)
    es = {i: [(-1.0, project(states[0], i))] for i in IDS}

    def emit(t, i, row, cats):
        doc = None if row is None else (row[1], cats[row[0]])
        es[i].append((t, doc))

    for a, j, op in ev:
        if op[0] == "item":
            _, i, row = op
            bi[i] = row
            if variant == "enrich":
                cur = states[state_index(times, a)][1]      # CURRENT source categories at arrival (time travel)
                emit(a, i, row, cur)
            else:
                emit(a, i, row, bc)
        else:
            _, c, name = op
            bc[c] = name
            for i, row in bi.items():
                if row is not None and row[0] == c:
                    if variant == "fanout_drop" and rng.random() < p_drop:
                        continue
                    emit(a, i, row, bc)
    return es


def es_at(es_i, t):
    ts = [x[0] for x in es_i]
    k = bisect.bisect_right(ts, t) - 1
    return es_i[k][1]


# ----------------------------------------------------------------------------------------------- verifier
def tokens(hist, i, t):
    times, commits, states, vers = hist
    j = state_index(times, t)
    iv, cv = vers[j]
    items, _ = states[j]
    r = items.get(i)
    return (iv[i], None if r is None else cv[r[0]], None if r is None else r[0])


def history_values(hist, i, t):
    times, commits, states, vers = hist
    j = state_index(times, t)
    vals = {project(states[k], i) for k in range(j + 1)}
    if ROW_LEVEL[0]:
        for k in range(j):
            for ms in HALF[id(states)][k]:
                vals.add(project(ms, i))
    return vals


def window_values(hist, i, a, b):
    times, commits, states, vers = hist
    ja, jb = state_index(times, a), state_index(times, b)
    return {project(states[k], i) for k in range(ja, jb + 1)}


def verify_round(hist, es_i, i, a, r, b):
    """One bracket round. Returns verdict string. Uses only: source states at a and b, commits in (a,b] and full
    history -- never the true ES timeline other than the single read at r."""
    times, commits, states, vers = hist
    d = es_at(es_i, r)
    ja, jb = state_index(times, a), state_index(times, b)
    t1, t2 = tokens(hist, i, a), tokens(hist, i, b)
    expect = project(states[jb], i)
    if t1 == t2 and d == expect:
        return "VERIFIED"
    if d not in history_values(hist, i, b):
        return "UNEXPLAINED"           # sound with no lag contract: a doc present at r comes from a state that existed <= r
    if t1 == t2:
        return "MISMATCH_QUIESCENT"    # explained by history (stale) -> DIVERGENT only after a second quiescent round
    if d in window_values(hist, i, a, b):
        return "WINDOW_CONSISTENT"
    return "UNRESOLVED"


def truth(hist, es_i, i, r):
    times, commits, states, vers = hist
    d = es_at(es_i, r)
    cur = project(states[state_index(times, r)], i)
    if d == cur:
        return "fresh"
    if d in history_values(hist, i, r):
        return "stale"
    return "unexplained"


def trial(rng, variant, lag_i, lag_c, p_drop, grace, win, T=30):
    hist = gen_history(rng, T)
    es = run_pipeline(rng, hist, variant, lag_i, lag_c, p_drop)
    out = Counter()
    a1 = rng.uniform(5, 60)
    r1 = a1 + rng.uniform(0, win)
    b1 = a1 + win
    a2 = b1 + grace
    r2 = a2 + rng.uniform(0, win)
    b2 = a2 + win
    for i in IDS:
        v1 = verify_round(hist, es[i], i, a1, r1, b1)
        v2 = verify_round(hist, es[i], i, a2, r2, b2)
        tr1 = truth(hist, es[i], i, r1)
        out[("truth", tr1)] += 1
        out[("verdict", v1, tr1)] += 1
        # soundness invariants (any violation is a bug in the verdict rules)
        if v1 == "VERIFIED":
            assert tr1 == "fresh", ("unsound VERIFIED", variant)
        if v1 == "UNEXPLAINED":
            assert tr1 == "unexplained", ("unsound UNEXPLAINED", variant)
        # NOTE: WINDOW_CONSISTENT may co-occur with truth 'unexplained': the doc was fractured at r but equals the
        # projection of a state that comes into existence later inside the window (ABA content coincidence). Allowed by
        # the verdict's definition (equals the projection at SOME instant in [a,b]); counted in verdict[...] below.
        # naive verifier: compare to the current projection at S2; retry once after grace; flag if both mismatch and
        # the key was not written in between (it only knows 'current value')
        d1 = es_at(es[i], r1)
        e1 = project(hist[2][state_index(hist[0], b1)], i)
        d2 = es_at(es[i], r2)
        e2 = project(hist[2][state_index(hist[0], b2)], i)
        naive_flag = (d1 != e1) and (d2 != e2)
        # two-round FAB divergence: quiescent mismatch in both rounds, tokens equal across the whole span
        fab_div = v1 == "MISMATCH_QUIESCENT" and v2 == "MISMATCH_QUIESCENT" and tokens(hist, i, a1) == tokens(hist, i, b2)
        # ground truth at the second round
        tr2 = truth(hist, es[i], i, r2)
        persistent = es_at(es[i], 10_000.0) == d2          # ES never rewrote the key after r2
        out[("naive_flag", naive_flag, persistent)] += 1
        out[("fab_div", fab_div, persistent)] += 1
        if v1 == "UNEXPLAINED" or v2 == "UNEXPLAINED":
            out[("unexplained_any", True, tr1 == "unexplained" or tr2 == "unexplained")] += 1
        out[("has_unexplained_truth_either", tr1 == "unexplained" or tr2 == "unexplained",
             v1 == "UNEXPLAINED" or v2 == "UNEXPLAINED" or fab_div)] += 1
    return out


def sweep(n=4000, seed=0, win=2.0, grace=4.0):
    rows = []
    rng = random.Random(seed)
    configs = [
        ("ordered lag=1", "ordered", 1.0, 1.0, 0.0),
        ("ordered lag=8 (>grace)", "ordered", 8.0, 8.0, 0.0),
        ("skew 1/6", "skew", 1.0, 6.0, 0.0),
        ("skew 6/1", "skew", 6.0, 1.0, 0.0),
        ("enrich lag=2", "enrich", 2.0, 2.0, 0.0),
        ("fanout_drop p=.3", "fanout_drop", 1.0, 1.0, 0.3),
    ]
    for name, variant, li, lc, p in configs:
        tot = Counter()
        for _ in range(n):
            tot.update(trial(rng, variant, li, lc, p, grace, win))
        rows.append((name, tot))
    return rows


def summarise(rows):
    lines = []
    hdr = ("config", "docs", "fresh%", "stale%", "unexpl%", "FAB-unexpl-recall", "naive-flag", "naive-healed-later", "fab-div", "fab-div-healed-later")
    lines.append(" | ".join(hdr))
    for name, c in rows:
        docs = sum(v for k, v in c.items() if k[0] == "truth")
        fresh = c[("truth", "fresh")]
        stale = c[("truth", "stale")]
        unx = c[("truth", "unexplained")]
        rec_num = c[("has_unexplained_truth_either", True, True)]
        rec_den = rec_num + c[("has_unexplained_truth_either", True, False)]
        nf = sum(v for k, v in c.items() if k[0] == "naive_flag" and k[1])
        nf_false = c[("naive_flag", True, False)]
        fd = sum(v for k, v in c.items() if k[0] == "fab_div" and k[1])
        fd_false = c[("fab_div", True, False)]
        lines.append(" | ".join(map(str, (name, docs, f"{100*fresh/docs:.1f}", f"{100*stale/docs:.1f}", f"{100*unx/docs:.2f}",
                                           f"{rec_num}/{rec_den}", nf, nf_false, fd, fd_false))))
    return "\n".join(lines)


if __name__ == "__main__":
    import sys
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 3000
    for lvl in (False, True):
        ROW_LEVEL[0] = lvl
        print("\n== declared atomicity:", "row-change prefixes" if lvl else "whole transactions")
        print(summarise(sweep(n=n)))
