"""Unit tests: pure logic only (no services). Integration behaviour is covered by experiments/."""
import json, sys
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "models")]
from cdcverify.pipeline import visible_in, parse_snapshot, xid8_of
from cdcverify.verifiers import classify
from cdcverify import common as C


def test_xid_visibility_regression_future_xids_not_visible():
    # Regression: xids >= xmax were once mapped to the previous epoch and wrongly treated as visible.
    snap = parse_snapshot("1000:1010:1003,1005")
    for x, exp in [(999, True), (1000, True), (1002, True), (1003, False), (1005, False),
                   (1009, True), (1010, False), (1011, False), (1500, False)]:
        assert visible_in(x, snap) == exp, x


def test_xid_epoch_boundary():
    snap = parse_snapshot(f"{(1 << 32) + 5}:{(1 << 32) + 10}:")
    assert visible_in(0xFFFFFFF0, snap) and visible_in(7, snap) and not visible_in(12, snap)


def test_digest_is_length_prefixed():
    assert C.doc_digest(1, "a|b", "c", "P", 1) != C.doc_digest(1, "a", "b|c", "P", 1)


def mk(src, tomb=None, src2=None, tomb2=None, es=None):
    return classify(src, tomb or {}, src2 if src2 is not None else {k: v[0] for k, v in src.items()},
                    tomb2 if tomb2 is not None else (tomb or {}), es or {})


def test_verified_present_and_absent():
    ids, ver, chg, mis = mk({1: (10, "d1"), 2: (11, None)}, es={1: "d1"})
    assert ver == {1, 2} and not chg and not mis


def test_mismatch_types():
    ids, ver, chg, mis = mk({1: (10, "d1"), 2: (11, "d2"), 3: (12, None)}, es={1: "WRONG", 3: "x"})
    assert {k: v[0] for k, v in mis.items()} == {1: "stale", 2: "missing", 3: "extra"}


def test_changed_key_is_never_verified_even_if_digest_matches():
    # key written between S1 and S2: unresolved, not verified
    ids, ver, chg, mis = classify({1: (10, "d1")}, {}, {1: 99}, {}, {1: "d1"})
    assert 1 in chg and 1 not in ver


def test_aba_delete_reinsert_same_content_is_changed():
    # S1: row gen 10. Between snapshots the row was deleted and reinserted with identical content (new gen 20, tomb 15).
    ids, ver, chg, mis = classify({1: (10, "d1")}, {}, {1: 20}, {1: 15}, {1: "d1"})
    assert 1 in chg and 1 not in ver
    # an app-level token (content/version) would have called this stable; the unique gen does not.


def test_ephemeral_insert_delete_of_absent_key_is_changed():
    ids, ver, chg, mis = classify({}, {}, {}, {7: 30}, {})
    assert 7 in chg


def test_extra_destination_doc_for_unknown_key():
    ids, ver, chg, mis = classify({}, {}, {}, {}, {99: "x"})
    assert mis[99][0] == "extra"


def test_model_counterexamples_still_reproduce():
    import cdcmodel as m
    cex = json.loads((ROOT / "models/counterexamples/counterexamples.json").read_text())
    assert any(k.startswith("ledger_restricted") and "FALSE_CLEAN" in k for k in cex)
    assert any(k.startswith("bracket_1_nogen") and "UNSOUND_VERIFIED" in k for k in cex)
    # the corrected protocols must have no soundness violation on the same adversarial workload
    for proto in ("bracket_1", "fence_align"):
        cfg = m.FAULT_CFGS["none"]
        r = m.explore(proto, list(m.WORKLOADS["del_reinsert"]), m.INIT, cfg, fault_budget=0)
        bad = {k for k in r["counts"] if isinstance(k, str) and not k.startswith("D:")}
        assert not bad, (proto, bad)


# ---------------------------------------------------------------- extension: lag-aware DIVERGENT (canary)
class _FakeCanary:
    def __init__(self, lag_by_time): self.f = lag_by_time
    def max_lag(self, t0, t1): return max(self.f(t) for t in (t0, (t0 + t1) / 2, t1))


def _mismatch_round(t, key=7, tok=(99, None)):
    from cdcverify.verifiers import RoundResult
    r = RoundResult("recheck"); r.t_s1 = t; r.t_pit = t + 0.05
    r.mismatch = {key: ("stale", tok)}
    return r


def test_canary_withholds_divergent_during_stall_and_flags_after_recovery():
    from cdcverify.verifiers import BracketSession
    stalled = _FakeCanary(lambda t: 10.0 if t < 20 else 0.2)        # pipeline stalled until t=20
    s = BracketSession(None, grace_s=3.0, canary=stalled)
    for t in (0.0, 4.0, 8.0, 12.0, 16.0):                           # persistent mismatch, same token, stall in progress
        s.ingest(_mismatch_round(t))
    assert not s.divergent and 7 in s.lag_blocked                   # INCONCLUSIVE, not DIVERGENT
    for t in (20.5, 24.0):                                          # healthy for >= grace, still stuck => real defect
        s.ingest(_mismatch_round(t))
    assert 7 in s.divergent


def test_without_canary_the_base_rule_flags_after_grace():
    from cdcverify.verifiers import BracketSession
    s = BracketSession(None, grace_s=3.0)
    s.ingest(_mismatch_round(0.0)); s.ingest(_mismatch_round(3.5))
    assert 7 in s.divergent


def test_changed_token_restarts_the_grace_clock():
    from cdcverify.verifiers import BracketSession
    s = BracketSession(None, grace_s=3.0)
    s.ingest(_mismatch_round(0.0, tok=(1, None))); s.ingest(_mismatch_round(5.0, tok=(2, None)))
    assert not s.divergent                                          # a new write token: unresolved, not stuck


def test_divergent_verdict_is_recorded_even_if_key_heals_in_the_same_cycle():
    from cdcverify.verifiers import BracketSession, RoundResult
    s = BracketSession(None, grace_s=3.0)
    s.ingest(_mismatch_round(0.0)); s.ingest(_mismatch_round(3.5))          # verdict issued
    healed = RoundResult("recheck"); healed.t_s1 = 4.0; healed.t_pit = 4.05; healed.verified_ids = {7}
    s.ingest(healed)                                                        # key then heals
    assert 7 not in s.divergent                                             # not present at cycle end ...
    assert [k for _, k, _ in s.divergent_events] == [7]                      # ... but the alert WAS issued (false alarm, counted)


def test_canary_lag_not_reset_by_rewrites():
    """Regression: re-writing a canary row must not reset the age of its oldest unobserved write."""
    import time as _t
    from cdcverify.verifiers import Canary

    class _C:
        shown = {}
        def search(self, **kw):
            return {"hits": {"hits": [{"_id": str(i), "_source": {"title": v}} for i, v in self.shown.items()]}}
    cl = _C(); c = Canary(cl, n=1)
    i = c.ids[0]
    now = _t.time()
    c.pending[i] = [("n1", now - 6.0), ("n2", now - 4.0), ("n3", now - 2.0)]   # pipeline stalled for 6 s, row rewritten twice
    c._observe(); assert c.log[-1][1] >= 5.9                                    # oldest unobserved age, not the newest
    cl.shown = {i: "n2"}                                                       # n1,n2 now searchable, n3 still pending
    c._observe(); assert 1.9 <= c.log[-1][1] < 3.0
    cl.shown = {i: "n3"}
    c._observe(); assert c.log[-1][1] == 0.0


def test_clopper_pearson_bounds():
    import numpy as np
    from cdcverify.verifiers import cp_upper, cp_lower
    assert abs(cp_upper(0, 300, 0.05) - (1 - 0.05 ** (1 / 300))) < 1e-9          # zero-failure rule: ~3/n
    assert 0.009 < cp_upper(0, 300, 0.05) < 0.011
    assert cp_upper(300, 300, 0.01) == 1.0 and cp_lower(0, 300, 0.01) == 0.0
    assert cp_lower(5, 100, 0.05) < 0.05 < cp_upper(5, 100, 0.05)
    # coverage: the upper bound must cover the true rate in >= 1-delta of binomial samples
    rng = np.random.default_rng(1)
    for p in (0.001, 0.01, 0.1):
        n, delta = 500, 0.05
        k = rng.binomial(n, p, size=2000)
        cov = np.mean([cp_upper(int(x), n, delta) >= p for x in k])
        assert cov >= 1 - delta - 0.02


def test_sequential_certificate_is_valid_under_optional_stopping(monkeypatch):
    """Monte-Carlo: with data-dependent stopping the bounds must still hold simultaneously with prob >= 1-delta."""
    import numpy as np
    from cdcverify import verifiers as V

    class FakeConn:
        def __init__(self, n): self.n = n
        def execute(self, q, args=None):
            self.q = q; return self
        def fetchall(self): return [(i,) for i in range(self.n)] if "ORDER BY random" in self.q else []
        def rollback(self): pass
        def close(self): pass

    def run(p, eps, seed, delta=0.05):
        rng = np.random.default_rng(seed)
        bad_ids = set(rng.choice(20000, size=int(p * 20000), replace=False).tolist())
        monkeypatch.setattr(V.C, "pg", lambda *a, **k: FakeConn(20000))
        def fake_cert(client, n, delta_, grace, seed=0, index=None, canary=None, ids=None, **kw):
            d = sum(1 for i in ids if i in bad_ids)
            return {"n": len(ids), "divergent": d, "inconclusive": 0}
        monkeypatch.setattr(V, "sampled_certificate", fake_cert)
        return V.sequential_certificate(None, eps, delta, batch=500, max_n=20000, seed=seed)

    wrong = 0; trials = 150
    for t in range(trials):
        r = run(0.004, 0.002, t)                  # truth 0.004 > eps 0.002  -> CERTIFIED would be a wrong statement
        wrong += r["outcome"] == "CERTIFIED"
        r2 = run(0.0005, 0.002, 1000 + t)         # truth 0.0005 < eps -> VIOLATED would be wrong
        wrong += r2["outcome"] == "VIOLATED"
    assert wrong / (2 * trials) <= 0.05 + 0.03
    r = run(0.0, 0.01, 7)
    assert r["outcome"] == "CERTIFIED" and r["n_used"] < 20000
    r = run(0.05, 0.001, 8)
    assert r["outcome"] == "VIOLATED" and r["n_used"] <= 1500


def test_classify_buckets():
    from cdcverify.verifiers import classify_buckets
    #            tok0 tok1 tok2 n_keys n_pub s0 s1 s2
    src1 = {0: (1, 2, 3, 5, 5, 100, 200, 300), 1: (4, 5, 6, 4, 3, 50, 60, 70), 2: (7, 8, 9, 2, 0, 0, 0, 0)}
    tok2 = {0: (1, 2, 3), 1: (4, 5, 7), 2: (7, 8, 9)}   # bucket 1: some key changed its token inside the bracket
    dst = {0: (5, 100, 200, 300), 3: (1, 9, 9, 9)}       # bucket 2 empty at destination (no published rows) is fine; bucket 3 is index-only
    ver, chg, mis = classify_buckets(src1, tok2, dst)
    assert ver == {0, 2} and chg == {1} and mis == {3}
    ver, chg, mis = classify_buckets({0: (1, 2, 3, 5, 5, 100, 200, 300)}, {0: (1, 2, 3)}, {0: (5, 100, 200, 301)})
    assert mis == {0} and not ver and not chg


def test_max_token_quiescence_would_be_unsound_but_hash_sum_is_not():
    """Regression for a design bug found in review: sequence values are drawn at statement time, not commit time."""
    import hashlib
    def th(k, g): return int(hashlib.md5(f"{k}:{g}".encode()).hexdigest()[:15], 16)
    s1 = {1: 10, 2: 50}                       # key -> visible gen at S1 (a txn with gen 20 for key 1 is still uncommitted)
    s2 = {1: 20, 2: 50}                       # it commits between S1 and S2: key 1 now shows gen 20 < max 50
    assert max(s1.values()) == max(s2.values())                           # max-token test: "no write" -> WRONG
    assert sum(th(k, g) for k, g in s1.items()) != sum(th(k, g) for k, g in s2.items())   # hash-sum test notices


def test_agelag_rule_flags_old_unexplained_keys_only():
    import time as _t
    from cdcverify import verifiers as V

    class Can:
        quiesced = False
        def __init__(self, lag): self.lag = lag
        def max_lag(self, t0, t1): return self.lag

    def run(lag):
        r = V.RoundResult("full"); now = _t.time()
        r.t_s1 = r.t_pit = r.t_end = now
        r.mismatch = {1: ("stale", (5, None)), 2: ("stale", (6, None)), 3: ("missing", (7, None))}
        s = V.AgeLagSession(None, Can(lag), grace_s=3.0, slack_s=2.0)
        s._commit_ages = lambda ids: {1: 10.0, 2: 1.0}      # key 3 has no usable commit time
        s.ingest(r)
        return s

    healthy = run(0.2)
    assert set(healthy.divergent) == {1}                      # 10 s old and the pipeline is not behind: lost
    assert 2 in healthy.suspect and 3 in healthy.suspect      # young or unknown: stay suspect, no verdict
    stalled = run(15.0)
    assert not stalled.divergent                              # a 15 s lag explains a 10 s old mismatch
