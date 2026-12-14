"""Unit tests of the join-derived verifier logic (no database)."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cdcverify.joinx import verify as V   # noqa: E402


def rd(t, s1, s2, dest):
    return {"t_a": t, "t_s1": t, "t_end": t + 0.1, "s1": s1, "s2": s2, "dest": dest}


def cont(i, cat_name="a"):
    return (f"t{i}", 1, cat_name, 0)


def test_stuck_fanout_is_flagged_by_both_and_missing_progress():
    # key 1: category changed (gen 9) but doc still carries the old category (stamp_cat 5) in all three rounds
    exp = cont(1, "new")
    tok = (3, 1, 9)
    s = {1: (tok, exp)}
    dest = {1: (cont(1, "old"), 3, 5)}
    rounds = [rd(0.0, s, s, dest), rd(3.0, s, s, dest), rd(6.0, s, s, dest)]
    ev = V.evaluate_cycle(rounds, [{"id": 1, "item_gen": 3, "cat_gen": 9, "t": -20.0}])
    assert ev["bracket_rs"]["flagged"] == 1 and ev["bracket_prog"]["flagged"] == 1
    assert ev["bracket_prog"]["false"] == 0 and ev["naive"]["flagged"] == 1


def test_progressing_fanout_is_not_flagged_by_prog_but_by_rs_and_tolerance():
    # category 1 has keys 1..4 stale in A; key 2 repaired in B, key 3 in C: fan-out is moving; key 1 is just later in the queue
    exp = {i: cont(i, "new") for i in range(1, 5)}
    s = {i: ((i, 1, 9), exp[i]) for i in range(1, 5)}
    old = {i: (cont(i, "old"), i, 5) for i in range(1, 5)}
    new = {i: (exp[i], i, 9) for i in range(1, 5)}
    dA = dict(old)
    dB = dict(old); dB[2] = new[2]
    dC = dict(old); dC[2] = new[2]; dC[3] = new[3]
    rounds = [rd(0.0, s, s, dA), rd(3.0, s, s, dB), rd(6.0, s, s, dC)]
    ev = V.evaluate_cycle(rounds, [])
    assert ev["bracket_rs"]["flagged"] == 3          # keys 1, 3, 4 stale in A and B
    assert ev["bracket_prog"]["flagged"] == 0         # category 1 is progressing between A and B
    assert ev["bracket_rs"]["false"] == 3 and ev["tol_r2"]["false"] == 3


def test_rewritten_key_is_never_flagged_by_bracket():
    exp = cont(1)
    s1 = {1: ((1, 1, 1), exp)}
    s2 = {1: ((2, 1, 1), cont(1, "x"))}                # rewritten inside the bracket
    dest = {1: (cont(1, "stale"), 1, 1)}
    rounds = [rd(0.0, s1, s2, dest)] * 3
    ev = V.evaluate_cycle(rounds, [])
    assert ev["bracket_rs"]["flagged"] == 0 and ev["naive"]["flagged"] == 1


def test_orphan_document_is_mismatch():
    s = {1: ((1, 1, 1), None)}
    dest = {1: (cont(1), 1, 1), 77: (cont(77), 77, 1)}
    c = V.classify_round(rd(0.0, s, s, dest))
    assert c[1][0] == "M" and c[77][0] == "M"


def _six(dests, s):
    return [rd(3.0 * k, s, s, d) for k, d in enumerate(dests)]


def _fan(n_keys, healed_by_round):
    """n_keys stale keys; healed_by_round[k] = number of keys repaired by round k (keys repaired in key order)."""
    exp = {i: cont(i, "new") for i in range(n_keys)}
    s = {i: ((i, 1, 9), exp[i]) for i in range(n_keys)}
    dests = []
    for h in healed_by_round:
        dests.append({i: ((exp[i], i, 9) if i < h else (cont(i, "old"), i, 5)) for i in range(n_keys)})
    return s, dests


def test_drain_inconclusive_while_backlog_shrinks_and_divergent_on_plateau():
    s, d = _fan(100, [0, 10, 25, 40, 60, 80])           # still draining at the end
    ev = V.evaluate_drain(_six(d, s), [])
    assert ev["drain"]["verdict"] == "INCONCLUSIVE" and ev["drain"]["flagged"] == 0
    assert ev["tol_r6"]["flagged"] == 20 and ev["rs_r6"]["flagged"] == 20      # fixed horizon flags the 20 stragglers
    s, d = _fan(100, [0, 30, 60, 70, 70, 70])           # drained to 30 stuck keys, flat
    ev = V.evaluate_drain(_six(d, s), [{"id": i, "item_gen": i, "cat_gen": 9, "t": -50.0} for i in range(70, 100)])
    assert ev["drain"]["verdict"] == "DIVERGENT" and ev["drain"]["flagged"] == 30 and ev["drain"]["false"] == 0
    assert ev["drain"]["recall"] == 1.0


def test_drain_verified_when_everything_heals():
    s, d = _fan(50, [0, 20, 50, 50, 50, 50])
    ev = V.evaluate_drain(_six(d, s), [])
    assert ev["drain"]["verdict"] == "VERIFIED" and ev["drain"]["flagged"] == 0


def test_adaptive_waits_for_plateau_then_flags():
    # 100 stale keys; backlog drains 100 -> 40 over six rounds (still moving), then flat at 40 for the remaining rounds
    s, d = _fan(100, [0, 10, 25, 40, 50, 60, 60, 60])
    ev = V.evaluate_adaptive(_six(d, s), [], min_rounds=6)
    assert ev["drain6"]["verdict"] == "INCONCLUSIVE"
    assert ev["drain_adaptive"]["verdict"] == "DIVERGENT" and ev["drain_adaptive"]["flagged"] == 40
    assert ev["drain_adaptive"]["stop_round"] == 8


def test_stall_makes_drain_and_fixed_retry_unsound_on_a_healthy_run():
    # healthy pipeline that stalls during rounds C..E (flat stale set of 40 keys) and resumes only after round F
    s, d = _fan(100, [0, 30, 60, 60, 60, 60])
    ev = V.evaluate_drain(_six(d, s), [])           # no victims logged: every flag is false
    assert ev["drain"]["verdict"] == "DIVERGENT" and ev["drain"]["false"] == 40
    assert ev["tol_r6"]["false"] == 40 and ev["rs_r6"]["false"] == 40


def test_score_frontier_flags_only_token_stable_mismatches():
    exp = cont(1, "new"); exp2 = cont(2, "new")
    s1 = {1: ((3, 1, 9), exp), 2: ((4, 1, 9), exp2)}
    s2 = {1: ((3, 1, 9), exp), 2: ((5, 1, 9), exp2)}           # key 2 rewritten between S1 and S2 -> not flagged
    dest = {1: (cont(1, "old"), 3, 5), 2: (cont(2, "old"), 4, 5)}
    fr = {"t_a": 0, "t_s1": 0, "t_end": 1, "s1": s1, "s2": s2, "dest": dest, "wait_s": 1.0}
    r = V.score_frontier(fr, [{"id": 1, "item_gen": 3, "cat_gen": 9, "t": -9}], {1})
    assert r["verdict"] == "DIVERGENT" and r["flagged"] == 1 and r["false"] == 0 and r["recall"] == 1.0


def test_kafka_murmur2_matches_published_values_and_canaries_cover_partitions():
    from cdcverify import dbz
    sgn = lambda h: h - (1 << 32) if h >= 1 << 31 else h
    assert sgn(dbz.murmur2(b"abc")) == 479470107 and sgn(dbz.murmur2(b"21")) == -973932308 and sgn(dbz.murmur2(b"foobar")) == -790332482
    ids = dbz.canary_ids(3)
    assert sorted(dbz.key_partition(i, 3) for i in ids) == [0, 1, 2]
