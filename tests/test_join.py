"""Soundness harness for the join-derived verifier model (models/joinmodel.py)."""
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "models"))
import joinmodel as J  # noqa: E402


def test_no_unsound_verdicts_over_random_histories():
    rng = random.Random(7)
    for variant, li, lc, p in [("ordered", 1.0, 1.0, 0.0), ("skew", 1.0, 6.0, 0.0), ("skew", 6.0, 1.0, 0.0),
                               ("enrich", 2.0, 2.0, 0.0), ("fanout_drop", 1.0, 1.0, 0.3)]:
        for _ in range(400):
            J.trial(rng, variant, li, lc, p, grace=4.0, win=2.0)     # asserts inside on any unsound VERIFIED/UNEXPLAINED


def test_ordered_pipeline_never_fractured():
    rng = random.Random(11)
    c = J.Counter()
    for _ in range(600):
        c.update(J.trial(rng, "ordered", 2.0, 2.0, 0.0, grace=4.0, win=2.0))
    assert c[("truth", "unexplained")] == 0


def test_skew_pipeline_produces_fractured_docs_and_all_are_flagged():
    rng = random.Random(13)
    c = J.Counter()
    for _ in range(600):
        c.update(J.trial(rng, "skew", 1.0, 6.0, 0.0, grace=4.0, win=2.0))
    assert c[("truth", "unexplained")] > 0
    assert c[("has_unexplained_truth_either", True, False)] == 0      # fixed seed; not a theorem: an ABA content coincidence with a state created later in the window can mask a fracture
