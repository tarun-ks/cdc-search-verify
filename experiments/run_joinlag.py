"""E13 runner: join-derived documents, fan-out ladder, item/category canaries, age-lag rule. Pre-experiment plan: kept by the author.
usage: run_joinlag.py smoke | pilot | main   (restartable; failed runs kept as *_FAILED.json). Runs sequentially."""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cdcverify.joinx import harness as H       # noqa: E402

RAW = Path(__file__).resolve().parents[1] / "results" / "raw"

BASE = dict(n_items=100_000, n_cats=400, hub_share=0.15, duration_s=62.0, cycles_at=[13, 22, 37, 46], gap_s=3.0, workers=4,
            ops_per_sec=500.0, jitter_ms=300, cap=5000, hub_period_s=24.0, canaries=True, ladder_period_s=2.0,
            ladder_targets=[1, 100, 1000, 4000], fan_min=1, age_slack_s=2.0, one_item_rung=True)

CELLS = [("fifo", "fast", False, 0.0), ("fifo", "slow", False, 2800.0), ("lanes", "slow", True, 2800.0)]


def family(name):
    if name == "smoke":
        return [dict(BASE, name="smoke_healthy_lanes", mode="healthy", apply_rate=2800.0, lanes=True, seed=1, n_items=8000,
                     n_cats=60, duration_s=30.0, cycles_at=[13, 22], hub_period_s=24.0, ladder_targets=[1, 100, 500, 1000], cap=1000)]
    seeds = {"pilot": [101], "main": [3001, 3002, 3003]}[name]
    out = []
    for seed in seeds:
        for lane, speed, lanes, rate in CELLS:
            for mode in ("healthy", "fanout_cap", "skew_drop"):
                out.append(dict(BASE, name=f"jl_{mode}_{lane}_{speed}_s{seed}", mode=mode, apply_rate=rate, lanes=lanes, seed=seed))
    return out


def main():
    fam = sys.argv[1]
    d = RAW / ("joinlag_" + fam if fam != "smoke" else "_dev")
    d.mkdir(parents=True, exist_ok=True)
    for cfg in family(fam):
        p = d / f"{cfg['name']}.json"
        if p.exists():
            print("skip", p.name); continue
        t0 = time.time()
        r = H.run(cfg, None)
        if r["status"] == "failed":
            H.C.write_json(d / f"{cfg['name']}_FAILED.json", r)
        else:
            H.C.write_json(p, r)
        print(f"{cfg['name']}: {r['status']} {time.time()-t0:.0f}s", r.get("error", ""), flush=True)


if __name__ == "__main__":
    main()
