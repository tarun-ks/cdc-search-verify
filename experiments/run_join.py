"""Join-derived documents experiment runner.
usage: run_join.py smoke | pilot | main    (restartable: finished runs are skipped; failed runs are kept as *_FAILED.json)
Runs sequentially; one run = one pipeline mode x apply speed x seed; all verifier methods share the same reads."""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cdcverify.joinx import harness as H       # noqa: E402

RAW = Path(__file__).resolve().parents[1] / "results" / "raw"

BASE = dict(n_items=100_000, n_cats=400, hub_share=0.15, duration_s=48.0, cycles_at=[14, 26, 38], gap_s=3.0, workers=4,
            ops_per_sec=500.0, jitter_ms=300, cap=1000, hub_period_s=8.0)


def family(name):
    if name == "smoke":
        return [dict(BASE, name="smoke_fanout_cap", mode="fanout_cap", apply_rate=0.0, seed=1, n_items=8000, n_cats=60,
                     duration_s=24.0, cycles_at=[8], cap=100, hub_period_s=3.0)]
    seeds = {"pilot": [101], "main": [3001, 3002, 3003]}[name]
    out = []
    for seed in seeds:
        for mode in ("healthy", "fanout_cap", "skew_keep", "skew_drop"):
            for speed, rate in (("fast", 0.0), ("slow", 4000.0), ("vslow", 2800.0)):
                out.append(dict(BASE, name=f"join_{mode}_{speed}_s{seed}", mode=mode, apply_rate=rate, seed=seed))
    return out


def main():
    fam = sys.argv[1]
    d = RAW / ("join_" + fam if fam != "smoke" else "_dev")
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
