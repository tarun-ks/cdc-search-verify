"""Drain-curve experiment runner. usage: run_drain.py smoke | pilot | main | adapt   (restartable; failed runs kept as *_FAILED.json)"""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cdcverify.joinx import harness as H       # noqa: E402

RAW = Path(__file__).resolve().parents[1] / "results" / "raw"
BASE = dict(n_items=100_000, n_cats=400, hub_share=0.15, gap_s=3.0, n_rounds=6, workers=4, ops_per_sec=500.0, jitter_ms=300, cap=1000)
SPEEDS = (("slow", 4000.0), ("vslow", 2800.0), ("xslow", 1200.0))


def family(name):
    if name == "smoke":
        return [dict(BASE, name="smoke_drain", mode="healthy", apply_rate=1200.0, seed=1, n_items=8000, n_cats=60, hub_period_s=20.0,
                     duration_s=30.0, cycles_at=[11])]
    if name in ("frontier_pilot", "frontier", "stall"):
        seeds = [101] if name == "frontier_pilot" else [3001, 3002, 3003]
        out = []
        for seed in seeds:
            if name in ("frontier_pilot", "frontier"):
                for mode in ("healthy", "skew_drop", "fanout_cap"):
                    for speed, rate in (("vslow", 2800.0), ("xslow", 1200.0)):
                        extra = (dict(hub_period_s=80.0, cycles_at=[48, 64], duration_s=82.0) if mode == "fanout_cap"
                                 else dict(hub_period_s=20.0, cycles_at=[11, 31, 51], duration_s=68.0))
                        out.append(dict(BASE, name=f"fr_{mode}_{speed}_s{seed}", mode=mode, apply_rate=rate, seed=seed, frontier=True, **extra))
            if name in ("frontier_pilot", "stall"):
                for mode in ("healthy", "skew_drop"):
                    if name == "frontier_pilot":     # pilot version (stall too late to bite; kept for the record)
                        out.append(dict(BASE, name=f"stall_{mode}_vslow_s{seed}", mode=mode, apply_rate=2800.0, seed=seed, frontier=True,
                                        hub_period_s=20.0, cycles_at=[11, 31, 51], duration_s=68.0, stall_at=[17, 57], stall_s=12.0))
                    else:                            # stall 2 s after round A, 15 s, two stalled cycles
                        out.append(dict(BASE, name=f"stall_{mode}_vslow_s{seed}", mode=mode, apply_rate=2800.0, seed=seed, frontier=True,
                                        hub_period_s=20.0, cycles_at=[11, 51], duration_s=72.0, stall_at=[13, 53], stall_s=15.0))
        return out
    if name == "adapt":
        return [dict(BASE, n_rounds=12, name=f"adapt_{mode}_x15_s{seed}", mode=mode, apply_rate=1500.0, seed=seed, hub_period_s=40.0,
                     cycles_at=[21, 61], duration_s=100.0) for seed in (3001, 3002, 3003) for mode in ("healthy", "skew_drop")]
    seeds = {"pilot": [101], "main": [3001, 3002, 3003]}[name]
    out = []
    for seed in seeds:
        for mode in ("healthy", "skew_drop", "fanout_cap"):
            for speed, rate in SPEEDS:
                extra = (dict(hub_period_s=80.0, cycles_at=[48, 64], duration_s=82.0) if mode == "fanout_cap"
                         else dict(hub_period_s=20.0, cycles_at=[11, 31, 51], duration_s=68.0))
                out.append(dict(BASE, name=f"drain_{mode}_{speed}_s{seed}", mode=mode, apply_rate=rate, seed=seed, **extra))
    return out


def main():
    fam = sys.argv[1]
    if fam == "smokefr":
        cfgs = [dict(BASE, name="smoke_fr", mode="skew_drop", apply_rate=1500.0, seed=1, n_items=8000, n_cats=60, hub_period_s=10.0, duration_s=40.0,
                     cycles_at=[8], frontier=True, stall_at=[14], stall_s=6.0)]
        (RAW / "_dev").mkdir(parents=True, exist_ok=True)
        for cfg in cfgs:
            r = H.run(cfg, RAW / "_dev" / "smoke_fr.json"); print(r["status"], r.get("error"), r.get("trace", "")[-600:])
        return
    d = RAW / ("drain_" + fam if fam != "smoke" else "_dev")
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
