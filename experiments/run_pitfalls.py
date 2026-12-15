"""Pitfall-catalogue runner. usage: run_pitfalls.py smoke | pilot | main  (restartable; failed runs kept as *_FAILED.json)"""
import json, sys, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cdcverify import pitfalls as P, common as C   # noqa: E402
from cdcverify.dbz import _req                      # noqa: E402

RAW = Path(__file__).resolve().parents[1] / "results" / "raw"


def family(name):
    if name == "smoke":
        return [("P0_control", "ordered", 1)]
    seeds = {"pilot": [101], "main": [3001, 3002], "prelude": [3001, 3002]}[name]
    return [(sc, sk, sd) for sd in seeds for sc in P.SCENARIOS for sk in P.SINKS]


def main():
    fam = sys.argv[1]
    d = RAW / ("pitfalls_" + fam if fam != "smoke" else "_dev"); d.mkdir(parents=True, exist_ok=True)
    for sc, sk, sd in family(fam):
        p = d / f"{sc}_{sk}_s{sd}.json"
        if p.exists():
            print("skip", p.name); continue
        r = P.run(sc, sk, sd, prelude=(fam == "prelude"))
        C.write_json(d / (p.name if r["status"] != "failed" else p.name.replace(".json", "_FAILED.json")), r)
        e = r.get("exact", {})
        print(f"{sc:20} {sk:8} s{sd} {r['status']:6} wall={r['wall_s']:5.0f}s drained={r.get('drained')} exact={e.get('defective')} "
              f"frontier={r.get('frontier',{}).get('flagged')}/{r.get('frontier',{}).get('false')} bracket={r.get('bracket',{}).get('flagged')}/{r.get('bracket',{}).get('false')} {r.get('error','')}", flush=True)


if __name__ == "__main__":
    main()
