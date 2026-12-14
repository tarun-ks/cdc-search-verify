"""Run RaceProbe against a target pipeline and store results/raw/probe_<target>_s<seed>.json.
Targets: ref_healthy (keyed + external versions), ref_unordered (no versions, random workers, 0-60 ms apply jitter -> closed-form
prediction), dbz_default (Confluent ES sink, write.method=UPSERT, max.in.flight=5), dbz_ordered (UPSERT, max.in.flight=1),
dbz_insert (write.method=INSERT = versioned index/delete requests, max.in.flight=5: the vendor docs claim in-order results per key at any value).
Background load (ops/s on ordinary keys, flag --load=N; default 600 for dbz targets, 0 for ref targets) matters: the Debezium/ES-sink reorder needs
several bulk requests in flight at once, which an idle system never has.
usage: run_probe.py <target> [seed] [--smoke] [--load=N]"""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cdcverify import common as C            # noqa: E402
from cdcverify import raceprobe as R          # noqa: E402
from cdcverify.pipeline import Pipeline       # noqa: E402
from cdcverify.workload import Workload       # noqa: E402

RAW = Path(__file__).resolve().parents[1] / "results" / "raw"
ORD = {"max.in.flight.requests": "1"}


def setup(target, seed):
    client, conn = C.es(), C.pg()
    pipe = None
    if target.startswith("dbz"):
        from cdcverify import dbz as D
        pipe = D.DbzPipeline(ORD if target == "dbz_ordered" else ({"write.method": "INSERT"} if target == "dbz_insert" else {}))
        pipe.reset()
    C.apply_schema(conn)
    C.seed_pg(conn, 10_000, 256, seed=seed)
    if target.startswith("dbz"):
        D.DbzPipeline.prepare_source(conn)
        D.DbzPipeline.dbz_index(client, C.SHARDS, "1s")
        C.bulk_load(client, C.pg(False), ext_version=0)
        pipe.start()
    else:
        C.recreate_index(client, C.INDEX, C.SHARDS, 0, "1s")
        C.bulk_load(client, C.pg(False))
        pipe = Pipeline(workers=4, batch=300, mode="unordered" if target == "ref_unordered" else "keyed_versioned",
                        delay_ms=(0, 60), seed=seed, ledger=False)
        pipe.start()
    time.sleep(2.0)
    return client, pipe


def main():
    target = sys.argv[1]
    seed = int(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2].isdigit() else 101
    smoke = "--smoke" in sys.argv
    load = next((int(a.split("=")[1]) for a in sys.argv if a.startswith("--load=")), 600 if target.startswith("dbz") else 0)
    client, pipe = setup(target, seed)
    wl = None
    if load:
        wl = Workload(10_000, 256, workers=8, ops_per_sec=load, duration_s=3600, seed=seed, victims=[], start_delay_s=0.5)
        wl.start(); time.sleep(3.0)
    t0 = time.time()
    out = {"target": target, "seed": seed, "smoke": smoke, "load_ops_s": load, "started": t0, "patterns": {}}
    patterns = ["del_reins_warm"] if smoke else ["del_reins_warm", "del_reins", "upd_upd", "flip", "ins_del"]
    grid = (0.0, 0.02, 0.08) if smoke else (0.0, 0.005, 0.01, 0.02, 0.04, 0.08, 0.16)
    m = 8 if smoke else 24
    try:
        for p in patterns:
            out["patterns"][p] = R.estimate_window(client, p, grid=grid, m=m, bisect_iters=1 if smoke else 4)
        if target == "ref_unordered":
            out["prediction_del_reins_warm"] = [{"gap_s": g, "p_fail": R.predicted_unordered_fail(g)} for g in grid]
        out["status"] = "ok"
    except Exception as ex:                      # keep failed runs visible
        out["status"] = "failed"; out["error"] = f"{type(ex).__name__}: {ex}"
    finally:
        if wl is not None:
            wl.stop.set(); wl.join(30)
        try:
            pipe.stop()
        except Exception:
            pass
    out["wall_s"] = time.time() - t0
    path = RAW / f"probe_{target}{'_smoke' if smoke else ''}{'_load' + str(load) if load else ''}_s{seed}.json"
    path.write_text(json.dumps(out, indent=1, default=str))
    print(path, out["status"], round(out["wall_s"], 1), "s")


if __name__ == "__main__":
    main()
