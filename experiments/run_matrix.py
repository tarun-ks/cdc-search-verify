#!/usr/bin/env python
"""Run a family of configs SEQUENTIALLY, interleaved across methods/scenarios, resumable.
usage: run_matrix.py pilot|confirm [--only SUBSTR]
A run is skipped only if results/raw/<name>.json exists with status ok/ok_with_errors. Failed runs stay on disk."""
import json, random, sys, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cdcverify import harness

fam = sys.argv[1]
only = sys.argv[sys.argv.index("--only") + 1] if "--only" in sys.argv else None
cfgdir = Path(__file__).resolve().parent / "configs"
names = json.loads((cfgdir / f"_{fam}_order.json").read_text())
random.Random(12345).shuffle(names)          # interleave: session drift cannot align with one method
log = Path(__file__).resolve().parents[1] / "results" / "raw" / f"_{fam}_matrix.log"
log.parent.mkdir(parents=True, exist_ok=True)
for n in names:
    if only and only not in n:
        continue
    out = harness.RAW / f"{n}.json"
    if out.exists() and json.loads(out.read_text()).get("status") in ("ok", "ok_with_errors"):
        continue
    t0 = time.time()
    res = harness.run_one(json.loads((cfgdir / f"{n}.json").read_text()))
    line = f"{time.strftime('%H:%M:%S')} {n} status={res['status']} wall={time.time()-t0:.0f}s {res.get('failure','')}"
    print(line, flush=True)
    with log.open("a") as f:
        f.write(line + "\n")
