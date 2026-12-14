#!/usr/bin/env python
"""Run one experiment config:  .venv/bin/python experiments/run.py experiments/configs/smoke.json [--name NAME]"""
import json, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cdcverify import harness

cfg = json.loads(Path(sys.argv[1]).read_text())
name = sys.argv[sys.argv.index("--name") + 1] if "--name" in sys.argv else None
res = harness.run_one(cfg, name)
print(res["status"], res.get("failure", ""))
sc = res.get("scoring", {})
print(json.dumps({k: v for k, v in sc.items() if k not in ("detection_latency_s",)}, indent=1, default=str)[:2500])
print("pipeline:", {k: res["pipeline"][k] for k in ("lag_p50", "lag_p95", "lag_p99", "applied_per_s")} if "pipeline" in res else None)
print("final_exact:", res.get("final_exact"), "drain:", res.get("drain"))
print("errors:", res.get("verify_errors"), res.get("pipeline", {}).get("errors"), res.get("workload", {}).get("errors"))
