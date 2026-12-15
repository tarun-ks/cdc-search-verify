"""Coverage family bktcov: per arm, detection of the 20 silent corruptions and of all designated defects. Unit = run."""
import json, glob, numpy as np
rows = []
for f in sorted(glob.glob("results/raw/bktcov_*.json")):
    d = json.load(open(f)); s = d["scoring"]; ff = {int(k) for k in s["detection_latency_s"]}
    cor = [e["id"] for e in d["extras"] if e["kind"] == "corrupt_body"]
    oth = [e["id"] for e in d["extras"] if e["kind"] != "corrupt_body"]
    vic = [v["id"] for v in d["victims"]]
    arm = d["name"].split("_")[1]
    rows.append(dict(arm=arm, seed=d["config"]["seed"], status=d["status"], corrupt=sum(k in ff for k in cor), n_cor=len(cor),
                     other=sum(k in ff for k in oth + vic), n_oth=len(oth + vic), final=s["final_defects"], exp=s["expected_defects"],
                     unexpl=s["unexplained_final_n"], unconf=s["false_flags_not_in_final"],
                     unsound=len(s.get("bracket_unsound_verified_on_defect", []))))
for arm in ("bracket", "bucket", "sweep"):
    r = [x for x in rows if x["arm"] == arm]
    print(arm, len(r), "ok", sum(x["status"] == "ok" for x in r), "corrupt detected", [x["corrupt"] for x in r], "of", r[0]["n_cor"],
          "| victims+other extras detected", [x["other"] for x in r], "of", r[0]["n_oth"], "| unconfirmed", [x["unconf"] for x in r],
          "| unexplained_final", [x["unexpl"] for x in r], "| unsound verified", [x["unsound"] for x in r])
