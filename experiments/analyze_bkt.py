"""Bucketed vs per-key bracket: first-round read time, drill-down share, detection, false flags, soundness audit (family bkt)."""
import glob, json, statistics as st
from collections import defaultdict
rows = defaultdict(list)
for f in sorted(glob.glob("results/raw/bkt_n*_s300?.json") + glob.glob("results/raw/bkts_n*_s300?.json")):
    d = json.load(open(f)); c = d["config"]
    key = (c["n_keys"], c["method"])
    full = [r for r in d["verifier_rounds"] if r.get("kind") == "full"]
    sc = d["scoring"]
    rows[key].append(dict(
        status=d["status"], read=st.median(r["read_s"] for r in full), total=st.median(r["total_s"] for r in full),
        drill=(st.median(r.get("drill_keys", 0) for r in full) if full else 0),
        det=sc["expected_detected"], exp=sc["expected_defects"], ff=sc["false_flags_not_in_final"],
        lat=st.median(sc["detection_latency_s"].values()) if sc["detection_latency_s"] else float("nan"),
        wp99=1000*d["workload"]["write_latency_s"]["p99"], wp50=1000*d["workload"]["write_latency_s"]["p50"], fpc=d.get("fp_consistency"),
        unsound=sc.get("unsound_verified", sc.get("unsound_verified_n")), errs=len(d.get("verify_errors") or [])))
print("| keys | arm | runs ok | read s (median of run medians) | total s | drilled keys/cycle | detected / expected | false flags | median detect latency s | unsound verified | errors | write p50 / p99 ms | fp consistency |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
for (n, m), rs in sorted(rows.items()):
    print(f"| {n} | {m} | {sum(r['status']=='ok' for r in rs)}/{len(rs)} | {st.median(r['read'] for r in rs):.2f} | {st.median(r['total'] for r in rs):.2f} | "
          f"{st.median(r['drill'] for r in rs):.0f} | {sum(r['det'] for r in rs)}/{sum(r['exp'] for r in rs)} | {sum(r['ff'] for r in rs)} | "
          f"{st.median(r['lat'] for r in rs):.1f} | {[r['unsound'] for r in rs]} | {sum(r['errs'] for r in rs)} | {st.median(r['wp50'] for r in rs):.1f} / {st.median(r['wp99'] for r in rs):.1f} | {[r['fpc'] for r in rs] if rs[0]['fpc'] else '-'} |")
for n in (200000, 1000000):
    a = [r['read'] for r in rows[(n, 'bracket')]]
    for arm in ('bracket_bucket', 'bracket_bucket_stored'):
        if rows.get((n, arm)):
            b = [r['read'] for r in rows[(n, arm)]]
            print(f"\nread-time ratio per-key / {arm} at {n}: {st.median(a)/st.median(b):.2f}  (per-key {st.median(a):.2f}s, {arm} {st.median(b):.2f}s)")
