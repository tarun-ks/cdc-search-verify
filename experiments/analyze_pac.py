"""Analysis of the sampled-certificate family (`pac`, `pacpilot`): validity (coverage), tightness vs an un-bracketed sample, cost.
Offline sub-sampling: the largest certificate of each cycle is a uniform pool of n_pool keys with per-key sound verdicts; certificates of
size n are formed by drawing R random n-subsets of the pool (hypergeometric in the number of bad keys), which is statistically
identical to drawing n keys directly. Truth = persistent defects committed >= 2 s before the cycle's first snapshot / population."""
import glob
import json
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np
from scipy.stats import beta

RAW = Path(__file__).resolve().parents[1] / "results" / "raw"
OUT = Path(__file__).resolve().parents[1] / "results" / "processed"
NS = (100, 300, 1000, 3000, 10000)
R = 2000


def ucb(k, n, delta):
    k = np.asarray(k)
    return np.where(k >= n, 1.0, beta.ppf(1 - delta, k + 1, n - k))


def main(fam):
    rng = np.random.default_rng(12345)
    rows = defaultdict(list)
    costs = defaultdict(list)
    for f in sorted(glob.glob(str(RAW / f"{fam}_*_s*.json"))):
        d = json.load(open(f))
        if d.get("status") not in ("ok", "ok_with_errors"):
            continue
        sc = d["config"]["scenario"]
        vlog = d["workload"].get("victim_log", [])
        certs = [r for r in d["verifier_rounds"] if r.get("kind") == "pac"]
        for c in certs:
            costs[(sc, c["n"])].append(c["total_s"])
        pools = [c for c in certs if c["n"] == max(x["n"] for x in certs)]
        for c in pools:
            truth = sum(1 for v in vlog if v["committed_unix"] <= c["t_s1"] - 2.0) / c["population"]
            N, kb, kn, delta = c["n"], c["divergent"] + c["inconclusive"], c["first_round_unverified"], c["delta"]
            for n in NS:
                if n > N:
                    continue
                hb = rng.hypergeometric(kb, N - kb, n, size=R)
                hn = rng.hypergeometric(kn, N - kn, n, size=R)
                ub, un = ucb(hb, n, delta), ucb(hn, n, delta)
                rows[(sc, n)].append(dict(truth=truth, ucb_b=np.median(ub), ucb_n=np.median(un),
                                          cov_b=float(np.mean(ub >= truth)), cov_n=float(np.mean(un >= truth)),
                                          d=c["divergent"], u=c["inconclusive"], v=c["verified"], fu=kn, N=N))
    lines = ["| scenario | n | truth rate | median UCB bracket | median UCB naive | coverage bracket | coverage naive | pool: divergent / inconclusive / un-bracketed mismatches |",
             "|---|---|---|---|---|---|---|---|"]
    for (sc, n) in sorted(rows):
        rs = rows[(sc, n)]
        m = lambda k: np.mean([r[k] for r in rs])
        lines.append(f"| {sc} | {n} | {m('truth'):.2e} | {np.median([r['ucb_b'] for r in rs]):.2e} | {np.median([r['ucb_n'] for r in rs]):.2e} | "
                     f"{m('cov_b'):.3f} | {m('cov_n'):.3f} | {m('d'):.0f} / {m('u'):.0f} / {m('fu'):.0f} (of {rs[0]['N']}) |")
    lines += ["", "| scenario | certificate n | cost median s | cycles |", "|---|---|---|---|"]
    for (sc, n), v in sorted(costs.items()):
        lines.append(f"| {sc} | {n} | {np.median(v):.2f} | {len(v)} |")
    # destination-frame certificates (index-only orphans) and sequential decisions
    dst, seq = defaultdict(list), defaultdict(list)
    for f in sorted(glob.glob(str(RAW / f"{fam}_*_s*.json"))):
        d = json.load(open(f))
        if d.get("status") not in ("ok", "ok_with_errors"):
            continue
        sc = d["config"]["scenario"]
        ext = d["workload"].get("extras_injected") or d.get("extras") or []
        n_orph = sum(1 for e in ext if e.get("kind") == "never_existed" and e.get("injected_unix"))
        for r in d["verifier_rounds"]:
            if r.get("kind") == "pac_dst":
                dst[sc].append((r["n"], r["population"], r["divergent"], r["inconclusive"], r["extra_or_unknown_bad"], n_orph))
            elif r.get("kind") == "seq_cert":
                seq[(sc, r["eps"])].append((r["outcome"], r["n_used"], r["first_divergent_n"], r["total_s"]))
    lines += ["", "Destination-frame certificate (sample of searchable docs; orphans = index-only docs injected directly)", "",
              "| scenario | cycles | docs sampled (median) | index size | orphans injected (median) | divergent found (median) | inconclusive (median) | typed extra/unknown bad (median) |", "|---|---|---|---|---|---|---|---|"]
    for sc, v in sorted(dst.items()):
        m = lambda i: np.median([x[i] for x in v])
        lines.append(f"| {sc} | {len(v)} | {m(0):.0f} | {m(1):.0f} | {m(5):.0f} | {m(2):.0f} | {m(3):.0f} | {m(4):.0f} |")
    lines += ["", "Sequential decision 'divergent share <= eps?' (delta=0.01, batch 500, max 20000)", "",
              "| scenario | eps | cycles | CERTIFIED | VIOLATED | UNDECIDED | keys used (median) | first divergent at n (median) | seconds (median) |", "|---|---|---|---|---|---|---|---|---|"]
    for (sc, eps), v in sorted(seq.items()):
        oc = [x[0] for x in v]
        fd = [x[2] for x in v if x[2] is not None]
        lines.append(f"| {sc} | {eps} | {len(v)} | {oc.count('CERTIFIED')} | {oc.count('VIOLATED')} | {oc.count('UNDECIDED')} | "
                     f"{np.median([x[1] for x in v]):.0f} | {np.median(fd) if fd else float('nan'):.0f} | {np.median([x[3] for x in v]):.1f} |")
    txt = "\n".join(lines) + "\n"
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / f"{fam}_summary.md").write_text(txt)
    print(txt)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "pac")
