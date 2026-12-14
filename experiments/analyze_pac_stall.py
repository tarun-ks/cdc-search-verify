"""Stall-cycle view of the pac family (P11): the median table hides it. Cycle 2 of pac_p0_stall starts at t=17 s, inside the 16-22 s stall.
Rows of kind 'pac' come in groups of three (n = 300, 3000, 20000) per cycle, in order; the second group is the stall cycle."""
import glob
import json
import sys

fam = sys.argv[1] if len(sys.argv) > 1 else "pac"
print("| run | n | verified | divergent (all false: no defects exist) | un-bracketed mismatches | UCB bracketed | UCB un-bracketed |")
print("|---|---|---|---|---|---|---|")
for f in sorted(glob.glob(f"results/raw/{fam}_{fam}_p0_stall_bracket_pac_s*.json")):
    d = json.load(open(f))
    rows = [r for r in d["verifier_rounds"] if r.get("kind") == "pac"]
    cyc = rows[3:6]
    for r in cyc:
        print(f"| {f.split('_s')[-1][:-5]} | {r['n']} | {r['verified']} | {r['divergent']} | {r['first_round_unverified']} | "
              f"{r['ucb_bad']:.2e} | {r['ucb_naive']:.2e} |")
