"""Bounded exhaustive model of source -> CDC pipeline -> searchable destination
with interleaved verifier protocols.

SCOPE / HONESTY NOTE
  This is BOUNDED MODEL CHECKING by explicit-state enumeration of every
  interleaving (within the stated budgets) of: source commits, pipeline steps,
  at most one injected fault, auto-refresh, and the verifier's own atomic
  steps. It is NOT a general proof. It checks the protocol *as modelled*; the
  modelling assumptions are listed in the README. Integration
  experiments (real PostgreSQL / Elasticsearch) are separate.

Model, in brief
  Keys {0,1}; shard(k)=k, so a "PIT" over the index is two per-shard captures
  taken at different instants (Elasticsearch documents no cross-shard atomic
  cut for a PIT).
  Source: per-key row (gen, content, status) or None; per-key tombstone gen of
  the last delete. Every write (insert/update/delete) draws a fresh unique
  `gen`. gen is an identity token only -- no ordering is assumed.
  Pipeline event stages: queued -> pulled -> applied -> acked.
  Destination: `buf` (indexed, not searchable) and `vis` (searchable) per key;
  refresh(shard) copies buf->vis for that shard.
  Projection F(row) = content if status == PUB else absent.
"""
from __future__ import annotations

import json
import sys
from collections import defaultdict
from dataclasses import dataclass, field

KEYS = (0, 1)
PUB, DRAFT = "PUB", "DRAFT"


def shard(k):
    return k


def F(row):
    return row[1] if (row is not None and row[2] == PUB) else None


# ----------------------------------------------------------------------------
# State
# ----------------------------------------------------------------------------
@dataclass
class S:
    row: dict            # k -> (gen, content, status) | None
    tomb: dict           # k -> gen | None
    gen: int
    ntx: int             # transactions committed so far
    hist: list           # hist[n] = (frozen row, frozen tomb) after n commits
    ev: list             # events: dict(seq,k,doc,stage) stage in queued/pulled/applied/acked/dropped
    buf: dict            # k -> doc|None
    vis: dict            # k -> doc|None
    faults_left: int
    auto_left: int       # auto-refresh budget
    fence: bool          # pipeline fenced (no pull/apply)
    hold: int            # events with seq >= hold are not pulled (-1 = none)
    vp: int              # verifier program counter
    vlocal: dict         # verifier-collected observations
    trace: list
    round_marks: list = field(default_factory=list)
    locked: tuple = ()   # keys whose source rows are share-locked by the verifier (writers to them block)

    def clone(self):
        return S(dict(self.row), dict(self.tomb), self.gen, self.ntx, self.hist,
                 [dict(e) for e in self.ev], dict(self.buf), dict(self.vis),
                 self.faults_left, self.auto_left, self.fence, self.hold, self.vp,
                 {k: (dict(v) if isinstance(v, dict) else v) for k, v in self.vlocal.items()},
                 list(self.trace), list(self.round_marks), self.locked)

    def key(self):
        return (tuple(sorted(self.row.items())), tuple(sorted(self.tomb.items())), self.gen,
                self.ntx,
                tuple((e["seq"], e["stage"]) for e in self.ev),
                tuple(sorted(self.buf.items(), key=str)), tuple(sorted(self.vis.items(), key=str)),
                self.faults_left, self.auto_left, self.fence, self.hold, self.vp,
                json.dumps(self.vlocal, sort_keys=True, default=str), self.locked)


def freeze(row, tomb):
    return (tuple(sorted(row.items(), key=lambda kv: kv[0])),
            tuple(sorted(tomb.items(), key=lambda kv: kv[0])))


def initial_state(init, fault_budget, auto_budget):
    row = {k: None for k in KEYS}
    tomb = {k: None for k in KEYS}
    gen = 0
    buf, vis = {}, {}
    for k, (content, status) in init.items():
        gen += 1
        row[k] = (gen, content, status)
        buf[k] = vis[k] = F(row[k])
    for k in KEYS:
        buf.setdefault(k, None)
        vis.setdefault(k, None)
    return S(row, tomb, gen, 0, [freeze(row, tomb)], [], buf, vis, fault_budget, auto_budget,
             False, -1, 0, {}, [])


def src_token(row, tomb, k):
    r = row[k]
    return (r[0] if r else None, tomb[k])


# ----------------------------------------------------------------------------
# System actions
# ----------------------------------------------------------------------------
def apply_commit(s: S, txn):
    for op in txn:
        k = op[1]
        s.gen += 1
        if op[0] == "up":
            s.row[k] = (s.gen, op[2], op[3])
            doc = F(s.row[k])
        else:
            s.row[k] = None
            s.tomb[k] = s.gen
            doc = None
        s.ev.append({"seq": len(s.ev), "k": k, "doc": doc, "stage": "queued"})
    s.ntx += 1
    s.hist = s.hist + [freeze(s.row, s.tomb)]


def pull_ok(s: S, e, ordered):
    if s.fence or e["stage"] != "queued":
        return False
    if s.hold >= 0 and e["seq"] >= s.hold:
        return False
    if ordered:
        for p in s.ev:
            if p["seq"] < e["seq"] and p["k"] == e["k"] and p["stage"] in ("queued", "pulled", "applied"):
                return False
    return True


def system_actions(s: S, workload, cfg):
    acts = []
    if s.ntx < len(workload) and not any(op[1] in s.locked for op in workload[s.ntx]):
        acts.append(("COMMIT", s.ntx))
    for e in s.ev:
        sq = e["seq"]
        if pull_ok(s, e, not cfg["reorder"]):
            acts.append(("PULL", sq))
        if e["stage"] == "pulled" and not s.fence:
            acts.append(("APPLY", sq))
        if e["stage"] == "applied" and not s.fence:
            acts.append(("ACK", sq))
    if s.auto_left > 0:
        for sh in KEYS:
            acts.append(("AUTOREFRESH", sh))
    if s.faults_left > 0:
        for e in s.ev:
            sq = e["seq"]
            if "drop" in cfg["faults"] and e["stage"] in ("queued", "pulled"):
                acts.append(("F_DROP", sq))
            if "applyfail_ack" in cfg["faults"] and e["stage"] == "pulled":
                acts.append(("F_APPLYFAIL_ACK", sq))
            if "crash" in cfg["faults"] and e["stage"] == "applied":
                acts.append(("F_CRASH", sq))
        if "extra" in cfg["faults"]:
            for k in KEYS:
                acts.append(("F_EXTRA", k))
    return acts


def do_system(s: S, a, workload):
    n = s.clone()
    t, x = a
    n.trace.append(a)
    if t == "COMMIT":
        apply_commit(n, workload[x])
    elif t == "PULL":
        n.ev[x]["stage"] = "pulled"
    elif t == "APPLY":
        n.buf[n.ev[x]["k"]] = n.ev[x]["doc"]
        n.ev[x]["stage"] = "applied"
    elif t == "ACK":
        n.ev[x]["stage"] = "acked"
    elif t == "AUTOREFRESH":
        n.auto_left -= 1
        refresh(n, x)
    elif t == "F_DROP":
        n.faults_left -= 1
        n.ev[x]["stage"] = "dropped"
    elif t == "F_APPLYFAIL_ACK":
        n.faults_left -= 1
        n.ev[x]["stage"] = "acked"           # recorded success, nothing written
    elif t == "F_CRASH":
        n.faults_left -= 1
        n.ev[x]["stage"] = "queued"          # applied, ack lost, redelivered
    elif t == "F_EXTRA":
        n.faults_left -= 1
        n.buf[x] = "EXTRA"
    return n


def refresh(s: S, sh):
    for k in KEYS:
        if shard(k) == sh:
            s.vis[k] = s.buf[k]


# ----------------------------------------------------------------------------
# Ground truth helpers (use model-internal knowledge; never visible to verifiers)
# ----------------------------------------------------------------------------
def src_projection(row):
    return {k: F(row[k]) for k in KEYS}


def healthy_drain_state(s: S, upto):
    """What the destination converges to if every non-lost event with seq<upto
    is applied (in commit order, per key) and a refresh happens. Used to
    separate legitimate lag from a defect that no pending work can explain."""
    buf = dict(s.buf)
    for e in s.ev:
        if e["seq"] < upto and e["stage"] in ("queued", "pulled"):
            buf[e["k"]] = e["doc"]
    return buf


def defect_keys(s: S, upto=None):
    """Keys where, even after healthy completion of all pending (non-lost)
    work, destination != source-at-`upto`. `upto` = event count horizon."""
    if upto is None:
        upto = len(s.ev)
    # source after the first `upto` events == hist at the txn boundary; model
    # keeps one event per op and every txn here is single-op, so ntx==events.
    row, _ = s.hist[min(upto, len(s.hist) - 1)]
    srow = dict(row)
    want = {k: F(srow[k]) for k in KEYS}
    have = healthy_drain_state(s, upto)
    # A defect at the boundary = the SEARCHABLE view disagrees with the source AND no
    # pending, non-lost work explains it. A stale overwrite still queued behind a view
    # that currently agrees is a FUTURE defect, not one present at the boundary.
    return {k for k in KEYS if s.vis[k] != want[k] and have[k] != want[k]}


# ----------------------------------------------------------------------------
# Verifier protocols. Each is a list of atomic step names; steps mutate vlocal.
# ----------------------------------------------------------------------------
def v_step(s: S, name, workload, cfg):
    """Return new state if the verifier step is enabled, else None."""
    n = s.clone()
    vl = n.vlocal
    n.trace.append(("V", name))
    pit_open = "pit_t"  # per-round capture times
    if name.startswith("SNAP1") or name == "SNAP":
        vl["S1_row"] = dict(n.row)
        vl["S1_tomb"] = dict(n.tomb)
        vl["S1_ntx"] = n.ntx
    elif name == "SNAP2":
        vl["S2_row"] = dict(n.row)
        vl["S2_tomb"] = dict(n.tomb)
    elif name.startswith("SNAPB1_"):       # round-2 of bracket
        r = name[-1]
        vl[f"S1_row{r}"] = dict(n.row)
        vl[f"S1_tomb{r}"] = dict(n.tomb)
    elif name.startswith("SNAPB2_"):
        r = name[-1]
        vl[f"S2_row{r}"] = dict(n.row)
        vl[f"S2_tomb{r}"] = dict(n.tomb)
    elif name.startswith("REFRESH"):
        refresh(n, int(name[-1]))
    elif name.startswith("PIT"):
        sh = int(name[3])
        r = name.split("_")[1] if "_" in name else ""
        for k in KEYS:
            if shard(k) == sh:
                vl.setdefault(f"V{r}", {})[str(k)] = n.vis[k]
                # truth at the instant of capture (hidden from the verifier)
                vl.setdefault(f"truth_src{r}", {})[str(k)] = F(n.row[k])
                vl.setdefault(f"truth_defect{r}", {})[str(k)] = k in defect_keys(n)
                vl.setdefault(f"truth_defect_H{r}", {})[str(k)] = (
                    k in defect_keys(n, vl["H"]) if "H" in vl else None)
    elif name.startswith("LOCK"):          # hybrid: share-lock source row k (atomic with reading its committed state)
        k = int(name[4:])
        if n.row[k] is not None:           # PostgreSQL cannot row-lock an absent row: a missing key stays unlocked
            n.locked = tuple(sorted(set(n.locked) | {k}))
    elif name == "UNLOCK":
        n.locked = ()
    elif name == "READ_LEDGER":
        vl["acked"] = sorted(e["seq"] for e in n.ev if e["stage"] == "acked")
        vl["ledger_ev"] = {str(e["seq"]): e["k"] for e in n.ev}
    elif name == "POS_HOLD":               # baseline: take snapshot at head and hold events beyond
        vl["S1_row"] = dict(n.row)
        vl["S1_tomb"] = dict(n.tomb)
        vl["H"] = len(n.ev)
        n.hold = len(n.ev)
    elif name == "WAIT_LEDGER":            # enabled only when all events < H are acked
        if not all(e["stage"] == "acked" for e in n.ev if e["seq"] < vl["H"]):
            return None
    elif name == "FENCE":
        n.fence = True
    elif name == "UNFENCE":
        n.fence = False
        n.hold = -1
    elif name == "PAUSE_ONLY":             # incorrect baseline: pause intake, no alignment
        n.fence = True
    elif name == "DRAIN_GAP":              # grace assumption: healthy pipeline fully drained
        for e in n.ev:
            if e["stage"] in ("queued", "pulled", "applied") :
                return None
        if n.fence:
            return None
    else:
        raise ValueError(name)
    n.vp += 1
    return n


PROTOCOLS = {
    # naive live comparison
    "naive": ["SNAP", "PIT0", "PIT1"],
    # the earlier proposal: source snapshot + applied-event ledger + PIT, refresh after (scenario A order)
    "ledger_restricted": ["SNAP", "READ_LEDGER", "PIT0", "PIT1", "REFRESH0", "REFRESH1"],
    # incorrect "snapshot alignment": pause intake, snapshot at head, refresh, capture
    "pause_snapshot": ["PAUSE_ONLY", "SNAP", "REFRESH0", "REFRESH1", "PIT0", "PIT1", "UNFENCE"],
    # snapshot alignment done properly: snapshot at head H, hold >=H, wait until ledger acked all <H,
    # fence, refresh, capture, resume. Compare against source@H.
    "fence_align": ["POS_HOLD", "WAIT_LEDGER", "FENCE", "REFRESH0", "REFRESH1", "PIT0", "PIT1", "UNFENCE"],
    # proposed: bracket. S1 < refresh < PIT(shard-wise) < S2; no fence.
    "bracket_1": ["SNAP", "REFRESH0", "REFRESH1", "PIT0", "PIT1", "SNAP2"],
    # ablations / wrong orders
    "bracket_norefresh": ["SNAP", "PIT0", "PIT1", "SNAP2"],
    # ablation: stability token = application content/status (no unique per-write gen, no tombstone)
    "bracket_1_nogen": ["SNAP", "REFRESH0", "REFRESH1", "PIT0", "PIT1", "SNAP2"],
    # hybrid: bracket with a short per-key source row lock held from before S1 until after S2 (no destination/pipeline hold)
    "bracket_lock":    ["LOCK0", "LOCK1", "SNAP", "REFRESH0", "REFRESH1", "PIT0", "PIT1", "SNAP2", "UNLOCK"],
    "bracket_lock_k0": ["LOCK0", "SNAP", "REFRESH0", "REFRESH1", "PIT0", "PIT1", "SNAP2", "UNLOCK"],
    "bracket_snap2_early": ["SNAP", "REFRESH0", "REFRESH1", "SNAP2", "PIT0", "PIT1"],
    # two rounds separated by a grace/drain gap (Delta >= worst healthy lag)
    "bracket_2": ["SNAPB1_1", "REFRESH0", "REFRESH1", "PIT0_1", "PIT1_1", "SNAPB2_1",
                  "DRAIN_GAP",
                  "SNAPB1_2", "REFRESH0", "REFRESH1", "PIT0_2", "PIT1_2", "SNAPB2_2"],
}


# ----------------------------------------------------------------------------
# Verdicts
# ----------------------------------------------------------------------------
NOGEN = {"bracket_1_nogen"}   # protocols using an application-level token (content+status) instead of the unique write gen


def token(row, tomb, k, proto=None):
    r = row[k]
    if proto in NOGEN:
        return (r[1:] if r else None,)          # content/status only: no tombstone, no unique gen
    return (r[0] if r else None, tomb[k])


def verdict(proto, s: S):
    """Returns dict(overall, per_key{k: status}) from verifier-visible data only."""
    vl = s.vlocal
    per = {}
    if proto in ("naive", "pause_snapshot"):
        V = vl["V"]
        for k in KEYS:
            want = F(vl["S1_row"][k])
            per[k] = "VERIFIED" if V[str(k)] == want else "DIVERGENT"
        overall = "CONSISTENT" if all(v == "VERIFIED" for v in per.values()) else "DIVERGENT"
    elif proto == "ledger_restricted":
        V = vl["V"]
        acked = set(vl["acked"])
        # key is "checked" only if its latest source event so far is acked in the ledger.
        last = {}
        for sq, k in vl["ledger_ev"].items():
            last[k] = max(last.get(k, -1), int(sq))
        for k in KEYS:
            if k in last and last[k] not in acked:
                per[k] = "SKIPPED_PENDING"           # excluded from comparison
                continue
            want = F(vl["S1_row"][k])
            per[k] = "VERIFIED" if V[str(k)] == want else "DIVERGENT"
        overall = ("DIVERGENT" if any(v == "DIVERGENT" for v in per.values()) else "CONSISTENT")
    elif proto == "fence_align":
        V = vl["V"]
        for k in KEYS:
            want = F(vl["S1_row"][k])
            per[k] = "VERIFIED" if V[str(k)] == want else "DIVERGENT"
        overall = "CONSISTENT" if all(v == "VERIFIED" for v in per.values()) else "DIVERGENT"
    elif proto in ("bracket_1", "bracket_norefresh", "bracket_snap2_early", "bracket_1_nogen", "bracket_lock", "bracket_lock_k0"):
        V = vl["V"]
        for k in KEYS:
            t1 = token(vl["S1_row"], vl["S1_tomb"], k, proto)
            t2 = token(vl["S2_row"], vl["S2_tomb"], k, proto)
            if t1 != t2:
                per[k] = "UNRESOLVED_CHANGED"
            elif V[str(k)] == F(vl["S1_row"][k]):
                per[k] = "VERIFIED"
            else:
                per[k] = "UNRESOLVED_BEHIND"          # needs a second round to call divergent
        if all(v == "VERIFIED" for v in per.values()):
            overall = "CONSISTENT"
        else:
            overall = "INCONCLUSIVE"
    elif proto == "bracket_2":
        r1, r2 = {}, {}
        for r, out in (("1", r1), ("2", r2)):
            V = vl[f"V_{r}"] if f"V_{r}" in vl else vl["V" + r]
            for k in KEYS:
                t1 = token(vl[f"S1_row{r}"], vl[f"S1_tomb{r}"], k)
                t2 = token(vl[f"S2_row{r}"], vl[f"S2_tomb{r}"], k)
                if t1 != t2:
                    out[k] = ("CHANGED", t1)
                elif V[str(k)] == F(vl[f"S1_row{r}"][k]):
                    out[k] = ("VERIFIED", t1)
                else:
                    out[k] = ("BEHIND", t1)
        for k in KEYS:
            a, b = r1[k], r2[k]
            if b[0] == "VERIFIED":
                per[k] = "VERIFIED"
            elif b[0] == "BEHIND" and a[0] == "BEHIND" and a[1] == b[1]:
                per[k] = "DIVERGENT"                  # stuck beyond grace on an unchanged state
            else:
                per[k] = "INCONCLUSIVE"
        if all(v == "VERIFIED" for v in per.values()):
            overall = "CONSISTENT"
        elif any(v == "DIVERGENT" for v in per.values()):
            overall = "DIVERGENT"
        else:
            overall = "INCONCLUSIVE"
    else:
        raise ValueError(proto)
    return {"overall": overall, "per_key": per}


def audit(proto, s: S, vd):
    """Compare verdict to hidden ground truth. Returns list of violation tags."""
    vl = s.vlocal
    bad = []
    rnd = "2" if proto == "bracket_2" else ""
    V = vl["V" + rnd] if ("V" + rnd) in vl else vl["V_" + rnd]
    tsrc = vl.get("truth_src" + rnd)
    tdef = vl.get("truth_defect" + rnd)
    tdefH = vl.get("truth_defect_H" + rnd)
    per = vd["per_key"]
    for k in KEYS:
        st = per[k]
        key = str(k)
        if proto == "fence_align":
            # claim is about boundary H, not the PIT instant
            defect = bool(tdefH[key]) if tdefH else False
            if st == "VERIFIED" and V[key] != F(vl["S1_row"][k]):
                bad.append(("UNSOUND_VERIFIED", k))
            if st == "DIVERGENT" and not defect:
                bad.append(("FALSE_DIVERGENT", k))
            if st == "SKIPPED_PENDING" and defect:
                bad.append(("FALSE_CLEAN", k))
            continue
        if st == "VERIFIED" and V[key] != tsrc[key]:
            bad.append(("UNSOUND_VERIFIED", k))      # claimed agreement; dest != source at capture instant
        if st == "DIVERGENT" and not tdef[key]:
            bad.append(("FALSE_DIVERGENT", k))       # flagged but only lag explains it
        if st in ("VERIFIED", "SKIPPED_PENDING", "UNRESOLVED_CHANGED", "INCONCLUSIVE") and False:
            pass
        if st == "SKIPPED_PENDING" and tdef[key]:
            bad.append(("FALSE_CLEAN", k))           # excluded as 'pending' though a real defect exists
    for k in KEYS:
        if (tdefH if proto == "fence_align" else tdef) and (tdefH if proto == "fence_align" else tdef)[str(k)]:
            bad.append(("D:" + per[k], k))            # real defect present: what did the checker say?
    if vd["overall"] == "CONSISTENT":
        for k in KEYS:
            if per[k] == "SKIPPED_PENDING":
                bad.append(("SKIPPED_COUNTED_AS_CLEAN", k))
    return bad


# ----------------------------------------------------------------------------
# Exploration
# ----------------------------------------------------------------------------
def explore(proto, workload, init, cfg, fault_budget=0, auto_budget=2, stats=None):
    prog = PROTOCOLS[proto]
    root = initial_state(init, fault_budget, auto_budget)
    seen = set()
    results = defaultdict(lambda: None)   # tag -> shortest trace
    counts = defaultdict(int)
    n_terminal = 0
    stack = [root]
    while stack:
        s = stack.pop()
        k = s.key()
        if k in seen:
            continue
        seen.add(k)
        if s.vp >= len(prog):
            n_terminal += 1
            vd = verdict(proto, s)
            counts[("overall", vd["overall"])] += 1
            for tag in set(audit(proto, s, vd)):
                counts[tag[0]] += 1
                if results[tag[0]] is None or len(s.trace) < len(results[tag[0]]["trace"]):
                    results[tag[0]] = {"tag": tag, "trace": s.trace, "verdict": vd,
                                       "V": s.vlocal.get("V") or s.vlocal.get("V_2") or s.vlocal.get("V2"),
                                       "src": {kk: F(s.row[kk]) for kk in KEYS}}
            continue
        nxt = []
        for a in system_actions(s, workload, cfg):
            nxt.append(do_system(s, a, workload))
        vs = v_step(s, prog[s.vp], workload, cfg)
        if vs is not None:
            nxt.append(vs)
        if not nxt:
            # verifier blocked forever (e.g. WAIT_LEDGER never satisfied): timeout => INCONCLUSIVE
            n_terminal += 1
            counts[("overall", "INCONCLUSIVE_TIMEOUT")] += 1
            continue
        stack.extend(nxt)
    return {"states": len(seen), "terminals": n_terminal, "counts": dict(counts), "cex": dict(results)}


WORKLOADS = {
    # delete then reinsertion of the SAME content (ABA for version-as-token), plus a cross-shard write
    "del_reinsert": ([("del", 0)], [("up", 0, "a0", PUB)], [("up", 1, "b1", PUB)]),
    # predicate flip out and back in
    "pred_flip": ([("up", 0, "a1", DRAFT)], [("up", 0, "a2", PUB)], [("up", 1, "b1", DRAFT)]),
    # hot key updated repeatedly
    "hot_key": ([("up", 0, "a1", PUB)], [("up", 0, "a2", PUB)], [("up", 1, "b1", PUB)]),
}
INIT = {0: ("a0", PUB), 1: ("b0", PUB)}

FAULT_CFGS = {
    "none":          dict(faults=set(), reorder=False, fb=0),
    "drop":          dict(faults={"drop"}, reorder=False, fb=1),
    "applyfail_ack": dict(faults={"applyfail_ack"}, reorder=False, fb=1),
    "crash":         dict(faults={"crash"}, reorder=False, fb=1),
    "extra":         dict(faults={"extra"}, reorder=False, fb=1),
    "reorder":       dict(faults=set(), reorder=True, fb=0),
}


def main(argv):
    protos = argv[1].split(",") if len(argv) > 1 else list(PROTOCOLS)
    out = {}
    for proto in protos:
        for wl_name, wl in WORKLOADS.items():
            for fname, cfg in FAULT_CFGS.items():
                r = explore(proto, list(wl), INIT, cfg, fault_budget=cfg["fb"])
                out[f"{proto}|{wl_name}|{fname}"] = r
                viol = {k: v for k, v in r["counts"].items() if isinstance(k, str)}
                viol["overall"] = {k[1]: v for k, v in r["counts"].items() if isinstance(k, tuple)}
                print(f"{proto:20s} {wl_name:12s} {fname:14s} states={r['states']:6d} term={r['terminals']:6d} "
                      f"violations={viol}")
    return out


if __name__ == "__main__":
    res = main(sys.argv)
