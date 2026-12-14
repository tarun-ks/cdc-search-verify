#!/usr/bin/env python
"""Empirical probe (an OBSERVATION, not a proof): is an Elasticsearch PIT opened right after _refresh a prefix-cut of a
sequentially acknowledged write stream spread over shards?
A writer indexes docs 1,2,3,... one at a time (each acknowledged before the next) with routing that alternates shards.
A prober repeatedly does _refresh -> open PIT -> scan ids. If the PIT were one atomic instant for all shards, the visible
ids would always be a prefix {1..m}. A 'gap' (id j absent while some i>j present) means the shard readers were not at the
same instant w.r.t. the write stream. Output: results/raw/probe_pit_cut.json"""
import json, sys, threading, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cdcverify import common as C

IDX = "probe_pit"
cl = C.es()
if cl.indices.exists(index=IDX):
    cl.indices.delete(index=IDX)
cl.indices.create(index=IDX, settings={"number_of_shards": 4, "number_of_replicas": 0, "refresh_interval": "-1"},
                  mappings={"properties": {"n": {"type": "long"}}})
stop = threading.Event(); counter = [0]


def writer():
    c = C.es(); i = 0
    while not stop.is_set():
        i += 1
        c.index(index=IDX, id=str(i), routing=str(i % 4), document={"n": i}, refresh=False)
        counter[0] = i


t = threading.Thread(target=writer, daemon=True); t.start()
time.sleep(0.5)
trials, gaps, examples, widths = 0, 0, [], []
t_end = time.time() + 40
while time.time() < t_end:
    cl.indices.refresh(index=IDX)
    pit = cl.open_point_in_time(index=IDX, keep_alive="1m")["id"]
    ids, after = set(), None
    while True:
        kw = dict(size=10000, pit={"id": pit, "keep_alive": "1m"}, sort=[{"_shard_doc": "asc"}], source=False, track_total_hits=False)
        if after: kw["search_after"] = after
        hits = cl.search(**kw)["hits"]["hits"]
        if not hits: break
        ids |= {int(h["_id"]) for h in hits}; after = hits[-1]["sort"]
    cl.close_point_in_time(id=pit)
    trials += 1
    m = max(ids) if ids else 0
    missing = [i for i in range(max(1, m - 200), m) if i not in ids]
    widths.append(m - len(ids) if ids else 0)
    if missing:
        gaps += 1
        if len(examples) < 5: examples.append({"max_visible": m, "missing_below_max": missing[:10]})
stop.set(); t.join(5)
out = {"trials": trials, "trials_with_gap": gaps, "gap_fraction": gaps / max(trials, 1), "examples": examples,
       "writes_total": counter[0], "shards": 4, "es": "8.19.3 single node",
       "reading": "gap_fraction>0 shows PIT-after-refresh is NOT an atomic cross-shard cut of the acknowledged write order (observation only)"}
C.write_json(Path(__file__).resolve().parents[1] / "results" / "raw" / "probe_pit_cut.json", out)
print(json.dumps(out, indent=1))
cl.indices.delete(index=IDX)
