"""Lag canaries for join-derived documents (E13). Both write ordinary rows in the source and watch for the new value to become
SEARCHABLE in the index. lag(t) = age of the oldest canary write that is not yet searchable (0 if none).
  ItemCanary: one title update of one of 8 private items every `period_s` (round robin): the write class of a single-row change.
  CatCanary : rename of a private category with 100 items once per `period_s`; done when the last 16 member items (by id, those
              enqueued last by a fan-out) show the new category name: the write class of a fan-out."""
from __future__ import annotations

import threading
import time

from . import schema as S
from .. import common as C


class _Canary(threading.Thread):
    def __init__(self, name):
        super().__init__(daemon=True, name=name)
        self.client = C.es()
        self.stop_ev = threading.Event()
        self.pending = []          # [(nonce, t_commit)], oldest first
        self.log = []              # (t, lag_s)
        self.errors = []
        self._seq = 0

    def lag_now(self):
        now = time.time()
        return max(0.0, now - self.pending[0][1]) if self.pending else 0.0

    def max_lag(self, t0, t1):
        v = [l for t, l in self.log if t0 <= t <= t1]
        return max(v) if v else float("inf")

    def stop(self):
        self.stop_ev.set()


class ItemCanary(_Canary):
    def __init__(self, period_s=0.25):
        super().__init__("item_canary")
        self.period = period_s
        self.ids = [S.ITEM_CAN_BASE + i for i in range(S.N_ITEM_CAN)]
        self.pending = {}          # id -> [(nonce, t)]

    def lag_now(self):
        now = time.time()
        return max((now - l[0][1] for l in self.pending.values() if l), default=0.0)

    def _observe(self):
        try:
            hits = self.client.search(index=S.INDEX, size=len(self.ids), query={"ids": {"values": [str(i) for i in self.ids]}},
                                      source_includes=["title"], request_timeout=5)["hits"]["hits"]
        except Exception as ex:
            self.errors.append(f"{type(ex).__name__}: {ex}"[:200]); return
        seen = {int(h["_id"]): h["_source"].get("title") for h in hits}
        for i, lst in list(self.pending.items()):
            cur = seen.get(i)
            for j, (nonce, _t) in enumerate(lst):
                if cur == nonce:
                    del lst[:j + 1]; break
            if not lst:
                del self.pending[i]
        self.log.append((time.time(), self.lag_now()))

    def run(self):
        c = C.pg()
        try:
            while not self.stop_ev.is_set():
                i = self.ids[self._seq % len(self.ids)]; self._seq += 1
                nonce = f"can-item-{i}-{self._seq}"
                try:
                    c.execute("UPDATE jitem SET title=%s WHERE id=%s", (nonce, i))
                    self.pending.setdefault(i, []).append((nonce, time.time()))
                except Exception as ex:
                    self.errors.append(f"{type(ex).__name__}: {ex}"[:200])
                self._observe()
                self.stop_ev.wait(self.period)
        finally:
            c.close(); self.client.close()


class CatCanary(_Canary):
    def __init__(self, period_s=1.0):
        super().__init__("cat_canary")
        self.period = period_s
        n = S.N_CAT_CAN
        self.tail = [str(S.CAT_CAN_BASE + j) for j in range(n - 16, n)]

    def _observe(self):
        try:
            hits = self.client.search(index=S.INDEX, size=len(self.tail), query={"ids": {"values": self.tail}},
                                      source_includes=["cat_name"], request_timeout=5)["hits"]["hits"]
        except Exception as ex:
            self.errors.append(f"{type(ex).__name__}: {ex}"[:200]); return
        names = {h["_source"].get("cat_name") for h in hits}
        if len(hits) == len(self.tail) and len(names) == 1:
            cur = next(iter(names))
            for j, (nonce, _t) in enumerate(self.pending):
                if cur == nonce:
                    del self.pending[:j + 1]; break
        self.log.append((time.time(), self.lag_now()))

    def run(self):
        c = C.pg()
        try:
            while not self.stop_ev.is_set():
                self._seq += 1
                nonce = f"can-cat-v{self._seq}"
                try:
                    c.execute("UPDATE jcat SET name=%s WHERE cat_id=%s", (nonce, S.CAT_CAN_CAT))
                    self.pending.append((nonce, time.time()))
                except Exception as ex:
                    self.errors.append(f"{type(ex).__name__}: {ex}"[:200])
                t_end = time.time() + self.period
                while time.time() < t_end and not self.stop_ev.is_set():
                    self._observe(); self.stop_ev.wait(0.25)
        finally:
            c.close(); self.client.close()
