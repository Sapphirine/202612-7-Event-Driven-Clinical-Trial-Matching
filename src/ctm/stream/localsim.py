"""A Spark-free stand-in for the streaming query, for tests and local checks.

It reproduces what ``transformWithState`` / ``transformWithStateInPandas`` do with the
:class:`~ctm.stream.processor.KeyProcessor` in event-time mode:

* micro-batches are given explicitly (lists of decoded messages, any
  interleaving of patients, ticks included);
* the watermark of batch k is ``max(event time seen in batches < k) - delay``
  (ticks count as ``ts + delay``, see ``ctm.stream.messages``);
* a row whose event time is <= the watermark of batch k-1 is dropped as late
  (counted), like Spark 4 does (it filters late rows with the previous batch's
  watermark, and "late" includes equality - observed: with delay 0, the rest of
  a same-second burst read after a no-data batch was dropped);
* per key: ``on_input`` first, then ``on_timer`` for keys whose timer is
  <= the watermark (a timer registered during the batch can fire in the same
  batch, as in Spark);
* after the last batch, empty batches run while the watermark moves.

The state is a dict of packed envelopes, so packing / unpacking is exercised too.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Iterable

from .messages import NO_TS_KINDS, is_tick
from .processor import Envelope, KeyProcessor


class LocalStream:
    def __init__(self, proc: KeyProcessor, delay_s: int = 0, compress_level: int = 1, offsets: bool = True):
        self.proc = proc
        self.offsets = offsets             # give messages Kafka-like offsets (_off), as the Spark job does
        self.offset = -1
        self.delay = delay_s
        self.level = compress_level
        self.state: dict[str, tuple] = {}
        self.timers: dict[str, int] = {}
        self.max_et: int | None = None     # max event time (seconds) seen so far
        self.prev_wm = 0                   # watermark of the previous batch (Spark's late-row filter)
        self.batch_id = 0
        self.rows: list[dict] = []
        self.dropped_late = 0

    def load_initial(self, envs: dict[str, Envelope]) -> None:
        for pid, env in envs.items():
            self.state[pid] = env.pack(self.level)
            if env.timer_ms is not None:
                self.timers[pid] = env.timer_ms

    def watermark_ms(self) -> int:
        return 0 if self.max_et is None else max(0, (self.max_et - self.delay) * 1000)

    def run_batch(self, msgs: Iterable[dict]) -> list[dict]:
        wm = self.watermark_ms()
        late_wm = self.prev_wm  # Spark filters late rows with the previous batch's watermark ...
        by_key: dict[str, list[dict]] = defaultdict(list)
        batch_max = None
        for m in msgs:
            self.offset += 1
            if m.get("kind") in NO_TS_KINDS:  # null event time: no watermark contribution, never late
                by_key[str(m["patient_id"])].append({**m, "_off": self.offset} if self.offsets else m)
                continue
            if self.offsets:
                m = {**m, "_off": self.offset}
            et = int(m["ts"]) + (self.delay if is_tick(m) else 0)
            batch_max = et if batch_max is None else max(batch_max, et)
            if is_tick(m):
                continue
            if late_wm > 0 and int(m["ts"]) * 1000 <= late_wm:  # ... and "late" includes equal
                self.dropped_late += 1
                continue
            by_key[str(m["patient_id"])].append(m)
        self.prev_wm = wm
        out: list[dict] = []
        for pid in sorted(by_key):
            env = Envelope.unpack(self.state[pid]) if pid in self.state else None
            r = self.proc.on_input(pid, env, by_key[pid], wm)
            self._store(pid, r)
            out += [{**x, "batch_id": self.batch_id} for x in r.rows]
        for pid in sorted(p for p, t in self.timers.items() if t <= wm):
            env = Envelope.unpack(self.state[pid])
            del self.timers[pid]
            r = self.proc.on_timer(pid, env, wm)
            self._store(pid, r)
            out += [{**x, "batch_id": self.batch_id} for x in r.rows]
        if batch_max is not None:
            self.max_et = batch_max if self.max_et is None else max(self.max_et, batch_max)
        self.batch_id += 1
        self.rows += out
        return out

    def _store(self, pid: str, r) -> None:
        if r.env is not None:
            self.state[pid] = r.env.pack(self.level)
        if r.timer_ms is None:
            self.timers.pop(pid, None)
        else:
            self.timers[pid] = r.timer_ms

    def drain(self, max_batches: int = 1000) -> None:
        """Run empty batches while the watermark still moves or timers are due."""
        for _ in range(max_batches):
            wm = self.watermark_ms()
            if not any(t <= wm for t in self.timers.values()):
                return
            self.run_batch([])



def spark_like_batches(records: list[tuple[int, dict]], partitions: int, max_per_batch: int) -> list[list[dict]]:
    """Split ``(partition, message)`` records (in produce order) into micro-batches like Spark's Kafka source
    with ``maxOffsetsPerTrigger``: each batch takes from every partition a share proportional to what that
    partition still has (floor, at least 1), so partitions advance together; the last batch takes the rest."""
    per = [[m for p, m in records if p == k] for k in range(partitions)]
    pos = [0] * partitions
    out = []
    while True:
        left = [len(per[k]) - pos[k] for k in range(partitions)]
        total = sum(left)
        if total == 0:
            return out
        batch = []
        for k in range(partitions):
            if left[k] <= 0:
                continue
            if total <= max_per_batch:
                take = left[k]
            else:
                pr = max_per_batch * left[k] / total
                take = min(left[k], int(pr) if pr >= 1 else 1)
            batch += per[k][pos[k]:pos[k] + take]
            pos[k] += take
        out.append(batch)
