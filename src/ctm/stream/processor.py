"""The per-key logic of the stateful streaming operator, without Spark.

Spark's ``transformWithStateInPandas`` calls, per patient key and micro-batch,
``handleInputRows`` (new events) and ``handleExpiredTimer`` (an event-time
timer passed the watermark). Both delegate to :class:`KeyProcessor`, which is a
pure function of (stored envelope, input, watermark) -> (new envelope, output
rows, timer to keep). The Spark adapter (``ctm.stream.spark_job``) only moves
the envelope in and out of a ``ValueState`` and registers / deletes the timer;
the tests drive the same class with a fake state and fake timers.

Envelope (the key's state)
--------------------------
``blob``      the patient blob of ``ctm.replay.step`` (stored as zlib-compressed JSON)
``timer_ms``  the event-time timer currently registered for the key (or None)
``pend``      events of the newest burst if it is not complete yet (see below)
``digests``   per tracked trial, a short hash of the pair summary last written to
              the sink (so a pair row is written only when it changed)

Ordering, bursts and time
-------------------------
* All events of a patient are in one Kafka partition (key = patient_id) in
  produce order, i.e. in time order. Inside a micro-batch the processor sorts
  a key's events by (ts, event_id) and groups them into bursts (one second).
* A burst may be cut by a micro-batch boundary. A burst is processed only when
  it is complete: it holds ``burst_n`` distinct events, or a later event of the
  patient arrived, or the watermark passed its second. Otherwise it waits in
  ``pend`` (and a timer one second after it makes sure it is processed).
* Duplicates (an ``event_id`` already in the patient's state or twice in the
  input) are dropped before the step. Events after the patient's death are
  ignored by the step (counted).
* A burst older than the patient's clock ("late": the clock already moved past
  it because of a timer) is still applied (the engine evaluates it at its
  clock) and counted; with a correct watermark delay this count is 0. Spark
  itself drops rows older than the watermark (``numRowsDroppedByWatermark``).
* Time: the engine fires every criterion / gate timer at its exact time when
  the patient's clock passes it (before a later burst, or in
  :meth:`KeyProcessor.on_timer` when the watermark passes it). So *when* a
  timer fires (which micro-batch) changes latency, never results.
"""

from __future__ import annotations

import hashlib
import json
import time
import zlib
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Mapping

from ctm.replay.rulesets import load_ruleset
from ctm.state import to_epoch

from .config import ProcessorConfig, repo_path
from .messages import burst_complete, group_bursts
from .session import (Outputs, TracingStepContext, finish_session, next_wakeup, pair_summaries,
                      start_session)

OUTPUT_COLUMNS = ("kind", "patient_id", "src", "seq", "nct_id", "criterion_id", "ts", "cohort", "from_status",
                  "to_status", "from_blocking", "to_blocking", "to_confirm", "trigger", "criteria", "event_id",
                  "event_kind", "event_code", "facts_hash", "payload")
OUTPUT_DDL = ("kind string, patient_id string, src string, seq int, nct_id string, criterion_id string, ts long, "
              "cohort string, from_status string, to_status string, from_blocking int, to_blocking int, "
              "to_confirm int, trigger string, criteria string, event_id string, event_kind string, "
              "event_code string, facts_hash string, payload string")
STATE_DDL = "blob binary, timer_ms long, pend string, digests string"


# ------------------------------------------------------------------ envelope


def pack_blob(blob: Mapping[str, Any], level: int = 1) -> bytes:
    raw = json.dumps(blob, separators=(",", ":")).encode()
    return zlib.compress(raw, level) if level > 0 else raw


def unpack_blob(data: bytes) -> dict:
    if data[:1] == b"{":
        return json.loads(data)
    return json.loads(zlib.decompress(data))


@dataclass
class Envelope:
    blob: dict
    timer_ms: int | None = None
    pend: list[dict] = field(default_factory=list)
    digests: dict[str, str] = field(default_factory=dict)

    def pack(self, level: int = 1) -> tuple:
        return (pack_blob(self.blob, level), -1 if self.timer_ms is None else int(self.timer_ms),
                json.dumps(self.pend, separators=(",", ":")) if self.pend else "",
                json.dumps(self.digests, separators=(",", ":")))

    @classmethod
    def unpack(cls, t: tuple) -> "Envelope":
        blob, timer_ms, pend, digests = t
        return cls(unpack_blob(bytes(blob)), None if timer_ms is None or timer_ms < 0 else int(timer_ms),
                   json.loads(pend) if pend else [], json.loads(digests) if digests else {})


def digest(summary: Mapping[str, Any]) -> str:
    return hashlib.blake2b(json.dumps(summary, sort_keys=True, separators=(",", ":")).encode(),
                           digest_size=8).hexdigest()


# ------------------------------------------------------------------ context cache

_CTX: dict[str, TracingStepContext] = {}


def build_context(cfg: ProcessorConfig) -> TracingStepContext:
    """The step context, built once per Python process (rules file read once)."""
    key = json.dumps(cfg.to_dict(), sort_keys=True)
    ctx = _CTX.get(key)
    if ctx is None:
        e = cfg.engine
        rs = load_ruleset(repo_path(e.rules), repo_path(e.trials) if e.trials else None, repo_path(e.manifest))
        ctx = TracingStepContext.build(rs, e.gate, (to_epoch(e.window_start), to_epoch(e.window_end)),
                                       use_timers=e.use_timers, lazy_text=e.lazy_text,
                                       untrack_at_death=e.untrack_at_death, judge_hash=cfg.judge_hash)
        _CTX[key] = ctx
    return ctx


# ------------------------------------------------------------------ processor


@dataclass
class Result:
    env: Envelope | None
    rows: list[dict]
    timer_ms: int | None   # the timer the key should have after this call (None = none)


class KeyProcessor:
    def __init__(self, cfg: ProcessorConfig, ctx: TracingStepContext | None = None):
        self.cfg = cfg
        self.ctx = ctx or build_context(cfg)
        self.horizon = to_epoch(cfg.horizon) if cfg.horizon else None
        self.pure = cfg.step_mode == "pure"

    # -- entry points ---------------------------------------------------------

    def on_input(self, pid: str, env: Envelope | None, events: list[dict], watermark_ms: int) -> Result:
        """New events of one patient in this micro-batch (any order; ``ts`` epoch seconds)."""
        t0 = time.perf_counter()
        wm_s = self._wm(watermark_ms)
        extra = Counter()
        if env is None:  # a patient the initial state did not know: start empty at its first event
            from .session import initial_blob
            first = min(int(e["ts"]) for e in events)
            blob, out0 = initial_blob(self.ctx, {"patient_id": pid}, [], first)
            env = Envelope(blob)
            extra["unknown_patients"] += 1
        else:
            out0 = None
        s = start_session(self.ctx, env.blob, pure=self.pure)
        fresh = []
        for e in list(env.pend) + list(events):
            if s.has_event(str(e["event_id"])):
                extra["duplicates"] += 1
            else:
                fresh.append(e)
        groups = group_bursts(fresh)
        extra["duplicates"] += len(fresh) - sum(len(b) for _, b in groups)
        pend: list[dict] = []
        kts: list[int] = []
        for i, (ts, b) in enumerate(groups):
            if not burst_complete(ts, b, i < len(groups) - 1, wm_s):
                pend = b
                break
            if ts < s.clock():
                extra["late_bursts"] += 1
                extra["late_events"] += len(b)
            s.burst(b)
            extra["bursts"] += 1
            extra["events_in"] += len(b)
            kts += [int(e["_kts"]) for e in b if e.get("_kts") is not None]
        self._advance(s, wm_s, pend)
        return self._finish(s, env, pend, kts, extra, "i", t0, out0)

    def on_timer(self, pid: str, env: Envelope | None, watermark_ms: int) -> Result:
        """The key's event-time timer expired (watermark passed it)."""
        t0 = time.perf_counter()
        if env is None:
            return Result(None, [], None)
        wm_s = self._wm(watermark_ms)
        s = start_session(self.ctx, env.blob, pure=self.pure)
        extra = Counter(timer_calls=1)
        pend = list(env.pend)
        kts: list[int] = []
        if pend:
            ts = int(pend[0]["ts"])
            if burst_complete(ts, pend, False, wm_s):
                s.burst(pend)
                extra["bursts"] += 1
                extra["events_in"] += len(pend)
                extra["bursts_completed_by_watermark"] += 1
                kts += [int(e["_kts"]) for e in pend if e.get("_kts") is not None]
                pend = []
        self._advance(s, wm_s, pend)
        return self._finish(s, env, pend, kts, extra, "t", t0, None)

    # -- internals ------------------------------------------------------------

    @staticmethod
    def _wm(watermark_ms: int | None) -> int | None:
        if watermark_ms is None or watermark_ms <= 0:
            return None
        return int(watermark_ms) // 1000

    def _advance(self, s, wm_s: int | None, pend: list[dict]) -> None:
        """Move the patient to the watermark (never past the horizon or a waiting burst)."""
        if wm_s is None:
            return
        target = wm_s
        if self.horizon is not None:
            target = min(target, self.horizon)
        if pend:
            target = min(target, int(pend[0]["ts"]))
        if target > s.clock():
            s.advance(target)

    def _finish(self, s, env: Envelope, pend: list[dict], kts: list[int], extra: Counter, src: str,
                t0: float, out0: Outputs | None) -> Result:
        blob = s.blob()
        out = finish_session(s)
        if out0 is not None:  # unknown patient: its (empty) initial load
            out.changes[:0] = out0.changes
            out.judge[:0] = out0.judge
            out.counters.update({"init_" + k if not k.startswith("init_") else k: v
                                 for k, v in out0.counters.items()})
        rows: list[dict] = []
        pid = s.pid
        seq = 0
        for r in out.changes:
            rows.append({"kind": "change", "src": src, "seq": seq, **r})
            seq += 1
        for r in out.judge:
            rows.append({"kind": "judge", "src": src, "seq": seq, **r})
            seq += 1
        # pair rows: every tracked pair whose summary changed, and pairs dropped (death)
        summ = pair_summaries(self.ctx, blob)
        last_change = {}
        for r in out.changes:
            last_change[r["nct_id"]] = (r["ts"], r)
        digests = dict(env.digests)
        n_pairs = 0
        for nct, sm in summ.items():
            d = digest(sm)
            if digests.get(nct) != d:
                digests[nct] = d
                rows.append(self._pair_row(pid, s.cohort, nct, sm, True, blob["clock"], last_change.get(nct),
                                           src, seq))
                seq += 1
                n_pairs += 1
        # dropped: tracked before (in digests) or reported in this session, and not tracked now. The second case
        # is a pair admitted and dropped (death) inside the same micro-batch: it never had a summary.
        for nct in sorted((set(digests) | set(last_change)) - set(summ)):
            digests.pop(nct, None)
            lc = last_change.get(nct)
            sm = {"status": lc[1]["to_status"] if lc else "ineligible", "deceased": True,
                  "blocking": lc[1]["to_blocking"] if lc else None}
            rows.append(self._pair_row(pid, s.cohort, nct, sm, False, blob["clock"], lc, src, seq))
            seq += 1
            n_pairs += 1
        # timer to keep: next criterion/gate timer (not past the horizon), or 1 s after a waiting burst
        want = []
        nw = next_wakeup(blob)
        if nw is not None and (self.horizon is None or nw <= self.horizon):
            want.append(nw * 1000)
        if pend:
            want.append((int(pend[0]["ts"]) + 1) * 1000)
        timer_ms = min(want) if want else None
        c = out.counters
        c.update(extra)
        c["pair_rows"] += n_pairs
        c["keys"] += 1
        c["pending_events"] += len(pend)
        c["step_us"] += int((time.perf_counter() - t0) * 1e6)
        stat = {"kind": "stat", "patient_id": pid, "src": src, "seq": seq, "ts": blob["clock"],
                "payload": json.dumps({"c": dict(c), "kts": kts}, separators=(",", ":"))}
        rows.append(stat)
        return Result(Envelope(blob, timer_ms, pend, digests), rows, timer_ms)

    @staticmethod
    def _pair_row(pid, cohort, nct, sm, tracked, clock, lc, src, seq) -> dict:
        payload = dict(sm)
        payload["tracked"] = tracked
        if lc is not None:
            payload["last_change_ts"] = lc[0]
        return {"kind": "pair", "patient_id": pid, "cohort": cohort, "nct_id": nct, "src": src, "seq": seq,
                "ts": clock, "to_status": sm.get("status"), "to_blocking": sm.get("blocking"),
                "to_confirm": sm.get("to_confirm"),
                "payload": json.dumps(payload, separators=(",", ":"))}


def initial_envelope(ctx: TracingStepContext, cfg: ProcessorConfig, record: Mapping[str, Any],
                     history: list[dict], as_of: int) -> tuple[Envelope, list[dict]]:
    """Initial state of one patient (history applied, initial evaluation at ``as_of``) and its rows."""
    from .session import initial_blob

    t0 = time.perf_counter()
    blob, out = initial_blob(ctx, record, history, as_of)
    pid = blob["engine"]["patient_id"]
    cohort = (blob["engine"]["state"].get("patient") or {}).get("cohort")
    rows: list[dict] = []
    seq = 0
    for r in out.changes:
        rows.append({"kind": "change", "src": "b", "seq": seq, **r})
        seq += 1
    for r in out.judge:
        rows.append({"kind": "judge", "src": "b", "seq": seq, **r})
        seq += 1
    digests = {}
    for nct, sm in pair_summaries(ctx, blob).items():
        digests[nct] = digest(sm)
        rows.append(KeyProcessor._pair_row(pid, cohort, nct, sm, True, blob["clock"], (blob["clock"], None), "b",
                                           seq))
        seq += 1
    horizon = to_epoch(cfg.horizon) if cfg.horizon else None
    nw = next_wakeup(blob)
    timer_ms = nw * 1000 if nw is not None and (horizon is None or nw <= horizon) else None
    c = out.counters
    c["history_events"] += len(history)
    c["keys"] += 1
    c["step_us"] += int((time.perf_counter() - t0) * 1e6)
    rows.append({"kind": "stat", "patient_id": pid, "src": "b", "seq": seq, "ts": blob["clock"],
                 "payload": json.dumps({"c": dict(c), "kts": []}, separators=(",", ":"))})
    return Envelope(blob, timer_ms, [], digests), rows
