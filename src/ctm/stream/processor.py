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

Judge answers (``ProcessorConfig.async_judge``)
-----------------------------------------------
* A text criterion without an accepted answer is ``unknown`` ("awaiting model"); the engine emits a
  request once per (criterion, facts hash) (output rows ``kind = "judge"`` with the request id in
  ``payload`` and the fact view, zlib JSON, in ``data``).
* Answers come back as messages on the same topic and key (``kind = "judge_answer"``, no ``ts``: a null
  event time, so they neither move the watermark nor count as late). The processor takes a key's
  messages in Kafka offset order (``_off``): an answer is applied at the patient's clock when it is
  reached, i.e. after the bursts before it in the log; behind an incomplete burst it waits in ``pend``.
  Consecutive answers (nothing between them) are applied in one engine call.
* Every answer is logged (output rows ``kind = "answer"``): outcome (applied | stale | duplicate |
  untracked), the number of bursts applied before it (``after_bursts``), the clock (``ts``) and its group.
  That log is the schedule with which the offline replay reproduces the stream (jobs/06 ``--judge schedule``).

Demo traces
-----------
A burst that contains a record sent by the live demo controls (event id prefix ``demo-``,
``ctm.stream.messages.DEMO_EVENT_PREFIX``) additionally gets one output row ``kind = "trace"``: how many
criteria the dependency index selected for the burst's keys (of all criteria, and of the patient's tracked
ones), how many evaluations ran, the status changes and the judge requests the burst caused, and the wall
time. The step itself is the same call as for every other burst; other bursts get no trace row.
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
from .messages import burst_complete, is_demo_event
from .session import (Outputs, TracingStepContext, finish_session, next_wakeup, pair_summaries,
                      start_session)

OUTPUT_COLUMNS = ("kind", "patient_id", "src", "seq", "nct_id", "criterion_id", "ts", "cohort", "from_status",
                  "to_status", "from_blocking", "to_blocking", "to_confirm", "trigger", "criteria", "event_id",
                  "event_kind", "event_code", "facts_hash", "payload", "data")
OUTPUT_DDL = ("kind string, patient_id string, src string, seq int, nct_id string, criterion_id string, ts long, "
              "cohort string, from_status string, to_status string, from_blocking int, to_blocking int, "
              "to_confirm int, trigger string, criteria string, event_id string, event_kind string, "
              "event_code string, facts_hash string, payload string, data binary")
STATE_DDL = "blob binary, timer_ms long, pend string, digests string"
ANSWER_KIND = "judge_answer"
VIEW_KIND = "view_request"   # batch drain: "send me the fact view of (criterion, facts_hash)"; changes nothing


def order_items(items: list[dict]) -> list[dict]:
    """Messages of one key in arrival order: by Kafka offset when known; else events by (ts, event_id), then
    answers (the order the tests and the offline replay use)."""
    if items and all(x.get("_off") is not None for x in items):
        return sorted(items, key=lambda x: int(x["_off"]))
    ev = sorted((x for x in items if x.get("kind") != ANSWER_KIND), key=lambda e: (int(e["ts"]), str(e["event_id"])))
    return ev + [x for x in items if x.get("kind") == ANSWER_KIND]


def strip_internal(a: Mapping[str, Any]) -> dict:
    """An answer message without the stream's bookkeeping fields."""
    return {k: v for k, v in a.items() if not k.startswith("_") and k != "kind"}


def pack_facts(facts: Mapping[str, Any] | None) -> bytes | None:
    return None if facts is None else zlib.compress(json.dumps(facts, separators=(",", ":")).encode(), 6)


def unpack_facts(data: bytes | None) -> dict | None:
    return None if data is None else json.loads(zlib.decompress(bytes(data)))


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
    pend: list[dict] = field(default_factory=list)   # waiting messages (an incomplete burst, answers behind it)
    digests: dict[str, str] = field(default_factory=dict)
    nb: int = 0                                      # bursts applied so far (where answers land, for the log)

    def pack(self, level: int = 1) -> tuple:
        if self.nb:
            pend = json.dumps({"q": self.pend, "nb": self.nb}, separators=(",", ":"))
        else:
            pend = json.dumps(self.pend, separators=(",", ":")) if self.pend else ""
        return (pack_blob(self.blob, level), -1 if self.timer_ms is None else int(self.timer_ms), pend,
                json.dumps(self.digests, separators=(",", ":")))

    @classmethod
    def unpack(cls, t: tuple) -> "Envelope":
        blob, timer_ms, pend, digests = t
        p = json.loads(pend) if pend else []
        q, nb = (p["q"], int(p["nb"])) if isinstance(p, dict) else (p, 0)
        return cls(unpack_blob(bytes(blob)), None if timer_ms is None or timer_ms < 0 else int(timer_ms),
                   q, json.loads(digests) if digests else {}, nb)


def judge_out_row(r: Mapping[str, Any], src: str, seq: int) -> dict:
    """A judge-request output row: request id and kind in ``payload``, the fact view (zlib JSON) in ``data``."""
    row = {"kind": "judge", "src": src, "seq": seq,
           **{k: r.get(k) for k in ("patient_id", "nct_id", "criterion_id", "ts", "trigger", "facts_hash")}}
    if r.get("request_id") is not None:
        row["payload"] = json.dumps({"request_id": r["request_id"], "criterion_kind": r.get("criterion_kind")},
                                    separators=(",", ":"))
        row["data"] = pack_facts(r.get("facts"))
    return row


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
                                       untrack_at_death=e.untrack_at_death, judge_hash=cfg.judge_hash,
                                       async_judge=cfg.async_judge, facts_view=cfg.facts_view)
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
        self._traces: list[dict] = []   # demo traces of the current call (see "Demo traces" above)

    # -- entry points ---------------------------------------------------------

    def on_input(self, pid: str, env: Envelope | None, items: list[dict], watermark_ms: int) -> Result:
        """New messages of one patient in this micro-batch: events (``ts`` epoch seconds) and judge answers
        (``kind == "judge_answer"``). With ``_off`` (Kafka offset) they are taken in offset order;
        without it, events are taken in (ts, event_id) order and answers after them."""
        t0 = time.perf_counter()
        self._traces = []
        wm_s = self._wm(watermark_ms)
        extra = Counter()
        views = [x for x in items if x.get("kind") == VIEW_KIND]
        if views:
            items = [x for x in items if x.get("kind") != VIEW_KIND]
            if not items:
                return self._views_only(pid, env, views, t0)
        events = [x for x in items if x.get("kind") != ANSWER_KIND]
        if env is None:  # a patient the initial state did not know: start empty at its first event
            if not events:  # only answers for an unknown patient: nothing to apply them to
                extra["answers_received"] += len(items)
                extra["answers_untracked"] += len(items)
                return Result(None, [self._stat_row(pid, "i", 0, None, Counter(extra, keys=1), [])], None)
            from .session import initial_blob
            first = min(int(e["ts"]) for e in events)
            blob, out0 = initial_blob(self.ctx, {"patient_id": pid}, [], first)
            env = Envelope(blob)
            extra["unknown_patients"] += 1
        else:
            out0 = None
        s = start_session(self.ctx, env.blob, pure=self.pure)
        log: list[dict] = []
        queue = list(env.pend) + order_items(items)
        pend, kts, nb = self._drain(s, queue, wm_s, extra, log, env.nb)
        self._advance(s, wm_s, pend)
        res = self._finish(s, env, pend, kts, extra, "i", t0, out0, log, nb)
        if views:  # after the step: views of the state as it now is (read only)
            res.rows[-1:-1] = self._view_rows(s, pid, views, len(res.rows) - 1)
            res.rows[-1]["seq"] = len(res.rows) - 1
        return res

    def _views_only(self, pid: str, env: Envelope | None, views: list[dict], t0: float) -> Result:
        """Only fact-view requests for this key: answer them without touching the state (no step, no advance,
        so the state is exactly what it was)."""
        c = Counter(keys=1, view_requests=len(views))
        if env is None:
            rows = [{"kind": "view", "patient_id": pid, "src": "i", "seq": i, "criterion_id": v.get("criterion_id"),
                     "facts_hash": v.get("facts_hash"), "trigger": "untracked"} for i, v in enumerate(views)]
            return Result(None, rows + [self._stat_row(pid, "i", len(rows), None, c, [])], None)
        s = start_session(self.ctx, env.blob, pure=self.pure)
        rows = self._view_rows(s, pid, views, 0)
        c["step_us"] += int((time.perf_counter() - t0) * 1e6)
        rows.append(self._stat_row(pid, "i", len(rows), s.clock(), c, []))
        return Result(env, rows, env.timer_ms)

    def _view_rows(self, s, pid: str, views: list[dict], seq0: int) -> list[dict]:
        out = []
        for i, v in enumerate(views):
            st, view = s.fact_view_for(str(v["criterion_id"]), str(v["facts_hash"]),
                                       int(v["as_of"]) if v.get("as_of") is not None else None)
            out.append({"kind": "view", "patient_id": pid, "src": "i", "seq": seq0 + i,
                        "criterion_id": v["criterion_id"], "facts_hash": v["facts_hash"], "trigger": st,
                        "data": pack_facts(view) if view is not None else None})
        return out

    def on_timer(self, pid: str, env: Envelope | None, watermark_ms: int) -> Result:
        """The key's event-time timer expired (watermark passed it)."""
        t0 = time.perf_counter()
        self._traces = []
        if env is None:
            return Result(None, [], None)
        wm_s = self._wm(watermark_ms)
        s = start_session(self.ctx, env.blob, pure=self.pure)
        extra = Counter(timer_calls=1)
        log: list[dict] = []
        pend, kts, nb = self._drain(s, list(env.pend), wm_s, extra, log, env.nb, by_timer=True)
        self._advance(s, wm_s, pend)
        return self._finish(s, env, pend, kts, extra, "t", t0, None, log, nb)

    def _drain(self, s, queue: list[dict], wm_s: int | None, extra: Counter, log: list[dict], nb: int,
               by_timer: bool = False) -> tuple[list[dict], list[int], int]:
        """Process the queue in order: bursts (when complete) and answers (behind an incomplete burst they wait).

        Returns (what still waits, Kafka timestamps of the events applied, bursts applied so far)."""
        cur: list[dict] = []        # events of the current, maybe incomplete, burst (one second)
        waiting: list[dict] = []    # answers that arrived after ``cur`` started
        grp: list[dict] = []        # consecutive answers with nothing between them: applied in one call
        kts: list[int] = []
        seen: set[str] = set()

        def flush():
            if grp:
                self._apply_answers(s, list(grp), extra, log, nb)
                grp.clear()

        def run_burst():
            nonlocal nb, cur, waiting
            b = sorted(cur, key=lambda e: str(e["event_id"]))
            ts = int(b[0]["ts"])
            if ts < s.clock():
                extra["late_bursts"] += 1
                extra["late_events"] += len(b)
            nb += 1
            probe = self._trace_begin(s, b) if any(is_demo_event(e) for e in b) else None
            s.burst(b)
            if probe is not None:
                self._traces.append(self._trace_end(s, probe, b))
            extra["bursts"] += 1
            extra["events_in"] += len(b)
            if by_timer:
                extra["bursts_completed_by_watermark"] += 1
            kts.extend(int(e["_kts"]) for e in b if e.get("_kts") is not None)
            cur, w = [], waiting
            waiting = []
            if w:
                self._apply_answers(s, w, extra, log, nb)

        for x in queue:
            if x.get("kind") == ANSWER_KIND:
                if cur:
                    waiting.append(x)
                else:
                    grp.append(x)
                continue
            flush()
            eid = str(x["event_id"])
            if eid in seen or s.has_event(eid):
                extra["duplicates"] += 1
                continue
            if cur and int(x["ts"]) != int(cur[0]["ts"]):
                run_burst()  # a later event of the patient: the previous burst is complete
            seen.add(eid)
            cur.append(x)
            if burst_complete(int(x["ts"]), cur, False, None):  # burst_n reached
                run_burst()
        if cur and burst_complete(int(cur[0]["ts"]), cur, False, wm_s):
            run_burst()
        flush()
        return cur + waiting, kts, nb

    def _apply_answers(self, s, group: list[dict], extra: Counter, log: list[dict], nb: int) -> None:
        """Apply consecutive judge answers in one call at the patient's clock; log where, in which group and
        with what outcome (the schedule an offline replay needs to reproduce this)."""
        clean = [strip_internal(a) for a in group]
        n0 = len(s.out.changes)
        outcomes = s.answers(clean)
        g = group[0].get("_off")
        # the status changes of this call point back to their answers (web pages: "changed by which answer")
        rid = {c.get("criterion_id"): c.get("request_id") for c, o in zip(clean, outcomes) if o == "applied"}
        for row in s.out.changes[n0:]:
            reqs = [rid[c] for c in (row.get("criteria") or "").split("|") if rid.get(c)]
            row["payload"] = json.dumps({"answer_grp": g, "answer_requests": reqs}, separators=(",", ":"))
        for a, c, o in zip(group, clean, outcomes):
            extra["answer_outcome_" + o] += 1
            log.append({"answer": c, "after_bursts": nb, "at": s.clock(), "outcome": o, "kts": a.get("_kts"),
                        "off": a.get("_off"), "grp": g})

    # -- demo traces (read-only bookkeeping around one burst) --------------------

    def _trace_begin(self, s, burst: list[dict]) -> dict | None:
        """Before a burst with a demo record: what the dependency index selects for the burst's keys."""
        eng = s.eng
        if eng is None:  # pure mode: no engine kept between bursts, no trace
            return None
        from ctm.rules.keys import event_key

        keys = set()
        for e in burst:
            try:
                keys.add(event_key(e))
            except (KeyError, ValueError):
                continue
        tracked = eng._tracked_cids.get(s.pid, set())
        if "demo:death" in keys:
            selected = set(tracked)
        else:
            selected = set()
            for k in keys:
                selected |= self.ctx.index.lookup(k)
        return {"t0": time.perf_counter(), "keys": sorted(keys), "selected_index": len(selected),
                "selected_tracked": len(selected & tracked), "tracked": len(tracked),
                "evals0": eng.counters.criterion_evaluations, "changes0": len(s.out.changes),
                "judge0": len(s.tr.judge)}

    def _trace_end(self, s, p: dict, burst: list[dict]) -> dict:
        eng = s.eng
        reqs = []
        for it in s.tr.judge[p["judge0"]:]:
            extra = it[6] if len(it) > 6 else {}
            reqs.append({"nct_id": it[1], "criterion_id": it[2], "facts_hash": it[5],
                         "request_id": extra.get("request_id")})
        changes = [{"nct_id": c.get("nct_id"), "from_status": c.get("from_status"), "to_status": c.get("to_status"),
                    "from_blocking": c.get("from_blocking"), "to_blocking": c.get("to_blocking"),
                    "criteria": c.get("criteria")} for c in s.out.changes[p["changes0"]:]]
        demo = [e for e in burst if is_demo_event(e)]
        return {"event_id": str(demo[0]["event_id"]), "event_ids": [str(e["event_id"]) for e in demo],
                "ts": int(burst[0]["ts"]), "at": round(time.time(), 3), "keys": p["keys"],
                "rules_total": len(self.ctx.index.criteria), "selected_index": p["selected_index"],
                "selected_tracked": p["selected_tracked"], "tracked": p["tracked"],
                "evaluations": eng.counters.criterion_evaluations - p["evals0"], "changes": changes,
                "requests": reqs, "step_us": int((time.perf_counter() - p["t0"]) * 1e6),
                "kafka_offset": demo[0].get("_off"), "kafka_ts": demo[0].get("_kts")}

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

    @staticmethod
    def _stat_row(pid, src, seq, ts, c: Counter, kts: list[int]) -> dict:
        return {"kind": "stat", "patient_id": pid, "src": src, "seq": seq, "ts": ts,
                "payload": json.dumps({"c": dict(c), "kts": kts}, separators=(",", ":"))}

    def _finish(self, s, env: Envelope, pend: list[dict], kts: list[int], extra: Counter, src: str,
                t0: float, out0: Outputs | None, log: list[dict] | None = None, nb: int = 0) -> Result:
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
            rows.append(judge_out_row(r, src, seq))
            seq += 1
        for a in log or ():
            ans = a["answer"]
            rows.append({"kind": "answer", "patient_id": pid, "src": src, "seq": seq, "nct_id": ans.get("trial_id"),
                         "criterion_id": ans.get("criterion_id"), "ts": a["at"], "facts_hash": ans.get("facts_hash"),
                         "trigger": a["outcome"],
                         "payload": json.dumps({"after_bursts": a["after_bursts"], "kts": a["kts"], "off": a["off"],
                                                "grp": a["grp"], "answer": ans}, separators=(",", ":"))})
            if a["kts"] is not None:
                extra["answer_latency_n"] += 1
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
        for tr in self._traces:  # demo records only (see "Demo traces")
            rows.append({"kind": "trace", "patient_id": pid, "src": src, "seq": seq, "ts": tr["ts"],
                         "event_id": tr["event_id"], "payload": json.dumps(tr, separators=(",", ":"))})
            seq += 1
        if self._traces:
            extra["demo_traces"] += len(self._traces)
        self._traces = []
        c = out.counters
        c.update(extra)
        c["pair_rows"] += n_pairs
        c["keys"] += 1
        c["pending_events"] += len(pend)
        c["step_us"] += int((time.perf_counter() - t0) * 1e6)
        rows.append(self._stat_row(pid, src, seq, blob["clock"], c, kts))
        return Result(Envelope(blob, timer_ms, pend, digests, nb), rows, timer_ms)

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
        rows.append(judge_out_row(r, "b", seq))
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
