"""Live demo judging: ask pending text-criterion questions one at a time while the stream runs.

The stored runs judge in bulk after the replay (``ctm.stream.drain.BatchDrain`` with the Batch API: minutes
per call, half price). For the live demo a question should be answered within seconds of the event that raised
it, so this worker asks single questions with ordinary (non-batch) calls and feeds every answer back through
the same path as the drain: the task row in ``judge_tasks`` (one chunk per question in ``judge_chunks``), an
answer message on the patient's key in the event topic, ``judge_deliveries``; the stream applies it under the
usual facts-hash rules and records it in ``judge_answers``.

Order of questions:

1. questions raised by a demo event (the request ids in ``event_traces``), oldest first;
   - the newest demo event first, and within it the criterion its scenario promised a question for;
   - at most ``select_limit`` per look-up, so a newer demo event is reached within one look-up;
2. then (when fewer than ``select_limit`` demo questions are waiting) candidate pairs with the fewest items
   left (``pair_status.blocking``), newest request first; questions of patients with a record in the last
   ``quiet_s`` of simulated time come after all others, since a further record of such a patient often lands
   between the question and its answer and makes the answer stale.

Speed for the demo (the path is: record committed -> question selected -> fact view from the stream -> asked
-> answer back through the stream):

* the fact view of a scenario's promised question is asked for as soon as the record is sent
  (:meth:`LiveJudge.prefetch_views`), so it usually comes back in the same micro-batch as the record;
* fact views are never waited for inside a step: a question is asked as soon as its view is there;
* between look-ups the worker checks every ``poll_s`` for a new demo record or demo trace, and a running step
  stops after its current question when one shows up;
* every answer is delivered to the stream right after it is stored (one question per chunk).

A question is a (criterion, facts hash) pair. It is never asked twice: the key is written to ``asked.jsonl``
*before* the call (so a crash during a call does not lead to a second paid call either), and answered tasks
are never selected again.

Modes:

* ``stub`` (default): no model call and no cost. The answer is the deterministic stub verdict of
  :func:`ctm.match.judging.stub_verdict`, with model ``stub-live-v1`` and evidence that says so; the pages mark
  every ``stub*`` model as a stub.
* ``live``: Claude Haiku 5.5 with the settings of the stored runs (adaptive thinking, effort low, max_tokens
  2000, the same prompt version and the no-facts shortcut), through :class:`ctm.judge.clients.CloudClient` and
  the spend ledger's guard.

Caps (checked before every call; the worker stops cleanly at the first one reached and says which in its
status file, which ``GET /api/pipeline`` shows):

* ``max_usd`` (default 0.50; more than :data:`HARD_MAX_USD` is refused, with no override): spent in this run
  plus the call's worst case (every output token used) must stay within it; the ledger guard is set to the
  ledger total at start plus ``max_usd`` (and never above the project cap for the judge ledger);
* ``max_requests``: model calls in this run;
* ``rate``: model calls per second (default 1).

Questions whose fact view has no recorded fact take the no-facts shortcut (no model call, as in the stored
runs); they do not count toward ``max_requests`` and are not rate limited.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from ctm.match.judging import stub_verdict

from .facts import is_uninformative
from .prompt import PROMPT_VERSION

HARD_MAX_USD = 1.00
STUB_LIVE_MODEL = "stub-live-v1"
LIVE_MODEL = "claude-haiku-5-5"


class CapReached(RuntimeError):
    pass


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj, separators=(",", ":"), default=str), encoding="utf-8")
    for _ in range(40):  # Windows: the replace fails while a reader has the file open; a status file can wait
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            time.sleep(0.05)


def check_caps(mode: str, max_usd: float, max_requests: int | None, rate: float) -> None:
    if mode not in ("stub", "live"):
        raise ValueError("mode must be stub or live")
    if max_usd is None or max_usd < 0:
        raise ValueError("max_usd must be >= 0")
    if max_usd > HARD_MAX_USD:
        raise ValueError(f"max_usd {max_usd} is above the hard limit of the live demo judge (US${HARD_MAX_USD:.2f})")
    if max_requests is not None and max_requests < 0:
        raise ValueError("max_requests must be >= 0")
    if not rate or rate <= 0 or rate > 5:
        raise ValueError("rate must be in (0, 5] calls per second")


def shortcut_verdict(req: dict) -> str | None:
    """The no-facts shortcut of the stored runs: no recorded fact behind the criterion -> ``not_met`` for an
    exclusion, ``unknown`` for an inclusion, without a model call. None: the model has to be asked."""
    facts = req.get("facts")
    if facts is None or "note" in facts or not is_uninformative(facts):
        return None
    return "not_met" if req.get("criterion_kind") == "exclusion" else "unknown"


def _answer(req: dict, verdict: str, conf: float, tier: str, model: str, evidence: str, prompt_version: str,
            latency_ms: float = 0.0, cost: float = 0.0) -> dict:
    return {"request_id": req.get("request_id"), "patient_id": req.get("patient_id"), "trial_id": req.get("trial_id"),
            "criterion_id": req["criterion_id"], "facts_hash": req["facts_hash"], "verdict": verdict,
            "confidence": round(float(conf), 3), "tier": tier, "model": model, "evidence": evidence,
            "prompt_version": prompt_version, "latency_ms": int(round(latency_ms)), "cost_usd": round(float(cost), 8),
            "answered_at": _now_iso()}


class StubAsker:
    """No model, no cost: the deterministic stub verdict, clearly marked."""

    mode = "stub"
    model = STUB_LIVE_MODEL

    def worst_usd(self, req: dict) -> float:
        return 0.0

    def ask(self, req: dict) -> dict:
        v = stub_verdict(str(req["criterion_id"]), str(req["facts_hash"]))
        return _answer(req, v, 1.0, "stub", STUB_LIVE_MODEL, f"stub verdict {v} (no model call)", "stub")


class CloudAsker:
    """One ordinary call per question with the stored runs' Haiku settings and the spend ledger's guard."""

    mode = "live"

    def __init__(self, guard, client_factory: Callable[[], Any] | None = None, model: str = LIVE_MODEL,
                 thinking: str = "adaptive", effort: str = "low", max_tokens: int = 2000,
                 prompt_version: str = PROMPT_VERSION, purpose: str = "judge:live_demo"):
        from .clients import CloudClient

        self.client = CloudClient(guard, client_factory=client_factory, model=model, max_tokens=max_tokens,
                                  purpose=purpose, prompt_version=prompt_version, thinking=thinking, effort=effort)
        self.model = model
        self.prompt_version = prompt_version

    def _req(self, req: dict):
        from .batch_judge import request_from_dict

        return request_from_dict(req)

    def worst_usd(self, req: dict) -> float:
        return self.client._worst(self._req(req), False)

    def ask(self, req: dict) -> dict | None:
        rep = self.client.ask(self._req(req))
        if rep.verdict is None:
            return None  # unparseable: the task stays open (and is not asked again)
        return _answer(req, rep.verdict, rep.confidence, "cloud", rep.model, rep.evidence, self.prompt_version,
                       latency_ms=rep.latency_ms, cost=rep.cost_usd)


@dataclass
class LiveJudgeConfig:
    mode: str = "stub"
    max_usd: float = 0.50
    max_requests: int | None = 300
    rate: float = 1.0                     # model calls per second
    select_every_s: float = 2.0           # how often the pending questions are looked up
    select_limit: int = 20                # questions taken per look-up (after the demo ones)
    view_timeout_s: float = 30.0          # a fact view not back after this long is asked for again
    poll_s: float = 0.25                  # how often new demo records and new demo traces are looked for
    # background questions of patients with a record in the last quiet_s simulated seconds go last: their next
    # record often arrives before the answer, which then comes back stale (0 = no such preference)
    quiet_s: float = 7 * 86400.0
    status_path: Path = Path("judge_status.json")
    asked_path: Path = Path("asked.jsonl")
    injections_path: Path | None = None   # demo injection log: the criteria scenarios promised a question for
    label: str = "live-demo"


@dataclass
class LiveJudge:
    conn: Any
    producer: Any
    topic: str
    asker: Any
    cfg: LiveJudgeConfig
    clock: Callable[[], float] = time.time
    sleep: Callable[[float], None] = time.sleep
    log: Callable[[str], None] = print
    stats: dict = field(default_factory=lambda: {"model_calls": 0, "shortcut": 0, "answered": 0, "unparseable": 0,
                                                 "skipped_asked": 0, "demo_questions_pending": 0, "selected": 0})

    def __post_init__(self):
        from ctm.stream.drain import BatchDrain

        check_caps(self.cfg.mode, self.cfg.max_usd, self.cfg.max_requests, self.cfg.rate)
        if self.asker.mode != self.cfg.mode:
            raise ValueError("asker and mode differ")
        self.drain = BatchDrain(self.conn, self.producer, self.topic, self._judge_one, chunk_size=1,
                                view_timeout_s=self.cfg.view_timeout_s, label=self.cfg.label,
                                log=lambda m: None)
        self.spent = 0.0
        self.asked: set[tuple[str, str]] = self._load_asked()
        self.started = self.clock()
        self._last_call = 0.0
        self.stop_reason: str | None = None
        self.pending: int | None = None
        self._last_info: dict = {}
        self._view_sent: dict[tuple[str, str], float] = {}   # key -> when its fact view was asked for
        self._prefetched: dict[tuple[str, str], int] = {}    # promised keys whose view was asked for early
        p = self.cfg.injections_path
        self._inj_pos = Path(p).stat().st_size if p is not None and Path(p).exists() else 0  # only new records
        self._sig: tuple | None = None
        self._demo_keys: set[tuple[str, str]] = set()      # demo questions of the last selection
        self._demo_waiting: set[tuple[str, str]] = set()   # demo questions whose fact view is on its way
        self._views_back = 0
        self._write_status()

    # -- de-duplication ---------------------------------------------------------------------------------
    def _load_asked(self) -> set[tuple[str, str]]:
        out = set()
        p = Path(self.cfg.asked_path)
        if p.exists():
            for ln in p.read_text(encoding="utf-8").splitlines():
                try:
                    d = json.loads(ln)
                    out.add((d["criterion_id"], d["facts_hash"]))
                except (json.JSONDecodeError, KeyError):
                    continue
        return out

    def _mark_asked(self, req: dict, how: str) -> None:
        k = (req["criterion_id"], req["facts_hash"])
        self.asked.add(k)
        p = Path(self.cfg.asked_path)
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("a", encoding="utf-8") as f:
            f.write(json.dumps({"criterion_id": k[0], "facts_hash": k[1], "request_id": req.get("request_id"),
                                "patient_id": req.get("patient_id"), "how": how, "mode": self.cfg.mode,
                                "at": _now_iso()}) + "\n")

    # -- the judge callable the drain helpers call (one request per chunk) ------------------------------
    def _judge_one(self, reqs: list[dict]) -> list[dict]:
        out = []
        for r in reqs:
            a = self._ask(r)
            if a is not None:
                out.append(a)
        return out

    def _ask(self, req: dict) -> dict | None:
        v = shortcut_verdict(req)
        if v is not None:
            self._mark_asked(req, "shortcut")
            self.stats["shortcut"] += 1
            return _answer(req, v, 1.0, "rule", "none", "no recorded facts behind the criterion's dependencies",
                           getattr(self.asker, "prompt_version", "stub"))
        self._check_caps(req)
        wait = self._last_call + 1.0 / self.cfg.rate - self.clock()
        if wait > 0:
            self.sleep(wait)
        self._mark_asked(req, "model")
        self._last_call = self.clock()
        self.stats["model_calls"] += 1
        try:
            a = self.asker.ask(req)
        except Exception as e:  # BudgetExceeded from the ledger guard, or an API error: stop, do not retry
            self.stop_reason = f"{type(e).__name__}: {str(e)[:200]}"
            raise CapReached(self.stop_reason) from e
        if a is None:
            self.stats["unparseable"] += 1
            return None
        self.spent += float(a.get("cost_usd") or 0.0)
        return a

    def _check_caps(self, req: dict) -> None:
        if self.cfg.max_requests is not None and self.stats["model_calls"] >= self.cfg.max_requests:
            self.stop_reason = f"max_requests ({self.cfg.max_requests}) reached"
            raise CapReached(self.stop_reason)
        worst = self.asker.worst_usd(req)
        if self.spent + worst > self.cfg.max_usd + 1e-12:
            self.stop_reason = (f"max_usd: US${self.spent:.4f} spent, the next call could cost up to US${worst:.4f} "
                                f"(cap US${self.cfg.max_usd:.2f})")
            raise CapReached(self.stop_reason)

    # -- selection --------------------------------------------------------------------------------------
    def _promised(self) -> set[str]:
        """Criteria a demo scenario promised a question for (the injection log), asked before the others."""
        p = self.cfg.injections_path
        out: set[str] = set()
        if p is None or not Path(p).exists():
            return out
        for ln in Path(p).read_text(encoding="utf-8").splitlines():
            try:
                e = json.loads(ln).get("expect") or {}
            except json.JSONDecodeError:
                continue
            if e.get("criterion_id"):
                out.add(e["criterion_id"])
        return out

    def demo_request_ids(self) -> list[str]:
        """Request ids raised by demo events, from the stream's trace rows: the newest event first (the one on
        screen), and within an event the criterion its scenario promised a question for first."""
        rows = self.drain._q("SELECT to_regclass('event_traces') IS NOT NULL")
        if not rows or not rows[0][0]:
            return []
        promised = self._promised()
        out = []
        for (payload,) in self.drain._q("SELECT payload FROM event_traces ORDER BY batch_id DESC, patient_id, seq"):
            p = payload if isinstance(payload, dict) else json.loads(payload)
            reqs = [r for r in p.get("requests") or [] if r.get("request_id")]
            reqs.sort(key=lambda r: 0 if r.get("criterion_id") in promised else 1)
            out += [r["request_id"] for r in reqs]
        return out

    _COLS = ("SELECT l.patient_id, l.criterion_id, l.nct_id, l.facts_hash, l.request_id, l.criterion_kind, "
             "extract(epoch FROM l.ts)::bigint, p.blocking, p.status, t.n_facts, t.view_status "
             "FROM judge_latest l JOIN pair_status p ON p.patient_id = l.patient_id AND p.nct_id = l.nct_id "
             "LEFT JOIN judge_tasks t ON t.criterion_id = l.criterion_id AND t.facts_hash = l.facts_hash ")
    _PENDING = ("l.request_id IS NOT NULL AND p.tracked AND p.status <> 'ineligible' AND (t.criterion_id IS NULL OR "
                "(t.status = 'open' AND coalesce(t.view_status, 'current') = 'current'))")

    def select(self) -> list[tuple]:
        """Pending questions in priority order, not asked before (demo ones first)."""
        out, seen = [], set()
        demo = self.demo_request_ids()
        if demo:
            rows = self.drain._q(self._COLS + f"WHERE {self._PENDING} AND l.request_id = ANY(%s)", (demo,))
            pos = {rid: i for i, rid in enumerate(demo)}
            rows.sort(key=lambda r: pos.get(r[4], 1 << 30))
            pend = [r for r in rows if (r[1], r[3]) not in self.asked]
            for r in pend:
                if (r[1], r[3]) not in seen and len(out) < self.cfg.select_limit:
                    seen.add((r[1], r[3]))
                    out.append(r)
            # a step takes at most select_limit demo questions, so a newer demo event is seen within one step
            self.stats["demo_questions_pending"] = len({(r[1], r[3]) for r in pend})
        self._demo_keys = set(seen)
        active = self.active_patients()
        rows = self.drain._q(self._COLS + f"WHERE {self._PENDING} ORDER BY (l.patient_id = ANY(%s)), p.blocking, "
                             "l.ts DESC, l.patient_id, l.criterion_id LIMIT %s",
                             (sorted(active), self.cfg.select_limit + len(self.asked)))
        for r in rows:
            k = (r[1], r[3])
            if k in self.asked:
                self.stats["skipped_asked"] += 1
                continue
            if k not in seen:
                seen.add(k)
                out.append(r)
            if len(out) >= self.cfg.select_limit:
                break
        return out

    def active_patients(self) -> set[str]:
        """Patients with a record in the last ``quiet_s`` of simulated time (the stream's clock)."""
        if not self.cfg.quiet_s:
            return set()
        rows = self.drain._q("SELECT patient_id FROM pair_status WHERE tracked GROUP BY patient_id HAVING max(sim_ts) "
                             ">= (SELECT max(sim_ts_max) FROM batch_metrics) - make_interval(secs => %s)",
                             (float(self.cfg.quiet_s),))
        self.stats["active_patients"] = len(rows)
        return {r[0] for r in rows}

    def count_pending(self) -> int:
        return int(self.drain._q(self._COLS.replace(
            "SELECT l.patient_id, l.criterion_id, l.nct_id, l.facts_hash, l.request_id, l.criterion_kind, "
            "extract(epoch FROM l.ts)::bigint, p.blocking, p.status, t.n_facts, t.view_status ",
            "SELECT count(DISTINCT (l.criterion_id, l.facts_hash)) ") + f"WHERE {self._PENDING}")[0][0])

    # -- fact views without waiting --------------------------------------------------------------------
    def _send_view(self, pid: str, cid: str, fh: str, as_of) -> None:
        from ctm.stream.messages import encode_view_request

        self.drain._produce(*encode_view_request(pid, cid, fh, as_of))
        self._view_sent[(cid, fh)] = self.clock()

    def _request_views(self, rows) -> None:
        """Ask the stream for the fact views the selected tasks still lack, and do not wait for them: the
        questions whose view is back are asked now, the others in a later step (the stream answers a view
        request in its next micro-batch)."""
        need = {(c, h) for c, h in self.drain._q(
            "SELECT criterion_id, facts_hash FROM judge_tasks WHERE status = 'open' AND view_status IS NULL "
            "AND criterion_id = ANY(%s)", (list({r[1] for r in rows}),))}
        now = self.clock()
        sent = 0
        self._demo_waiting |= need & self._demo_keys
        for r in rows:
            k = (r[1], r[3])
            if k in need and now - self._view_sent.get(k, -1e18) > self.cfg.view_timeout_s:
                self._send_view(r[0], r[1], r[3], r[6])
                sent += 1
        if sent:
            self.drain.producer.flush(10)
            self.stats["view_requests"] = self.stats.get("view_requests", 0) + sent

    def prefetch_views(self) -> int:
        """For every demo record sent since the last look (the injection log), ask the stream right away for the
        fact view of the question its scenario promised: the record and this request are in the same partition,
        in that order, so the stream answers the request from the state *with* the record, usually in the same
        micro-batch. When the record's trace arrives, the promised question is then asked without a second
        trip through the stream. A view that came back stale (the record not yet applied) is cleared once so
        that it is asked for again the usual way."""
        p = self.cfg.injections_path
        n = 0
        if p is not None and Path(p).exists():
            size = Path(p).stat().st_size
            if size > self._inj_pos:
                with Path(p).open("rb") as f:
                    f.seek(self._inj_pos)
                    chunk = f.read(size - self._inj_pos)
                end = chunk.rfind(b"\n") + 1          # only whole lines; the rest is read next time
                self._inj_pos += end
                rows = []
                for ln in chunk[:end].decode("utf-8", "replace").splitlines():
                    try:
                        e = json.loads(ln)
                    except json.JSONDecodeError:
                        continue
                    x = e.get("expect") or {}
                    cid, fh, pid = x.get("criterion_id"), x.get("facts_hash"), e.get("patient_id")
                    if e.get("kind") != "model_question" or not (cid and fh and pid) or (cid, fh) in self.asked:
                        continue
                    kind = "exclusion" if ":exc:" in cid else "inclusion"
                    rows.append((pid, cid, x.get("nct_id") or cid.split(":")[0], fh, None, kind, int(e.get("ts") or 0)))
                if rows:
                    self.drain._ensure_tasks(rows)
                    for r in rows:
                        self._send_view(r[0], r[1], r[3], r[6] or None)
                        self._prefetched[(r[1], r[3])] = 0
                    self.drain.producer.flush(10)
                    n = len(rows)
                    self.stats["views_prefetched"] = self.stats.get("views_prefetched", 0) + n
        stale = [k for k, resets in self._prefetched.items() if resets == 0 and k not in self.asked]
        if stale:
            got = self.drain._q("SELECT criterion_id, facts_hash FROM judge_tasks WHERE view_status = 'stale' "
                                "AND status = 'open' AND criterion_id = ANY(%s)", (list({k[0] for k in stale}),))
            for c, h in got:
                if self._prefetched.get((c, h)) == 0:
                    self._prefetched[(c, h)] = 1
                    self.drain._q("UPDATE judge_tasks SET view_status = NULL, facts_z = NULL WHERE criterion_id = %s "
                                  "AND facts_hash = %s AND status = 'open' AND view_status = 'stale'", (c, h))
                    self._view_sent.pop((c, h), None)
        return n

    def demo_signal(self) -> tuple:
        """Changes when a demo record was sent, a demo record's trace was committed, or the fact view of a
        waiting demo question came back."""
        p = self.cfg.injections_path
        size = Path(p).stat().st_size if p is not None and Path(p).exists() else 0
        rows = self.drain._q("SELECT to_regclass('event_traces') IS NOT NULL")
        top = self.drain._q("SELECT coalesce(max(batch_id), -1) FROM event_traces")[0][0] if rows and rows[0][0] else -1
        if self._demo_waiting:
            back = {(c, h) for c, h in self.drain._q(
                "SELECT criterion_id, facts_hash FROM judge_tasks WHERE view_status IS NOT NULL "
                "AND criterion_id = ANY(%s)", (list({k[0] for k in self._demo_waiting}),))} & self._demo_waiting
            if back:
                self._demo_waiting -= back
                self._views_back += len(back)
        return size, top, self._views_back

    # -- one round ------------------------------------------------------------------------------------
    def step(self) -> int:
        """Look up pending questions, ask for missing fact views, ask the questions whose view is there, in
        order. Stops early when a new demo record or trace shows up, so that it is taken at once."""
        sig0 = self.demo_signal()
        self._sig = sig0
        rows = self.select()
        self.stats["selected"] += len(rows)
        if not rows:
            return 0
        self.drain._ensure_tasks(rows)
        self._request_views(rows)
        info = {(c, h): (fz, kind, text) for c, h, fz, kind, text in self.drain._q(
            "SELECT t.criterion_id, t.facts_hash, t.facts_z, t.criterion_kind, c.text FROM judge_tasks t "
            "LEFT JOIN criteria c ON c.criterion_id = t.criterion_id WHERE t.status = 'open' "
            "AND t.view_status = 'current' AND t.criterion_id = ANY(%s)", (list({r[1] for r in rows}),))}
        n = 0
        for r in rows:
            k = (r[1], r[3])
            if k not in info or k in self.asked:
                continue
            if n and self.demo_signal() != sig0:
                self.stats["preempted"] = self.stats.get("preempted", 0) + 1
                break
            fz, kind, text = info[k]
            if not (text or "").strip():
                self._mark_asked({"criterion_id": k[0], "facts_hash": k[1], "request_id": r[4]}, "no_text")
                continue
            req = self.drain._request(k, r, fz, kind, text)
            cid = self.drain._new_chunk([k], [req])
            self.drain._judge_chunk(cid, [req])   # judge (this worker), store, deliver to the stream
            n += 1
            self.stats["answered"] = self.drain.stats["answers_stored"]
            self._write_status()
        return n

    def run(self, should_stop: Callable[[], bool] = lambda: False, max_wall_s: float | None = None) -> dict:
        last_count = 0.0
        try:
            while not should_stop():
                if max_wall_s is not None and self.clock() - self.started > max_wall_s:
                    self.stop_reason = "time limit"
                    break
                if self.clock() - last_count > 10:
                    try:
                        self.pending = self.count_pending()
                    except Exception:  # a slow count must not stop the worker
                        self.pending = None
                    last_count = self.clock()
                self.step()
                self._write_status()
                # wait for the next look-up, but take a new demo record or trace at once
                t_next = self.clock() + self.cfg.select_every_s
                while self.clock() < t_next and not should_stop():
                    try:
                        self.prefetch_views()
                        if self.demo_signal() != self._sig:
                            break
                    except CapReached:
                        raise
                    except Exception as e:  # a failed look must not stop the worker
                        self.log(f"[live-judge] poll: {type(e).__name__}: {e}")
                    self.sleep(self.cfg.poll_s)
            else:
                self.stop_reason = self.stop_reason or "stop requested"
        except CapReached:
            self.log(f"[live-judge] stopped: {self.stop_reason}")
        self._write_status(stopped=True)
        return self.status()

    # -- status ---------------------------------------------------------------------------------------
    def status(self, stopped: bool = False) -> dict:
        return {"pid": os.getpid(), "wall": self.clock(), "started": self.started, "mode": self.cfg.mode,
                "model": self.asker.model, "spent_usd": round(self.spent, 6), "max_usd": self.cfg.max_usd,
                "max_requests": self.cfg.max_requests, "rate": self.cfg.rate, "pending": self.pending,
                "asked_total": len(self.asked), "stopped": stopped, "stopped_at": _now_iso() if stopped else None,
                "stop_reason": self.stop_reason,
                **{k: v for k, v in self.stats.items()}}

    def _write_status(self, stopped: bool = False) -> None:
        _write_json(Path(self.cfg.status_path), self.status(stopped))


def make_asker(mode: str, max_usd: float, ledger: Path | None = None, client_factory=None):
    """The asker of a mode. Live: a guard on the judge ledger whose limit is the ledger total now plus
    ``max_usd`` (never above the project cap for the judge ledger)."""
    if mode == "stub":
        return StubAsker()
    from ctm.convert.llm import SpendGuard

    from .bridge_adapter import PROJECT_JUDGE_CAP_USD, AdapterConfig

    ledger = Path(ledger or AdapterConfig().ledger)
    probe = SpendGuard(ledger, PROJECT_JUDGE_CAP_USD)
    total = probe.total()
    limit = min(total + float(max_usd), PROJECT_JUDGE_CAP_USD)
    if limit <= total:
        raise ValueError(f"the judge ledger is at US${total:.2f}, at or above its project cap")
    asker = CloudAsker(SpendGuard(ledger, limit), client_factory=client_factory)
    asker.ledger_total, asker.ledger_limit = total, limit
    return asker


def cap_line(asker, max_usd: float, max_requests: int) -> str:
    """The one line a live run prints before its first call: this run's cap and the ledger it is charged to."""
    total = getattr(asker, "ledger_total", None)
    limit = getattr(asker, "ledger_limit", None)
    ledger = f"ledger US${total:.4f}, stops at US${limit:.4f}" if total is not None else "no ledger (stub)"
    return f"[live-judge] cap US${max_usd:.2f} / {max_requests} calls this run; {ledger}"


def read_status(path: Path) -> dict | None:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


__all__ = ["CapReached", "CloudAsker", "HARD_MAX_USD", "cap_line","LiveJudge", "LiveJudgeConfig", "STUB_LIVE_MODEL",
           "StubAsker", "check_caps", "make_asker", "read_status", "shortcut_verdict"]
