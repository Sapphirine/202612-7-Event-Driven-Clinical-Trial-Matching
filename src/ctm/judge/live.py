"""Live demo judging: ask pending text-criterion questions one at a time while the stream runs.

The stored runs judge in bulk after the replay (``ctm.stream.drain.BatchDrain`` with the Batch API: minutes
per call, half price). For the live demo a question should be answered within seconds of the event that raised
it, so this worker asks single questions with ordinary (non-batch) calls and feeds every answer back through
the same path as the drain: the task row in ``judge_tasks`` (one chunk per question in ``judge_chunks``), an
answer message on the patient's key in the event topic, ``judge_deliveries``; the stream applies it under the
usual facts-hash rules and records it in ``judge_answers``.

Order of questions:

1. questions raised by a record sent from the page since this worker started (the injection log names its
   event id; the request ids are in its ``event_traces`` row); traces of records sent earlier get nothing;
   - first the promised question of each such record (the criterion its model-question scenario names), then
     the record's other questions, the newest record first;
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
* ``max_requests``: model calls in this run (calls that got a reply; a failed attempt is not billed);
* ``rate``: model calls per second (default 1).

Demo reserve (live): the last ``demo_reserve_requests`` calls and the last ``demo_reserve_usd`` of ``max_usd``
are kept for demo questions: only the promised question of a record sent since the worker started (at most
one per record; the other questions a sent record opens are background questions, taken first). Background
questions stop at ``max_requests - demo_reserve_requests`` calls or when their worst case
would reach into the reserved amount; the worker then keeps running (status ``phase: demo_only``) and answers
sent records until the full caps. Background questions are also paced: at most ``background_per_min`` model
calls per minute (None: only ``rate``). Demo questions are never held back by the pace.

Failed calls: a transient error (connection error or timeout, HTTP 408 / 409 / 429 / 5xx including 529) is
retried ``retries`` times with backoff (``retry-after`` honoured up to ``retry_max_s``); if it keeps failing the
question is released (it is selected again after ``retry_cooldown_s``). An authentication or permission error
(HTTP 401 / 403 / 402) or a missing key stops the worker with that reason; the spend guard's refusal stops it
as a cap. Any other error skips that one question; ``max_consecutive_failures`` such errors in a row stop the
worker. The SDK's own retries are off for this worker (``max_retries=0``, see :class:`CloudAsker`), so retries
are not stacked. Failed calls are not written to the ledger (the guard records a call only after its reply).
The status file carries ``errors`` and ``last_error`` (class and a short message only).

Questions whose fact view has no recorded fact take the no-facts shortcut (no model call, as in the stored
runs); they do not count toward ``max_requests`` and are not rate limited.
"""

from __future__ import annotations

import json
import os
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from ctm.match.judging import stub_verdict
from ctm.stream.messages import is_demo_event

from .facts import is_uninformative
from .prompt import PROMPT_VERSION

HARD_MAX_USD = 1.00
STUB_LIVE_MODEL = "stub-live-v1"
LIVE_MODEL = "claude-haiku-5-5"
# live defaults of scripts/demo_live_judge.py (a 30-minute wait before the first sent record is covered)
LIVE_DEMO_RESERVE_REQUESTS = 40
LIVE_DEMO_RESERVE_USD = 0.05
LIVE_BACKGROUND_PER_MIN = 6.0
LIVE_TIMEOUT_S = 30.0          # one attempt; the SDK does not retry for this worker


class CapReached(RuntimeError):
    pass


def classify_error(e: BaseException) -> str:
    """``budget`` (the spend guard refused), ``fatal`` (bad or missing key, no permission, billing),
    ``transient`` (worth a retry) or ``question`` (anything else: skip this question)."""
    from ctm.convert.llm import BudgetExceeded

    if isinstance(e, BudgetExceeded):
        return "budget"
    if isinstance(e, SystemExit):        # make_client: no .env or no key in it
        return "fatal"
    status = getattr(e, "status_code", None)
    if isinstance(status, int):
        headers = getattr(getattr(e, "response", None), "headers", None) or {}
        if status in (401, 402, 403):
            return "fatal"
        if headers.get("x-should-retry") == "false":
            return "question"
        return "transient" if status in (408, 409, 429) or status >= 500 else "question"
    try:
        import anthropic

        if isinstance(e, anthropic.APIConnectionError):          # includes APITimeoutError
            return "transient"
        if isinstance(e, getattr(anthropic, "CredentialsError", ())):
            return "fatal"
    except ImportError:  # pragma: no cover
        pass
    if isinstance(e, (TimeoutError, ConnectionError)):
        return "transient"
    return "question"


_SECRET = re.compile(r"sk-[A-Za-z0-9_\-]{6,}")


def short_error(e: BaseException, limit: int = 160) -> str:
    """Status code and the API's own message (or the exception text), one line, with anything that looks like a
    key masked. Never the request or its headers."""
    status = getattr(e, "status_code", None)
    msg = getattr(e, "api_message", None) or str(e) or ""
    msg = _SECRET.sub("[masked]", " ".join(str(msg).split()))
    return ((f"HTTP {status}: " if isinstance(status, int) else "") + msg)[:limit]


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


def check_caps(mode: str, max_usd: float, max_requests: int | None, rate: float, reserve_requests: int = 0,
               reserve_usd: float = 0.0, background_per_min: float | None = None) -> None:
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
    if reserve_requests is None or reserve_requests < 0 or (max_requests is not None and reserve_requests > max_requests):
        raise ValueError("the demo reserve of calls must be between 0 and max_requests")
    if reserve_usd is None or reserve_usd < 0 or reserve_usd > max_usd:
        raise ValueError("the demo reserve in US$ must be between 0 and max_usd")
    if background_per_min is not None and not 0 < background_per_min <= 60 * rate:
        raise ValueError("background_per_min must be positive and at most 60 x rate")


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
                 prompt_version: str = PROMPT_VERSION, purpose: str = "judge:live_demo",
                 timeout_s: float = LIVE_TIMEOUT_S):
        from functools import partial

        from .clients import CloudClient

        if client_factory is None:
            # one attempt per SDK call (the SDK's default would retry 408/409/429/5xx and connection errors
            # itself); the worker retries with its own bound and reports every failure in its status
            from ctm.convert.llm import make_client

            client_factory = partial(make_client, timeout=timeout_s, max_retries=0)
        self.client = CloudClient(guard, client_factory=client_factory, model=model, max_tokens=max_tokens,
                                  purpose=purpose, prompt_version=prompt_version, thinking=thinking, effort=effort)
        self.model = model
        self.prompt_version = prompt_version
        self.last_cost = 0.0                  # billed cost of the last call (also when its reply was unusable)
        self.last_stop_reason: str | None = None

    def _req(self, req: dict):
        from .batch_judge import request_from_dict

        return request_from_dict(req)

    def worst_usd(self, req: dict) -> float:
        return self.client._worst(self._req(req), False)

    def ask(self, req: dict) -> dict | None:
        self.last_cost, self.last_stop_reason = 0.0, None
        rep = self.client.ask(self._req(req))    # an API error raises here, before anything is recorded
        self.last_cost = float(rep.cost_usd or 0.0)
        self.last_stop_reason = (rep.signal or {}).get("stop_reason")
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
    # demo reserve and background pace (see the module docstring); the live script sets the LIVE_* defaults
    demo_reserve_requests: int = 0
    demo_reserve_usd: float = 0.0
    background_per_min: float | None = None
    # failed calls
    retries: int = 2                      # further attempts of a question after a transient error
    retry_base_s: float = 1.0             # backoff 1 s, 2 s, ... (or the API's retry-after)
    retry_max_s: float = 10.0
    retry_cooldown_s: float = 30.0        # a released question is not selected again before this
    max_consecutive_failures: int = 5     # non-transient errors in a row that stop the worker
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
    stats: dict = field(default_factory=lambda: {"model_calls": 0, "demo_calls": 0, "background_calls": 0,
                                                 "shortcut": 0, "answered": 0, "unparseable": 0, "errors": 0,
                                                 "retries": 0, "released": 0, "skipped_asked": 0,
                                                 "demo_questions_pending": 0, "selected": 0})

    def __post_init__(self):
        from ctm.stream.drain import BatchDrain

        check_caps(self.cfg.mode, self.cfg.max_usd, self.cfg.max_requests, self.cfg.rate,
                   self.cfg.demo_reserve_requests, self.cfg.demo_reserve_usd, self.cfg.background_per_min)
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
        # records sent from the page since this worker started (the injection log): event id -> the criterion
        # its scenario promised a model question for (None: a scenario without such a promise, e.g. rule-out)
        self._sent: dict[str, str | None] = {}
        self._new_injections: list[dict] = []              # read, not yet looked at by prefetch_views
        self._demo_keys: set[tuple[str, str]] = set()      # promised questions of the last selection (reserve)
        self._sent_keys: set[tuple[str, str]] = set()      # all questions of sent records in the last selection
        self._demo_waiting: set[tuple[str, str]] = set()   # demo questions whose fact view is on its way
        self._views_back = 0
        self._last_bg = float("-inf")      # when the last background question went to the model
        self.background_done = False       # background allowance used up: demo questions only
        self.background_reason: str | None = None
        self.last_error: dict | None = None
        self._failures_in_row = 0          # non-transient errors in a row
        self._cooldown: dict[tuple[str, str], float] = {}   # released keys -> not selected before
        self._write_status()

    # -- de-duplication ---------------------------------------------------------------------------------
    def _load_asked(self) -> set[tuple[str, str]]:
        out = set()
        p = Path(self.cfg.asked_path)
        if p.exists():
            for ln in p.read_text(encoding="utf-8").splitlines():
                try:
                    d = json.loads(ln)
                    k = (d["criterion_id"], d["facts_hash"])
                except (json.JSONDecodeError, KeyError):
                    continue
                if d.get("how") == "released":   # the call failed without a reply: the question is open again
                    out.discard(k)
                else:
                    out.add(k)
        return out

    def _skip(self, k: tuple[str, str]) -> bool:
        """Asked already, or released after failed calls and still cooling down."""
        return k in self.asked or self._cooldown.get(k, float("-inf")) > self.clock()

    def is_demo(self, k: tuple[str, str]) -> bool:
        """Reserve-eligible and not paced: the one question a record sent since this worker started was
        promised by its scenario (found in the record's trace, or logged with its facts hash at the Send). The
        other questions a sent record opens are background questions, only taken first."""
        return k in self._demo_keys or k in self._prefetched

    def _mark_asked(self, req: dict, how: str) -> None:
        k = (req["criterion_id"], req["facts_hash"])
        if how == "released":
            self.asked.discard(k)
            self._cooldown[k] = self.clock() + self.cfg.retry_cooldown_s
        else:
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
        k = (req["criterion_id"], req["facts_hash"])
        demo = self.is_demo(k)
        self._check_caps(req)
        if not demo and not self.background_open(req):
            self.stats["background_held"] = self.stats.get("background_held", 0) + 1
            return None                   # not asked: stays open for later (or for a reserve-free run)
        self._mark_asked(req, "model")
        if not demo:
            self._last_bg = self.clock()
        attempt = 0
        while True:
            wait = self._last_call + 1.0 / self.cfg.rate - self.clock()
            if wait > 0:
                self.sleep(wait)
            self._last_call = self.clock()
            try:
                a = self.asker.ask(req)
                break
            except (Exception, SystemExit) as e:
                kind = classify_error(e)
                self._note_error(e, kind, k)
                if kind == "budget":
                    self.stop_reason = f"spend guard: {short_error(e, 200)}"
                    raise CapReached(self.stop_reason) from e
                if kind == "fatal":
                    self.stop_reason = (f"{type(e).__name__} ({short_error(e, 120)}): check ANTHROPIC_API_KEY "
                                        f"in .env and the account; the worker stopped")
                    raise CapReached(self.stop_reason) from e
                if kind == "transient":
                    if attempt < self.cfg.retries:
                        attempt += 1
                        self.stats["retries"] += 1
                        self.sleep(self._backoff(attempt, e))
                        continue
                    # still failing: no reply, nothing billed; the question is open again after a cool-down
                    self._mark_asked(req, "released")
                    self.stats["released"] += 1
                    return None
                # this question's request was refused (or something unexpected): skip it, keep the worker
                self._failures_in_row += 1
                if self._failures_in_row >= self.cfg.max_consecutive_failures:
                    self.stop_reason = (f"{self._failures_in_row} calls in a row failed, the last with "
                                        f"{type(e).__name__} ({short_error(e, 120)})")
                    raise CapReached(self.stop_reason) from e
                return None
        self._failures_in_row = 0
        self.stats["model_calls"] += 1
        self.stats["demo_calls" if demo else "background_calls"] += 1
        cost = float(a.get("cost_usd") or 0.0) if a is not None else float(getattr(self.asker, "last_cost", 0.0) or 0.0)
        self.spent += cost
        if a is None:   # billed, but no usable verdict (e.g. stop_reason max_tokens or refusal): not asked again
            self.stats["unparseable"] += 1
            self._note_error(None, "unparseable", k,
                             f"no usable verdict (stop_reason {getattr(self.asker, 'last_stop_reason', None)})")
            return None
        return a

    def _backoff(self, attempt: int, e: BaseException) -> float:
        headers = getattr(getattr(e, "response", None), "headers", None) or {}
        try:
            ra = float(headers.get("retry-after"))
        except (TypeError, ValueError):
            ra = None
        s = ra if ra is not None and ra > 0 else self.cfg.retry_base_s * 2 ** (attempt - 1)
        return min(s, self.cfg.retry_max_s)

    def _note_error(self, e: BaseException | None, kind: str, k: tuple[str, str], message: str | None = None) -> None:
        self.stats["errors"] += 1
        self.last_error = {"class": type(e).__name__ if e is not None else "Unparseable",
                           "message": message or short_error(e), "kind": kind, "demo": self.is_demo(k),
                           "at": _now_iso()}
        self.log(f"[live-judge] {kind} error on {k[0]}: {self.last_error['class']}: {self.last_error['message']}")
        self._write_status()

    def _check_caps(self, req: dict) -> None:
        """The full caps (also for demo questions): reached -> the worker stops."""
        if self.cfg.max_requests is not None and self.stats["model_calls"] >= self.cfg.max_requests:
            self.stop_reason = f"max_requests ({self.cfg.max_requests}) reached"
            raise CapReached(self.stop_reason)
        worst = self.asker.worst_usd(req)
        if self.spent + worst > self.cfg.max_usd + 1e-12:
            self.stop_reason = (f"max_usd: US${self.spent:.4f} spent, the next call could cost up to US${worst:.4f} "
                                f"(cap US${self.cfg.max_usd:.2f})")
            raise CapReached(self.stop_reason)

    def background_open(self, req: dict) -> bool:
        """May a background question still be asked? False once the calls or money left are only the demo
        reserve; from then on the worker answers demo questions only (it does not stop)."""
        if self.background_done:
            return False
        why = None
        bg_cap = None if self.cfg.max_requests is None else self.cfg.max_requests - self.cfg.demo_reserve_requests
        if bg_cap is not None and self.stats["model_calls"] >= bg_cap:
            why = f"{self.stats['model_calls']} of {self.cfg.max_requests} calls used"
        else:
            worst = self.asker.worst_usd(req)
            if self.spent + worst > self.cfg.max_usd - self.cfg.demo_reserve_usd + 1e-12:
                why = f"US${self.spent:.4f} of US${self.cfg.max_usd:.2f} spent"
        if why is None:
            return True
        self.background_done = True
        self.background_reason = (f"background allowance used ({why}); the reserve of "
                                  f"{self.cfg.demo_reserve_requests} calls / US${self.cfg.demo_reserve_usd:.2f} "
                                  f"is kept for sent records")
        self.log(f"[live-judge] {self.background_reason}")
        self._write_status()
        return False

    def background_due(self) -> bool:
        """The background pace: at most ``background_per_min`` background model calls per minute."""
        bg = self.cfg.background_per_min
        return bg is None or self.clock() - self._last_bg >= 60.0 / bg

    # -- selection --------------------------------------------------------------------------------------
    def _read_injections(self) -> None:
        """New whole lines of the injection log (records sent from the page since this worker started; lines
        written before the start are skipped at start): noted in ``_sent`` and kept for :meth:`prefetch_views`."""
        p = self.cfg.injections_path
        if p is None or not Path(p).exists():
            return
        size = Path(p).stat().st_size
        if size <= self._inj_pos:
            return
        with Path(p).open("rb") as f:
            f.seek(self._inj_pos)
            chunk = f.read(size - self._inj_pos)
        end = chunk.rfind(b"\n") + 1          # only whole lines; the rest is read next time
        self._inj_pos += end
        for ln in chunk[:end].decode("utf-8", "replace").splitlines():
            try:
                e = json.loads(ln)
            except json.JSONDecodeError:
                continue
            if not isinstance(e, dict):
                continue
            self._new_injections.append(e)
            x = e.get("expect") or {}
            if e.get("event_id"):
                promise = e.get("kind") == "model_question" or x.get("kind") == "model_question"
                self._sent[str(e["event_id"])] = x.get("criterion_id") if promise else None

    def demo_request_ids(self) -> tuple[list[str], set[str]]:
        """Questions of records sent from the page since this worker started, from the stream's trace rows: the
        newest record first (the one on screen), within a record its promised question first. Returns the
        request ids in that order and the promised ones (at most one per record: the request of the criterion
        its model-question scenario promised; a rule-out scenario promises none). Traces of records sent before
        the worker started, and traces of any other event, are left out."""
        self._read_injections()
        if not self._sent:
            return [], set()
        rows = self.drain._q("SELECT to_regclass('event_traces') IS NOT NULL")
        if not rows or not rows[0][0]:
            return [], set()
        out: list[str] = []
        promised: set[str] = set()
        for (payload,) in self.drain._q("SELECT payload FROM event_traces WHERE event_id = ANY(%s) "
                                        "ORDER BY batch_id DESC, patient_id, seq", (sorted(self._sent),)):
            p = payload if isinstance(payload, dict) else json.loads(payload)
            eid = str(p.get("event_id") or "")
            if not is_demo_event(p) or eid not in self._sent:
                continue
            reqs = [r for r in p.get("requests") or [] if r.get("request_id")]
            cid = self._sent[eid]
            first = next((r for r in reqs if cid and r.get("criterion_id") == cid), None)
            if first is not None:
                promised.add(first["request_id"])
                reqs = [first] + [r for r in reqs if r is not first]
            out += [r["request_id"] for r in reqs]
        return out, promised

    _COLS = ("SELECT l.patient_id, l.criterion_id, l.nct_id, l.facts_hash, l.request_id, l.criterion_kind, "
             "extract(epoch FROM l.ts)::bigint, p.blocking, p.status, t.n_facts, t.view_status "
             "FROM judge_latest l JOIN pair_status p ON p.patient_id = l.patient_id AND p.nct_id = l.nct_id "
             "LEFT JOIN judge_tasks t ON t.criterion_id = l.criterion_id AND t.facts_hash = l.facts_hash ")
    _PENDING = ("l.request_id IS NOT NULL AND p.tracked AND p.status <> 'ineligible' AND (t.criterion_id IS NULL OR "
                "(t.status = 'open' AND coalesce(t.view_status, 'current') = 'current'))")

    def select(self) -> list[tuple]:
        """Pending questions in priority order, not asked before: those of records sent since the worker
        started first (the promised ones before all others), then the rest."""
        out, seen = [], set()
        demo, promised = self.demo_request_ids()
        self._demo_keys = set()
        if demo:
            rows = self.drain._q(self._COLS + f"WHERE {self._PENDING} AND l.request_id = ANY(%s)", (demo,))
            pos = {rid: i for i, rid in enumerate(demo)}
            # promised questions of all sent records first (newest record first), then their other questions
            rows.sort(key=lambda r: (r[4] not in promised, pos.get(r[4], 1 << 30)))
            pend = [r for r in rows if not self._skip((r[1], r[3]))]
            for r in pend:
                if (r[1], r[3]) not in seen and len(out) < self.cfg.select_limit:
                    seen.add((r[1], r[3]))
                    out.append(r)
                    if r[4] in promised:
                        self._demo_keys.add((r[1], r[3]))
            # a step takes at most select_limit of them, so a newer sent record is seen within one step
            self.stats["demo_questions_pending"] = len({(r[1], r[3]) for r in pend})
        self._sent_keys = set(seen)
        active = self.active_patients()
        rows = self.drain._q(self._COLS + f"WHERE {self._PENDING} ORDER BY (l.patient_id = ANY(%s)), p.blocking, "
                             "l.ts DESC, l.patient_id, l.criterion_id LIMIT %s",
                             (sorted(active), self.cfg.select_limit + len(self.asked) + len(self._cooldown)))
        for r in rows:
            k = (r[1], r[3])
            if self._skip(k):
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
        n = 0
        self._read_injections()
        new, self._new_injections = self._new_injections, []
        rows = []
        for e in new:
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
            if k not in info or self._skip(k):
                continue
            if n and self.demo_signal() != sig0:
                self.stats["preempted"] = self.stats.get("preempted", 0) + 1
                break
            fz, kind, text = info[k]
            if not (text or "").strip():
                self._mark_asked({"criterion_id": k[0], "facts_hash": k[1], "request_id": r[4]}, "no_text")
                continue
            req = self.drain._request(k, r, fz, kind, text)
            if not self.is_demo(k) and shortcut_verdict(req) is None:
                # a background question for the model: full caps (reached -> stop), then the allowance left
                # after the demo reserve, then the background pace; held questions stay open for later
                self._check_caps(req)
                if not self.background_open(req) or not self.background_due():
                    continue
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
        except Exception as e:  # e.g. the database went away: say so in the status file before ending
            self.stop_reason = f"worker error ({type(e).__name__}: {short_error(e, 120)})"
            self.log(f"[live-judge] stopped: {self.stop_reason}")
            self._write_status(stopped=True)
            raise
        self._write_status(stopped=True)
        return self.status(stopped=True)

    # -- status ---------------------------------------------------------------------------------------
    def status(self, stopped: bool = False) -> dict:
        phase = "stopped" if stopped else ("demo_only" if self.background_done else "answering")
        return {"pid": os.getpid(), "wall": self.clock(), "started": self.started, "mode": self.cfg.mode,
                "model": self.asker.model, "spent_usd": round(self.spent, 6), "max_usd": self.cfg.max_usd,
                "max_requests": self.cfg.max_requests, "rate": self.cfg.rate, "pending": self.pending,
                "demo_reserve_requests": self.cfg.demo_reserve_requests,
                "demo_reserve_usd": self.cfg.demo_reserve_usd, "background_per_min": self.cfg.background_per_min,
                "phase": phase, "background_done": self.background_done,
                "background_reason": self.background_reason, "last_error": self.last_error,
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


def cap_line(asker, max_usd: float, max_requests: int, reserve_requests: int = 0, reserve_usd: float = 0.0) -> str:
    """The one line a live run prints before its first call: this run's cap and the ledger it is charged to."""
    total = getattr(asker, "ledger_total", None)
    limit = getattr(asker, "ledger_limit", None)
    ledger = f"ledger US${total:.4f}, stops at US${limit:.4f}" if total is not None else "no ledger (stub)"
    reserve = (f" (of which {reserve_requests} calls / US${reserve_usd:.2f} kept for sent records)"
               if reserve_requests or reserve_usd else "")
    return f"[live-judge] cap US${max_usd:.2f} / {max_requests} calls this run{reserve}; {ledger}"


def read_status(path: Path) -> dict | None:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


__all__ = ["CapReached", "CloudAsker", "HARD_MAX_USD", "LIVE_BACKGROUND_PER_MIN", "LIVE_DEMO_RESERVE_REQUESTS",
           "LIVE_DEMO_RESERVE_USD", "LiveJudge", "LiveJudgeConfig", "STUB_LIVE_MODEL", "StubAsker", "cap_line",
           "check_caps", "classify_error", "make_asker", "read_status", "short_error", "shortcut_verdict"]
