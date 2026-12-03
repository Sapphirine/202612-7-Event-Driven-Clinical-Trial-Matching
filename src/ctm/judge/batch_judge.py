"""Batch judging for the stream bridge: many requests -> Message Batches -> answers (resumable).

Entry point for the bridge: :func:`ctm.judge.bridge_adapter.judge_batch` (``--judge-batch
ctm.judge.bridge_adapter:judge_batch``). The bridge passes a list of request dicts (the judge contract)
and accepts answers in any order and possibly fewer; a request without an answer stays pending and may be
sent again later.

Per call:

1. **No model call**: a request without criterion text is skipped (stays pending); a request without a
   stored fact view gets ``unknown`` (tier ``rule``); no recorded fact behind the criterion -> the
   no-facts shortcut (tier ``rule``); then the answer cache (tier ``cache``), keyed by criterion text,
   facts_hash, prompt version and the service key (model, thinking, effort, max_tokens, re-check).
2. **Batches already submitted** for the same question (same config) are used first: an unfinished one
   is polled and collected, a collected one gives its stored answers. Nothing is submitted twice.
3. **New questions** go to the Batch API in chunks (``chunk`` requests, <= 100,000 per batch). Before each
   submit the spend guard admits only as many requests as fit: ``ledger total + n x estimate <= limit``
   (estimate = measured mean batch cost per structured request x 1.5); the max_tokens worst case is
   logged as an upper bound. Requests that do not fit are not sent and not returned (logged).
4. Each submitted batch is written to ``batch_dir/<batch id>.json`` (ids, config, time) **before**
   polling. Results are matched by ``custom_id``, never by position; usage is recorded per request in the
   ledger once (by batch id + custom id). Errored / expired / canceled / unparseable results are not
   returned and are counted; such a question is re-sent on a later call, at most ``max_attempts`` times.
5. **Optional Sonnet re-check** (off by default): answers that would rule the patient out (exclusion
   ``met`` / inclusion ``not_met``) go as a second batch to Sonnet 5.5, limited by ``escalate_max_usd``
   (spent on re-checks so far, from the ledger). The final answer is Sonnet's and records both verdicts.
   A rule-out that could not be re-checked (re-check budget) is returned with Haiku's verdict, marked
   ``escalation_skipped``, and not cached.

If the process dies after a submit, the next call with the same questions collects that batch; if it dies
after the results were fetched, they are in the batch file (and the cache), so the next call answers from
there without any new spend. The one unprotected window is between the API accepting a batch and the file
being written (a few milliseconds); a batch lost there is paid but never read.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from ctm.convert.llm import SpendGuard, cost_usd, message_text, usage_dict

from .clients import CloudClient
from .contract import JudgeAnswer, JudgeRequest, text_hash
from .facts import is_uninformative
from .prompt import PROMPT_VERSION, parse_answer
from .service import AnswerCache

# measured mean batch cost per STRUCTURED request (Batch API runs on the TrialGPT criteria), US$
MEASURED_USD = {("claude-haiku-5-5", "adaptive"): 0.00012, ("claude-haiku-5-5", "off"): 0.000072,
                ("claude-sonnet-5-5", "off"): 0.00136}
SAFETY = 1.5
MAX_BATCH_REQUESTS = 100_000
SONNET = "claude-sonnet-5-5"

_BAD_SUFFIX = re.compile(r'^(?P<body>\{.*")\s*,\s*"\}"\s*\}\s*$', re.S)


def parse_answer_repaired(text: str) -> tuple[tuple[str, float, str] | None, bool]:
    """``(parsed, repaired)``. Strict repair of one measured defect only: a valid object whose last member
    is followed by a stray ``, "}"}`` (``{"verdict": "met", ..., "evidence": "x", "}"}``) is read as the
    object without that suffix. Anything else that :func:`parse_answer` rejects stays unparseable."""
    p = parse_answer(text)
    if p is not None:
        return p, False
    m = _BAD_SUFFIX.match((text or "").strip())
    if m:
        try:
            obj = json.loads(m.group("body") + "}")
        except json.JSONDecodeError:
            return None, False
        if isinstance(obj, dict):
            p = parse_answer(json.dumps(obj))
            if p is not None:
                return p, True
    return None, False


def rule_out(kind: str, verdict: str | None) -> bool:
    return (kind == "exclusion" and verdict == "met") or (kind == "inclusion" and verdict == "not_met")


def request_from_dict(d: dict) -> JudgeRequest:
    """A bridge request dict (ids, ts and facts may be None) as a :class:`JudgeRequest`."""
    kind = d.get("criterion_kind") or "inclusion"
    if kind not in ("inclusion", "exclusion"):
        kind = "inclusion" if str(kind).startswith("inc") else "exclusion"
    return JudgeRequest(str(d.get("request_id") or ""), str(d.get("patient_id") or ""), str(d.get("trial_id") or ""),
                        str(d["criterion_id"]), d.get("criterion_text") or "", kind,
                        int(d["ts"]) if d.get("ts") is not None else 0, str(d["facts_hash"]), d.get("facts") or {})


def qkey(req: JudgeRequest) -> str:
    """The question: criterion text + facts_hash + kind (what the model is asked)."""
    return hashlib.sha1(f"{text_hash(req.criterion_text)}|{req.facts_hash}|{req.criterion_kind}".encode()).hexdigest()[:24]


class BatchResumeError(RuntimeError):
    """A submit may already have happened and cannot be confirmed or ruled out: refuse to pay twice."""


@dataclass
class BatchJudgeConfig:
    max_usd: float                                  # limit on the judge ledger TOTAL
    ledger: Path
    batch_dir: Path
    cache_path: Path | None
    model: str = "claude-haiku-5-5"
    thinking: str = "adaptive"
    effort: str = "low"
    max_tokens: int = 2000
    chunk: int = 10_000
    escalate: bool = False                          # Sonnet re-check of rule-out answers
    escalate_max_usd: float = 0.0                   # limit on re-check spend (ledger, purpose ``<purpose>:recheck``)
    shortcut: bool = True
    poll_s: float = 30.0
    max_wait_s: float = 3600.0                      # per call; an unfinished batch is collected on a later call
    max_attempts: int = 2                           # sends per question after errored / unparseable results
    purpose: str = "judge:bridge"
    prompt_version: str = PROMPT_VERSION
    list_scan: int = 500                            # batches looked at when resolving an intent without a batch id
    list_window_s: float = 6 * 3600                 # ... created within this long after the intent (if known)
    abandon_after_s: float = 120.0                  # an intent younger than this is never declared "not created"
    est_usd_per_request: float | None = None        # override of the measured mean (x SAFETY) in the guard

    def client_for(self, guard: SpendGuard, model: str | None = None) -> CloudClient:
        if model == SONNET:
            return CloudClient(guard, client_factory=lambda: None, model=SONNET, max_tokens=300,
                               prompt_version=self.prompt_version)
        return CloudClient(guard, client_factory=lambda: None, model=self.model, thinking=self.thinking,
                           effort=self.effort, max_tokens=self.max_tokens, prompt_version=self.prompt_version)


@dataclass
class BatchJudge:
    cfg: BatchJudgeConfig
    client_factory: Callable[[], Any] | None = None
    log: Callable[[str], None] = print
    sleep: Callable[[float], None] = time.sleep
    after_collect: Callable[[str], None] | None = None   # test hook: called after a batch is collected
    before_create: Callable[[str], None] | None = None   # test hook: after the intent file, before the create call
    after_create: Callable[[str], None] | None = None    # test hook: after the create call, before the batch file
    stats: dict = field(default_factory=lambda: {"calls": 0, "requests": 0, "answered": 0, "by_tier": {},
                                                 "not_sent_budget": 0, "failed_results": 0, "repaired": 0,
                                                 "unparseable": 0, "batches_submitted": 0, "batches_resumed": 0,
                                                 "escalated": 0, "escalation_skipped": 0, "gave_up": 0,
                                                 "no_view": 0, "intents_adopted": 0, "intents_abandoned": 0})

    def __post_init__(self):
        self.guard = SpendGuard(Path(self.cfg.ledger), self.cfg.max_usd)
        self.main = self.cfg.client_for(self.guard)
        self.recheck = self.cfg.client_for(self.guard, SONNET) if self.cfg.escalate else None
        self.cache = AnswerCache(self.cfg.cache_path) if self.cfg.cache_path else AnswerCache(None)
        Path(self.cfg.batch_dir).mkdir(parents=True, exist_ok=True)
        self._api = None

    # ------------------------------------------------------------------ config / keys
    @property
    def service_key(self) -> str:
        rc = f"rule_out:{self.recheck.config_id}" if self.recheck else "-"
        return f"batch;cloud={self.main.config_id};recheck={rc};shortcut={int(self.cfg.shortcut)}"

    @property
    def api(self):
        if self._api is None:
            from ctm.convert.llm import make_client

            self._api = (self.client_factory or make_client)()
        return self._api

    def _tier(self, tier: str) -> None:
        t = self.stats["by_tier"]
        t[tier] = t.get(tier, 0) + 1

    # ------------------------------------------------------------------ persistence
    def _path(self, bid: str) -> Path:
        return Path(self.cfg.batch_dir) / f"{bid}.json"

    def _save(self, st: dict) -> None:
        p = self._path(st["batch_id"])
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(st, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, p)

    def _states(self, kind: str, config_id: str) -> list[dict]:
        out = []
        for p in sorted(Path(self.cfg.batch_dir).glob("*.json")):
            if p.name.startswith(("intent-", "abandoned-intent-")):
                continue
            try:
                st = json.loads(p.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if st.get("kind") == kind and st.get("config_id") == config_id:
                out.append(st)
        return out

    # ------------------------------------------------------------------ the call
    def __call__(self, requests: list[dict], chunk_id: int | None = None, run: str | None = None) -> list[dict]:
        """``chunk_id`` / ``run``: the caller's chunk, recorded in the batch files. Resume itself works by question
        identity (criterion text + facts_hash + kind) in every case, with or without a chunk id."""
        self._chunk = (run, chunk_id) if chunk_id is not None else None
        self._resolve_intents()
        self.stats["calls"] += 1
        self.stats["requests"] += len(requests)
        out: list[dict] = []
        todo: dict[str, list[JudgeRequest]] = {}
        for d in requests:
            req = request_from_dict(d)
            if not req.criterion_text.strip():
                continue
            if d.get("facts") is None:
                self.stats["no_view"] += 1      # no fact view: not answered (stays pending), never sent
                continue
            if self.cfg.shortcut and "note" not in req.facts and is_uninformative(req.facts):
                v = "not_met" if req.criterion_kind == "exclusion" else "unknown"
                out.append(self._answer(req, v, 1.0, "rule", "none", "no recorded facts behind the criterion's dependencies"))
                continue
            c = self.cache.get(req, self.cfg.prompt_version, self.service_key)
            if c is not None:
                out.append(self._answer(req, c["verdict"], c["confidence"], "cache", c["model"], c["evidence"],
                                        extra={"cached_from": c["tier"]}))
                continue
            todo.setdefault(qkey(req), []).append(req)
        if todo:
            first = self._run_stage("main", self.main, {k: v[0] for k, v in todo.items()})
            final = dict(first)
            skipped: set[str] = set()
            if self.recheck is not None:
                ro = {k: todo[k][0] for k, a in first.items() if rule_out(todo[k][0].criterion_kind, a["verdict"])}
                if ro:
                    second = self._run_stage("recheck", self.recheck, ro)
                    for k in ro:
                        if k in second:
                            final[k] = {**second[k], "first_verdict": first[k]["verdict"], "first_model": first[k]["model"],
                                        "used": second[k]["model"], "cost_usd": first[k]["cost_usd"] + second[k]["cost_usd"]}
                            self.stats["escalated"] += 1
                        else:
                            skipped.add(k)
                            self.stats["escalation_skipped"] += 1
            for k, a in final.items():
                reqs = todo[k]
                extra = {kk: a[kk] for kk in ("first_verdict", "first_model", "used", "repaired", "batch_id") if kk in a}
                if k in skipped:
                    extra["escalation_skipped"] = "re-check not done (budget, or result missing); Haiku's answer kept"
                for i, req in enumerate(reqs):
                    out.append(self._answer(req, a["verdict"], a["confidence"], "cloud" if i == 0 else "cache",
                                            a["model"], a["evidence"], cost=a["cost_usd"] if i == 0 else 0.0,
                                            latency_ms=a.get("latency_ms", 0.0), extra=extra))
                if k not in skipped:
                    self.cache.put(reqs[0], JudgeAnswer.for_request(
                        reqs[0], verdict=a["verdict"], confidence=a["confidence"], tier="cloud", model=a["model"],
                        evidence=a["evidence"], prompt_version=self.cfg.prompt_version, latency_ms=0.0, cost_usd=0.0),
                        self.service_key)
        for a in out:
            self._tier(a["tier"])
        self.stats["answered"] += len(out)
        self.log(f"[judge_batch] {len(requests)} requests -> {len(out)} answers; {json.dumps(self.stats)}")
        return out

    def _answer(self, req: JudgeRequest, verdict: str, conf: float, tier: str, model: str, evidence: str,
                cost: float = 0.0, latency_ms: float = 0.0, extra: dict | None = None) -> dict:
        return JudgeAnswer.for_request(req, verdict=verdict, confidence=round(float(conf), 3), tier=tier, model=model,
                                       evidence=evidence, prompt_version=self.cfg.prompt_version,
                                       latency_ms=round(latency_ms, 1), cost_usd=round(cost, 8),
                                       extra=dict(extra or {})).to_dict()

    # ------------------------------------------------------------------ one stage (main or re-check)
    def _run_stage(self, kind: str, cl: CloudClient, qs: dict[str, JudgeRequest]) -> dict[str, dict]:
        """Answers by question key: from collected batches, by collecting open ones, then by new batches."""
        got: dict[str, dict] = {}
        attempts: dict[str, int] = {}
        open_states = []
        for st in self._states(kind, cl.config_id):
            for cid, info in st["requests"].items():
                k = info["qkey"]
                if k not in qs:
                    continue
                if st["status"] == "collected":
                    if cid in st.get("answers", {}):
                        got.setdefault(k, st["answers"][cid])
                    else:
                        attempts[k] = attempts.get(k, 0) + 1
                elif st not in open_states:
                    open_states.append(st)
        for st in open_states:
            self.stats["batches_resumed"] += 1
            self.log(f"[judge_batch] resuming {kind} batch {st['batch_id']} ({len(st['requests'])} requests)")
            if self._collect(st, cl):
                for cid, a in st["answers"].items():
                    k = st["requests"][cid]["qkey"]
                    if k in qs:
                        got.setdefault(k, a)
                for cid in st["failed"]:                   # these sends count toward max_attempts too
                    k = st["requests"][cid]["qkey"]
                    if k in qs and k not in got:
                        attempts[k] = attempts.get(k, 0) + 1
        in_flight = {info["qkey"] for st in open_states if st["status"] != "collected"
                     for info in st["requests"].values()}
        waiting = [k for k in qs if k not in got and k in in_flight]
        if waiting:
            self.log(f"[judge_batch] {len(waiting)} {kind} questions are in a batch that has not ended; not sent again")
        new = [k for k in qs if k not in got and k not in in_flight]
        gave_up = [k for k in new if attempts.get(k, 0) >= self.cfg.max_attempts]
        if gave_up:
            self.stats["gave_up"] += len(gave_up)
            self.log(f"[judge_batch] {len(gave_up)} {kind} questions failed {self.cfg.max_attempts} times; not sent again")
        new = [k for k in new if attempts.get(k, 0) < self.cfg.max_attempts]
        for i in range(0, len(new), min(self.cfg.chunk, MAX_BATCH_REQUESTS)):
            chunk = new[i:i + min(self.cfg.chunk, MAX_BATCH_REQUESTS)]
            n = self._admit(kind, cl, [qs[k] for k in chunk])
            if n < len(chunk):
                self.stats["not_sent_budget"] += len(chunk) - n
                self.log(f"[judge_batch] spend guard: {len(chunk) - n} of {len(chunk)} {kind} requests NOT sent "
                         f"(ledger ${self.guard.total():.4f}, limit ${self.cfg.max_usd:.2f}"
                         + (f", re-check limit ${self.cfg.escalate_max_usd:.2f}" if kind == "recheck" else "") + ")")
            if n == 0:
                break
            st = self._submit(kind, cl, {k: qs[k] for k in chunk[:n]})
            if self._collect(st, cl):
                for cid, a in st["answers"].items():
                    got.setdefault(st["requests"][cid]["qkey"], a)
            if n < len(chunk):
                break
        return got

    def _spent(self, purpose_suffix: str) -> float:
        p = self.cfg.purpose + purpose_suffix
        if not Path(self.cfg.ledger).exists():
            return 0.0
        t = 0.0
        for line in Path(self.cfg.ledger).read_text(encoding="utf-8").splitlines():
            if line.strip():
                r = json.loads(line)
                if r.get("purpose") == p:
                    t += r.get("usd", 0.0)
        return t

    def _estimate(self, cl: CloudClient) -> float:
        if self.cfg.est_usd_per_request and cl.model == self.cfg.model:
            return self.cfg.est_usd_per_request
        return MEASURED_USD.get((cl.model, cl.thinking), None) or cl._worst(
            JudgeRequest("", "", "", "", "x" * 3000, "inclusion", 0, "", {}), True)

    def _admit(self, kind: str, cl: CloudClient, reqs: list[JudgeRequest]) -> int:
        per = self._estimate(cl) * SAFETY
        room = self.cfg.max_usd - self.guard.total()
        if kind == "recheck":
            room = min(room, self.cfg.escalate_max_usd - self._spent(":recheck"))
        n = max(0, min(len(reqs), math.floor(room / per))) if per > 0 else len(reqs)
        worst = sum(cl._worst(r, True) for r in reqs[:n])
        self.log(f"[judge_batch] {kind}: admit {n}/{len(reqs)} at est ${per:.6f} each (= ${n * per:.4f}); "
                 f"max_tokens worst case ${worst:.4f}; room ${room:.4f}")
        return n

    def _intent_path(self, intent_id: str) -> Path:
        return Path(self.cfg.batch_dir) / f"intent-{intent_id}.json"

    def _submit(self, kind: str, cl: CloudClient, qs: dict[str, JudgeRequest]) -> dict:
        intent_id = uuid.uuid4().hex[:16]
        prefix = f"i{intent_id}-"                 # every custom_id of this batch starts with it (found by listing)
        items, reqmap = [], {}
        for i, (k, req) in enumerate(qs.items()):
            cid = f"{prefix}{i:06d}"
            items.append({"custom_id": cid, "params": cl.params(req)})
            reqmap[cid] = {"qkey": k, "criterion_id": req.criterion_id, "facts_hash": req.facts_hash,
                           "criterion_kind": req.criterion_kind, "text_hash": text_hash(req.criterion_text),
                           "request_id": req.request_id}
        run, chunk_id = self._chunk if self._chunk else (None, None)
        st = {"batch_id": None, "intent_id": intent_id, "cid_prefix": prefix, "kind": kind, "config_id": cl.config_id,
              "service_key": self.service_key, "model": cl.model, "run": run, "chunk_id": chunk_id,
              "chunk_key": f"{run}:{chunk_id}" if chunk_id is not None else None,
              "request_hash": hashlib.sha1("|".join(sorted(qs)).encode()).hexdigest(),
              "created": time.strftime("%Y-%m-%dT%H:%M:%S"), "created_epoch": time.time(), "status": "intent",
              "requests": reqmap, "answers": {}, "failed": {}}
        ip = self._intent_path(intent_id)
        tmp = ip.with_suffix(".tmp")
        tmp.write_text(json.dumps(st, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, ip)                       # 1. the intent, BEFORE the create call
        if self.before_create is not None:
            self.before_create(intent_id)
        b = self.api.messages.batches.create(requests=items)
        if self.after_create is not None:
            self.after_create(b.id)
        st["batch_id"], st["status"] = b.id, "submitted"
        self._save(st)                            # 2. the batch file, before any polling
        ip.unlink(missing_ok=True)                # 3. the intent is now covered by the batch file
        self.stats["batches_submitted"] += 1
        self.log(f"[judge_batch] submitted {kind} batch {b.id}: {len(items)} requests ({cl.config_id})")
        return st

    def _resolve_intents(self) -> None:
        """Intents without a batch file: the process died around the create call. Find the batch through the
        batch listing (custom_id prefix of the intent) or decide safely that it was never created."""
        intents = sorted(Path(self.cfg.batch_dir).glob("intent-*.json"))
        if not intents:
            return
        known = set()
        for p in Path(self.cfg.batch_dir).glob("*.json"):
            if p.name.startswith(("intent-", "abandoned-intent-")):
                continue
            try:
                st = json.loads(p.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            known.add(st.get("batch_id"))
            if st.get("intent_id"):
                known.add("intent:" + st["intent_id"])
        for ip in intents:
            it = json.loads(ip.read_text(encoding="utf-8"))
            if "intent:" + it["intent_id"] in known:     # died after writing the batch file, before removing this
                ip.unlink(missing_ok=True)
                continue
            found, unsure = self._find_batch(it, known)
            if found:
                it["batch_id"], it["status"] = found, "submitted"
                it["adopted_from_listing"] = True
                self._save(it)
                ip.unlink(missing_ok=True)
                known.add(found)
                self.stats["intents_adopted"] += 1
                self.log(f"[judge_batch] intent {it['intent_id']}: found its batch {found} in the batch listing")
            elif unsure:
                raise BatchResumeError(
                    f"intent {ip} (run={it.get('run')}, chunk={it.get('chunk_id')}, {len(it['requests'])} requests) "
                    f"has no batch id, and batch(es) {', '.join(unsure)} could be it (still running with the same "
                    f"number of requests, or not all batches could be checked). Nothing was submitted. Run again after "
                    f"those batches ended (their custom_ids then show whether one belongs to this intent: prefix "
                    f"{it['cid_prefix']}); if you are sure none of them does, delete the intent file to allow a new submit.")
            elif time.time() - float(it.get("created_epoch") or 0) < self.cfg.abandon_after_s:
                raise BatchResumeError(
                    f"intent {ip} is only {time.time() - float(it.get('created_epoch') or 0):.0f} s old and no batch "
                    f"with its custom_ids is listed yet (the listing may lag a fresh create). Nothing was submitted; "
                    f"run again in {self.cfg.abandon_after_s:.0f} s.")
            else:
                ip.rename(ip.with_name(ip.name.replace("intent-", "abandoned-intent-", 1)))
                self.stats["intents_abandoned"] += 1
                self.log(f"[judge_batch] intent {it['intent_id']}: no batch with its custom_ids exists; "
                         f"its {len(it['requests'])} questions may be submitted again")

    def _find_batch(self, it: dict, known: set) -> tuple[str | None, list[str]]:
        """(batch id, []) when an ended batch carries the intent's custom_id prefix; (None, [batch ids that might
        be it]) when that cannot be ruled out yet; (None, []) when no listed batch can be it."""
        n = len(it["requests"])
        t_int = it.get("created_epoch")
        unsure: list[str] = []
        try:
            for i, b in enumerate(self.api.messages.batches.list(limit=100)):
                if i >= self.cfg.list_scan:
                    unsure.append(f"(more than {self.cfg.list_scan} batches listed; the rest not checked)")
                    break
                if b.id in known:
                    continue
                ca = getattr(b, "created_at", None)
                ts = ca.timestamp() if hasattr(ca, "timestamp") else None
                if ts is not None and t_int is not None and not (t_int - 300 <= ts <= t_int + self.cfg.list_window_s):
                    continue
                if b.processing_status == "ended":
                    first = next(iter(self.api.messages.batches.results(b.id)), None)
                    if first is not None and str(first.custom_id).startswith(it["cid_prefix"]):
                        return b.id, []
                    continue
                rc = getattr(b, "request_counts", None)
                total = None if rc is None else sum(int(getattr(rc, f, 0) or 0) for f in
                                                    ("processing", "succeeded", "errored", "canceled", "expired"))
                if total is None or total == n:
                    unsure.append(b.id)
        except Exception as e:  # noqa: BLE001 - listing failed: cannot decide, so do not resubmit
            raise BatchResumeError(f"could not list batches to resolve intent {it['intent_id']} "
                                   f"({type(e).__name__}); nothing submitted, run again later") from e
        return None, unsure

    def _ledger_ids(self, bid: str) -> set[str]:
        out = set()
        p = Path(self.cfg.ledger)
        if p.exists():
            for line in p.read_text(encoding="utf-8").splitlines():
                if bid in line:
                    r = json.loads(line)
                    if r.get("batch_id") == bid:
                        out.add(r.get("custom_id"))
        return out

    def _collect(self, st: dict, cl: CloudClient) -> bool:
        """Poll until the batch ends (or ``max_wait_s``), then read results by custom_id. True if collected."""
        bid = st["batch_id"]
        t0 = time.time()
        while True:
            b = self.api.messages.batches.retrieve(bid)
            if b.processing_status == "ended":
                break
            if time.time() - t0 > self.cfg.max_wait_s:
                self.log(f"[judge_batch] batch {bid} still {b.processing_status}; collected on a later call")
                return False
            self.sleep(self.cfg.poll_s)
        wall = (time.time() - t0) * 1000
        booked = self._ledger_ids(bid)
        purpose = self.cfg.purpose + (":recheck" if st["kind"] == "recheck" else "")
        for res in self.api.messages.batches.results(bid):
            cid = res.custom_id
            if cid not in st["requests"]:
                continue
            rtype = res.result.type
            if rtype != "succeeded":
                st["failed"][cid] = rtype
                self.stats["failed_results"] += 1
                continue
            m = res.result.message
            u = usage_dict(m.usage)
            if cid not in booked:
                self.guard.record(purpose, cl.model, u, batch=True, batch_id=bid, custom_id=cid,
                                  stop_reason=getattr(m, "stop_reason", None), config=cl.config_id)
            text = message_text(m)
            p, repaired = parse_answer_repaired(text)
            if p is None:
                st["failed"][cid] = "unparseable"
                st.setdefault("raw", {})[cid] = text[:2000]
                self.stats["unparseable"] += 1
                continue
            self.stats["repaired"] += int(repaired)
            st["answers"][cid] = {"verdict": p[0], "confidence": p[1], "evidence": p[2], "model": cl.model,
                                  "cost_usd": cost_usd(cl.model, u, batch=True), "latency_ms": wall,
                                  "stop_reason": getattr(m, "stop_reason", None), "batch_id": bid,
                                  **({"repaired": True} if repaired else {})}
        st["status"] = "collected"
        st["collected"] = time.strftime("%Y-%m-%dT%H:%M:%S")
        self._save(st)
        if self.after_collect is not None:
            self.after_collect(bid)
        return True


__all__ = ["BatchJudge", "BatchJudgeConfig", "BatchResumeError", "MEASURED_USD", "parse_answer_repaired", "qkey", "request_from_dict",
           "rule_out"]
