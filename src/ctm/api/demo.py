"""Live demo routes: what the pipeline is doing now, and (with demo controls on) sending one record and tracing it.

``GET /api/pipeline`` (always): the state of each stage, cached for about one second, read-only::

    {mode: "stored" | "live",
     kafka:  {topic, end_offset, read_offset, lag},                       # null without a topic / Kafka
     stream: {batch_id, batch_events, batch_ms, committed_at, events_per_s},
     store:  {schema, pairs, last_write_at},
     judge:  {mode: "off" | "stub" | "live", model, pending, answered_last_min, spent_usd,
              phase: "answering" | "demo_only" | "stopped", errors, last_error: {class, message, demo, at}, ...}}

``mode`` is ``live`` while batches are being committed (the newest less than ``LIVE_AFTER_S`` old).

Demo controls (``--demo-controls``; off by default, and then these routes do not exist, so they answer 404):

* ``GET /api/demo/scenarios`` - records whose effect on a trial match was checked offline at start-up
  (:mod:`ctm.stream.scenarios`): ``[{id, title, description, patient_id, nct_id, kind, ...}]``;
* ``POST /api/demo/events {scenario_id}`` - checks the scenario again at the current simulated time, then hands
  the record to the paced producer, which writes it to Kafka in time order (:mod:`ctm.stream.demo_inject`);
  returns ``{event_id, produced_at, offset}``. Nothing is written to the database;
* ``GET /api/trace/{event_id}`` - the record's way through the pipeline: produced, read by Spark (batch),
  evaluated (index-selected rules of all rules, evaluations run), committed, and for each question it raised
  for the model: asked, answered, applied (:func:`assemble_trace`).
"""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from fastapi import HTTPException
from fastapi.responses import Response
from pydantic import BaseModel, Field

from ctm.api.settings import check_schema

LIVE_AFTER_S = 30.0
JUDGE_STALE_S = 30.0


def _j(obj) -> Response:
    return Response(json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=str),
                    media_type="application/json")


def _iso(v) -> str | None:
    """One timestamp format everywhere: ISO 8601 UTC, millisecond precision, ``Z`` suffix."""
    if v is None:
        return None
    if isinstance(v, (int, float)):
        d = datetime.fromtimestamp(float(v), tz=timezone.utc)
    elif isinstance(v, datetime):
        d = v if v.tzinfo else v.replace(tzinfo=timezone.utc)
    else:
        try:
            d = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
        except ValueError:
            return str(v)
        if d.tzinfo is None:
            d = d.replace(tzinfo=timezone.utc)
    return d.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{d.microsecond // 1000:03d}Z"


def _criteria(v) -> list[str]:
    """Criterion ids as a list (the stream stores them ``|``-joined)."""
    if v is None:
        return []
    if isinstance(v, (list, tuple)):
        return [str(x) for x in v if x not in (None, "")]
    return [x for x in str(v).split("|") if x]


def _norm_change(c: dict) -> dict:
    out = dict(c)
    if "criteria" in out:
        out["criteria"] = _criteria(out["criteria"])
    for k in ("ts", "at", "changed_at", "event_ts", "created_at"):   # ts: simulated time, epoch seconds
        if k in out and out[k] is not None:
            out[k] = _iso(out[k])
    return out


_Q_TIMES = ("asked_at", "answered_at", "delivered_at", "applied_at", "raised_at", "created_at")


def _epoch(v) -> float | None:
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, datetime):
        return v.timestamp()
    try:
        return datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _ms(a, b) -> int | None:
    ea, eb = _epoch(a), _epoch(b)
    return None if ea is None or eb is None else int(round((eb - ea) * 1000))


def _last_error(e) -> dict | None:
    """The judge worker's last failed call as the page may show it: class and a short message only."""
    if not isinstance(e, dict) or not e.get("class"):
        return None
    return {"class": str(e["class"])[:60], "message": str(e.get("message") or "")[:160],
            "demo": bool(e.get("demo")), "at": _iso(e.get("at"))}


def _offset(progress, key: str, topic: str | None) -> int | None:
    """``sources[0].<key>`` of a query progress: ``{topic: {"0": n}}`` (a JSON string or an object)."""
    if not progress:
        return None
    p = progress if isinstance(progress, dict) else json.loads(progress)
    for src in p.get("sources") or []:
        v = src.get(key)
        if isinstance(v, str):
            try:
                v = json.loads(v)
            except json.JSONDecodeError:
                continue
        if not isinstance(v, dict):
            continue
        parts = v.get(topic) if topic else next(iter(v.values()), None)
        if isinstance(parts, dict) and parts:
            return int(sum(int(x) for x in parts.values()))
    return None


# ------------------------------------------------------------------ trace assembly (pure)


def consequence(expect: dict | None, trace: dict | None, changes: list[dict]) -> dict:
    """Did the promised effect happen? From the stream's trace of the record (exact for its own burst)."""
    if not expect:
        return {"promised": None, "happened": None}
    expect = dict(expect)
    if "criteria" in expect:
        expect["criteria"] = _criteria(expect["criteria"])
    if trace is None:
        return {"promised": expect, "happened": None, "detail": "not processed yet"}
    n = expect.get("nct_id")
    tch = [_norm_change(c) for c in (trace.get("changes") or []) if c.get("nct_id") == n] or \
          [_norm_change(c) for c in changes if c.get("nct_id") == n]
    if expect["kind"] == "rule_out":
        hit = any(c.get("to_status") == "ineligible" for c in tch)
        detail = tch[0] if tch else "no status change of that trial"
    elif expect["kind"] == "fewer_items":
        hit = any(c.get("to_status") in ("eligible", "possible") and c.get("from_blocking") is not None
                  and c.get("to_blocking") is not None and c["to_blocking"] < c["from_blocking"] for c in tch)
        detail = tch[0] if tch else "no change of that trial"
    else:
        reqs = [r for r in trace.get("requests") or [] if r.get("criterion_id") == expect.get("criterion_id")]
        hit = bool(reqs)
        detail = dict(reqs[0], criteria=_criteria(reqs[0].get("criteria") or reqs[0].get("criterion_id"))) \
            if reqs else "no question for that criterion"
    return {"promised": expect, "happened": hit, "detail": detail}


def assemble_trace(inj: dict, trace_row: dict | None, batch: dict | None, changes: list[dict],
                   questions: list[dict]) -> dict:
    """The stages of one demo record.

    ``inj``: the injection log entry (event id, offset, produced_at, scenario and its promised effect);
    ``trace_row``: the stream's ``event_traces`` row ({batch_id, payload}); ``batch``: that batch's
    ``batch_metrics`` row (started_at, committed_at, events_applied, progress); ``changes``: ``status_changes``
    rows of the event; ``questions``: per model question {criterion_id, nct_id, request_id, asked_at,
    answered_at, delivered_at, applied_at, applied_batch, outcome, verdict, model, tier}."""
    tr = None
    if trace_row is not None:
        p = trace_row.get("payload")
        tr = p if isinstance(p, dict) else json.loads(p) if p else None
    promised_cid = (inj.get("expect") or {}).get("criterion_id") if (inj.get("expect") or {}).get("kind") == \
        "model_question" else None
    questions = [{"verdict": None, "confidence": None, "evidence": None, "criterion_text": None, **q,
                  **{k: _iso(q[k]) for k in _Q_TIMES if q.get(k) is not None},
                  "promised": promised_cid is not None and q.get("criterion_id") == promised_cid} for q in questions]
    for q in questions:
        if isinstance(q.get("change"), dict):
            q["change"] = _norm_change(q["change"])
    nums = {"batch_id": None, "batch_events": None, "offset_first": None, "offset_last": None, "step_ms": None,
            "rules_selected_tracked": None, "n_status_changes": None, "n_model_questions": None}
    stages: list[dict] = [{"name": "produced", "at": _iso(inj.get("produced_at")),
                           "detail": f"Kafka offset {inj.get('offset')}, simulated time {_iso(inj.get('ts_iso'))} "
                                     f"({inj.get('via', 'producer')})"}]
    if tr is None or batch is None:
        stages.append({"name": "read by Spark", "at": None, "detail": "waiting for the stream"})
    else:
        so, eo = _offset(batch.get("progress"), "startOffset", inj.get("topic")), \
            _offset(batch.get("progress"), "endOffset", inj.get("topic"))
        rng = f", offsets {so}-{eo - 1}" if so is not None and eo is not None else ""
        nums.update(batch_id=int(trace_row["batch_id"]),
                    batch_events=int(batch["events_applied"]) if batch.get("events_applied") is not None else None,
                    offset_first=so, offset_last=eo - 1 if eo is not None else None,
                    step_ms=round((tr.get("step_us") or 0) / 1000, 1),
                    rules_selected_tracked=tr.get("selected_tracked"),
                    n_status_changes=len(tr.get("changes") or []), n_model_questions=len(tr.get("requests") or []))
        stages.append({"name": "read by Spark", "at": _iso(batch.get("started_at")),
                       "detail": f"batch {trace_row['batch_id']} ({batch.get('events_applied')} events{rng})"})
        sel = tr.get("selected_tracked")
        stages.append({"name": "evaluated", "at": _iso(tr.get("at")),
                       "detail": f"index selected {tr.get('selected_index')} of {tr.get('rules_total')} rules "
                                 f"({sel} of them on trials the patient is tracked for); "
                                 f"{tr.get('evaluations')} evaluations, {round((tr.get('step_us') or 0) / 1000, 1)} ms"})
        nch = len(tr.get("changes") or [])
        nq = len(tr.get("requests") or [])
        stages.append({"name": "committed", "at": _iso(batch.get("committed_at")),
                       "detail": f"{nch} status change(s), {nq} model question(s) written to PostgreSQL"})
    for q in questions:
        c = q["criterion_id"]
        if q.get("asked_at"):
            stages.append({"name": "model asked", "at": _iso(q["asked_at"]), "detail": f"{c} ({q.get('nct_id')})"})
        if q.get("answered_at"):
            stages.append({"name": "model answered", "at": _iso(q["answered_at"]),
                           "detail": f"{c}: {q.get('verdict')} ({q.get('model')}, {q.get('tier')})"})
        if q.get("applied_at"):
            stages.append({"name": "answer applied", "at": _iso(q["applied_at"]),
                           "detail": f"{c}: {q.get('outcome')} in batch {q.get('applied_batch')}"
                                     + (f"; {q['change']}" if q.get("change") else "")})
    t_prod, t_commit = inj.get("produced_at"), (batch or {}).get("committed_at") if tr is not None else None
    timings = {"produced_to_committed_ms": _ms(t_prod, t_commit) if t_commit else None}
    qt = [(_ms(t_commit, q.get("applied_at")), _ms(q.get("asked_at"), q.get("applied_at")))
          for q in questions if q.get("applied_at") and t_commit]
    if qt:
        timings["question_raised_to_answer_applied_ms"] = [a for a, _ in qt]
        timings["question_asked_to_answer_applied_ms"] = [b for _, b in qt]
    return {"event_id": inj.get("event_id"), "scenario_id": inj.get("scenario_id"), "patient_id": inj.get("patient_id"),
            "nct_id": inj.get("nct_id"), "stages": stages, **nums,
            "rules_checked": tr.get("selected_tracked") if tr else None,
            "rules_selected_by_index": tr.get("selected_index") if tr else None,
            "rules_total": tr.get("rules_total") if tr else None,
            "evaluations": tr.get("evaluations") if tr else None,
            # a change of the record's own burst happened at the record's simulated second
            "status_changes": [_norm_change({"ts": inj.get("ts"), **c}) if inj.get("ts") is not None else
                               _norm_change(c) for c in ((tr.get("changes") if tr else None) or changes)],
            "model_questions": questions, "consequence": consequence(inj.get("expect"), tr, changes),
            "timings": timings}


# ------------------------------------------------------------------ state behind the routes


class _TTL:
    def __init__(self, seconds: float):
        self.seconds = seconds
        self._v: tuple[float, Any] | None = None
        self._lock = threading.Lock()

    def get(self, make: Callable[[], Any]):
        with self._lock:
            if self._v is not None and time.monotonic() - self._v[0] < self.seconds:
                return self._v[1]
            v = make()
            self._v = (time.monotonic(), v)
            return v


class Demo:
    def __init__(self, settings, store, finder_factory: Callable[["Demo"], Any] | None = None,
                 offsets: Callable[[str], int | None] | None = None):
        from ctm.stream.demo_inject import SpoolPaths

        self.s = settings
        self.store = store
        self.R = check_schema(settings.schema)
        self.paths = SpoolPaths(Path(settings.demo_dir))
        self._pipe = _TTL(1.0)
        self._consumer = None
        self._klock = threading.Lock()
        self._offsets = offsets
        self.finder = None
        self.scenarios: list = []
        self.scenarios_info: dict = {"status": "not started"}
        self._finder_factory = finder_factory
        self._post_lock = threading.Lock()

    # -- database --------------------------------------------------------------------------------------
    def q(self, sql: str, params=()) -> list[dict]:
        with self.store.pool.connection() as conn:
            return conn.execute(sql, params).fetchall()

    def has(self, table: str) -> bool:
        return bool(self.q("SELECT to_regclass(%s) IS NOT NULL AS ok", (f"{self.R}.{table}",))[0]["ok"])

    # -- Kafka -----------------------------------------------------------------------------------------
    def end_offset(self, topic: str) -> int | None:
        if self._offsets is not None:
            return self._offsets(topic)
        from confluent_kafka import Consumer, TopicPartition

        from ctm.stream.config import kafka_bootstrap

        with self._klock:
            try:
                if self._consumer is None:
                    self._consumer = Consumer({"bootstrap.servers": kafka_bootstrap(), "group.id": "ctm-demo-pipeline",
                                               "enable.auto.commit": False, "socket.timeout.ms": 2000})
                md = self._consumer.list_topics(topic, timeout=1.5)
                parts = md.topics.get(topic)
                if parts is None or parts.error is not None or not parts.partitions:
                    return None
                return int(sum(self._consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=1.5)[1]
                               for p in parts.partitions))
            except Exception:
                return None

    # -- GET /api/pipeline -------------------------------------------------------------------------------
    def pipeline(self) -> dict:
        return self._pipe.get(self._pipeline)

    def _pipeline(self) -> dict:
        from ctm.judge.live import read_status

        R = self.R
        out: dict = {"mode": "stored", "kafka": None, "stream": None, "store": None, "judge": None,
                     "at": _iso(time.time())}
        last = None
        try:
            last = self.q(f"SELECT batch_id, events_applied, batch_ms, committed_at, started_at, progress, "
                          f"extract(epoch FROM now() - committed_at) AS age_s FROM {R}.batch_metrics "
                          f"WHERE committed_at IS NOT NULL ORDER BY batch_id DESC LIMIT 1")
        except Exception:
            last = None
        if last:
            b = last[0]
            rate = self.q(f"SELECT coalesce(sum(events_applied), 0) AS n FROM {R}.batch_metrics "
                          f"WHERE committed_at > now() - interval '60 seconds'")[0]["n"]
            out["stream"] = {"batch_id": b["batch_id"], "batch_events": b["events_applied"], "batch_ms": b["batch_ms"],
                             "committed_at": _iso(b["committed_at"]), "events_per_s": round(float(rate) / 60.0, 1),
                             "age_s": round(float(b["age_s"]), 1)}
            out["mode"] = "live" if float(b["age_s"]) < LIVE_AFTER_S else "stored"
        try:
            pairs = self.q(f"SELECT count(*) AS n FROM {R}.pair_status")[0]["n"]
            out["store"] = {"schema": R, "pairs": pairs, "last_write_at": _iso(last[0]["committed_at"]) if last else None}
        except Exception:
            pass
        topic = self.s.topic
        if topic:
            end = self.end_offset(topic)
            read = None
            if last:
                try:
                    pr = self.q(f"SELECT progress FROM {R}.batch_metrics WHERE progress IS NOT NULL "
                                f"ORDER BY batch_id DESC LIMIT 1")
                    read = _offset(pr[0]["progress"], "endOffset", topic) if pr else None
                except Exception:
                    read = None
            out["kafka"] = {"topic": topic, "end_offset": end, "read_offset": read,
                            "lag": (end - read) if end is not None and read is not None else None}
        st = read_status(self.paths.root / "judge_status.json")
        judge = {"mode": "off", "model": None, "pending": None, "answered_last_min": None, "spent_usd": 0.0,
                 "running": False, "stopped_at": None}
        if st:
            # the last run is described also when its worker is gone (mode and model stay; running says false)
            fresh = time.time() - float(st.get("wall") or 0) <= JUDGE_STALE_S
            running = bool(fresh and not st.get("stopped"))
            stopped_at = None if running else _iso(st.get("stopped_at") or st.get("wall"))
            judge = {"mode": st.get("mode"), "model": st.get("model"), "pending": st.get("pending"),
                     "answered_last_min": None, "spent_usd": round(float(st.get("spent_usd") or 0.0), 6),
                     "max_usd": st.get("max_usd"), "model_calls": st.get("model_calls"),
                     "max_requests": st.get("max_requests"), "rate_per_s": st.get("rate"),
                     "running": running, "stopped_at": stopped_at,
                     "stop_reason": st.get("stop_reason") or (None if running or st.get("stopped")
                                                              else "the worker stopped answering"),
                     # answering: all questions; demo_only: background allowance used, sent records still
                     # answered from the reserve; stopped
                     "phase": (st.get("phase") or "answering") if running else "stopped",
                     "demo_reserve_requests": st.get("demo_reserve_requests"),
                     "demo_reserve_usd": st.get("demo_reserve_usd"),
                     "errors": int(st.get("errors") or 0), "last_error": _last_error(st.get("last_error"))}
        try:
            if self.has("judge_tasks"):
                judge["answered_last_min"] = self.q(
                    f"SELECT count(*) AS n FROM {R}.judge_tasks WHERE status = 'answered' "
                    f"AND stored_at > now() - interval '60 seconds'")[0]["n"]
        except Exception:
            pass
        out["judge"] = judge
        return out

    # -- scenarios -------------------------------------------------------------------------------------
    def sim_now(self) -> int | None:
        from ctm.stream.demo_inject import read_heartbeat

        hb = read_heartbeat(self.paths) or {}
        return int(hb["last_ts"]) if hb.get("last_ts") is not None else None

    def demo_events(self) -> list[dict]:
        from ctm.stream.demo_inject import demo_event, read_injections

        return [demo_event(i["patient_id"], i["record"], int(i["ts"]), i["event_id"])
                for i in read_injections(self.paths) if i.get("ts") is not None]

    def candidates(self, limit: int = 30) -> dict[str, dict]:
        R = self.R
        pats = self.q(f"SELECT patient_id, min(blocking) AS b, count(*) AS n FROM {R}.pair_status "
                      f"WHERE tracked AND status <> 'ineligible' AND NOT coalesce(deceased, false) "
                      f"GROUP BY patient_id HAVING count(*) >= 2 ORDER BY min(blocking), count(*) DESC, patient_id "
                      f"LIMIT %s", (limit,))
        ids = [r["patient_id"] for r in pats]
        out: dict[str, dict] = {p: {} for p in ids}
        for r in self.q(f"SELECT patient_id, nct_id, status, blocking FROM {R}.pair_status WHERE tracked AND "
                        f"status <> 'ineligible' AND patient_id = ANY(%s)", (ids,)):
            out[r["patient_id"]][r["nct_id"]] = {"status": r["status"], "blocking": r["blocking"]}
        return out

    def candidates_of(self, pid: str) -> dict:
        return {r["nct_id"]: {"status": r["status"], "blocking": r["blocking"]} for r in self.q(
            f"SELECT nct_id, status, blocking FROM {self.R}.pair_status WHERE tracked AND status <> 'ineligible' "
            f"AND patient_id = %s", (pid,))}

    def refresh_scenarios(self) -> None:
        """Check every listed scenario at the current simulated time; replace one whose record stopped working
        by another record of the same kind for the same patient, or drop it. A kind left with no scenario
        triggers a new search."""
        now = self.sim_now()
        if now is None or self.finder is None:
            return
        t0 = time.time()
        demo = self.demo_events()
        keep, n_repl, n_drop = [], 0, 0
        for sc in list(self.scenarios):
            ok, _ = self.finder.verify(sc, now, demo)
            if ok:
                keep.append(sc)
                continue
            repl = self.finder.find_one(sc.patient_id, sc.kind, self.candidates_of(sc.patient_id), now, demo)
            if repl is not None:
                keep.append(repl)
                n_repl += 1
            else:
                n_drop += 1
        self.scenarios = keep
        self.scenarios_info = {**self.scenarios_info, "refreshed_at": _iso(time.time()), "refreshed_at_sim": _iso(now),
                               "refresh_s": round(time.time() - t0, 1), "replaced": n_repl, "dropped": n_drop}
        from ctm.stream.scenarios import KINDS

        if any(not any(s.kind == k for s in keep) for k in KINDS):
            self.compute_scenarios()

    def compute_scenarios(self) -> None:
        t0 = time.time()
        self.scenarios_info = {"status": "computing", "started_at": _iso(t0)}
        try:
            if self.finder is None:
                self.finder = self._finder_factory(self) if self._finder_factory else default_finder(self.s)
            now = self.sim_now()
            if now is None:
                raise RuntimeError("no simulated time yet (the paced producer has not started)")
            scs = self.finder.find(self.candidates(), now, self.demo_events())
            self.scenarios = scs
            self.scenarios_info = {"status": "ready", "computed_at": _iso(time.time()), "wall_s": round(time.time() - t0, 1),
                                   "checked_at_sim": _iso(now), "stats": dict(self.finder.stats)}
            try:
                from ctm.stream.scenarios import scenarios_json

                self.paths.root.mkdir(parents=True, exist_ok=True)
                (self.paths.root / "scenarios.json").write_text(
                    json.dumps({"info": self.scenarios_info, "scenarios": scenarios_json(scs)}, default=str, indent=1),
                    encoding="utf-8")
            except OSError:
                pass
        except Exception as e:  # reported by GET /api/demo/scenarios
            self.scenarios_info = {"status": "failed", "error": f"{type(e).__name__}: {str(e)[:300]}"}

    def start(self, refresh_s: float = 60.0) -> None:
        """Background thread: the first search, then a check of the list every ``refresh_s`` (the replay moves
        about one simulated day per second, so a record checked minutes ago may no longer do what it promised)."""
        def loop():
            while self.scenarios_info.get("status") != "ready":
                self.compute_scenarios()
                if self.scenarios_info.get("status") != "ready":
                    time.sleep(15.0)
            while True:
                time.sleep(refresh_s)
                try:
                    self.refresh_scenarios()
                except Exception as e:  # keep the last list; reported by GET /api/demo/scenarios
                    self.scenarios_info = {**self.scenarios_info, "refresh_error": f"{type(e).__name__}: {e}"[:300]}

        threading.Thread(target=loop, name="demo-scenarios", daemon=True).start()

    # -- POST /api/demo/events ----------------------------------------------------------------------------
    def send(self, scenario_id: str) -> dict:
        from ctm.stream.config import kafka_bootstrap
        from ctm.stream.demo_inject import (ProducerNotRunning, log_injection, new_event_id, produce_direct,
                                            producer_alive, request_injection)

        sc = next((s for s in self.scenarios if s.id == scenario_id), None)
        if sc is None:
            raise HTTPException(404, f"unknown scenario {scenario_id!r}")
        if not self.s.topic:
            raise HTTPException(409, "the service was started without --topic")
        with self._post_lock:
            now = self.sim_now()
            if now is None:
                raise HTTPException(409, "the paced producer has not started: no simulated time")
            t0 = time.time()
            demo = self.demo_events()
            ok, det = self.finder.verify(sc, now, demo)
            replaced = None
            if not ok:
                # the patient's record moved on since the check: look for another record of the same kind
                repl = self.finder.find_one(sc.patient_id, sc.kind, self.candidates_of(sc.patient_id), now, demo)
                if repl is None:
                    self.scenarios = [s for s in self.scenarios if s.id != sc.id]
                    raise HTTPException(409, {"detail": "the promised effect no longer holds at the current simulated "
                                                        "time and no other record of this kind was found for the "
                                                        "patient; the scenario was removed from the list",
                                              "check": det})
                replaced = {"record": sc.record, "expect": sc.expect}
                self.scenarios = [repl if s.id == sc.id else s for s in self.scenarios]
                sc = repl
                det = {**det, "replaced_after_ms": round((time.time() - t0) * 1000)}
            eid = new_event_id()
            try:
                if producer_alive(self.paths):
                    res = request_injection(self.paths, sc.patient_id, sc.record, eid)
                else:
                    res = produce_direct(kafka_bootstrap(), self.s.topic, self.paths, sc.patient_id, sc.record, eid)
            except ProducerNotRunning as e:
                raise HTTPException(409, str(e))
            except (TimeoutError, RuntimeError) as e:
                raise HTTPException(503, str(e))
            expect = sc.expect
            if sc.kind == "model_question" and hasattr(self.finder, "promised_hash"):
                # the facts hash of the promised question with the record's real second and event id, so the
                # judge worker can ask the stream for its fact view right away (ctm.judge.live.prefetch_views)
                try:
                    h = self.finder.promised_hash(sc, int(res["ts"]), demo, eid)
                except Exception:
                    h = None
                if h:
                    expect = {**sc.expect, "facts_hash": h}
            entry = {**res, "scenario_id": sc.id, "kind": sc.kind, "nct_id": sc.nct_id, "record": sc.record,
                     "expect": expect, "topic": self.s.topic, "requested_at": _iso(t0), "check": det,
                     "check_ms": det.get("probe_ms"), "replaced": replaced,
                     "request_ms": round((time.time() - t0) * 1000)}
            log_injection(self.paths, entry)
        return {"event_id": eid, "produced_at": _iso(res["produced_at"]), "offset": res["offset"],
                "ts": _iso(res["ts_iso"]),
                "scenario_id": sc.id, "patient_id": sc.patient_id, "nct_id": sc.nct_id, "title": sc.title,
                "description": sc.description, "replaced": replaced is not None}

    # -- GET /api/trace/{event_id} ----------------------------------------------------------------------
    def trace(self, event_id: str) -> dict:
        from ctm.stream.demo_inject import read_injections

        inj = next((i for i in read_injections(self.paths) if i.get("event_id") == event_id), None)
        if inj is None:
            raise HTTPException(404, f"unknown demo event {event_id!r}")
        R = self.R
        trow = batch = None
        if self.has("event_traces"):
            rows = self.q(f"SELECT batch_id, payload FROM {R}.event_traces WHERE event_id = %s ORDER BY batch_id LIMIT 1",
                          (event_id,))
            trow = rows[0] if rows else None
        if trow is not None:
            b = self.q(f"SELECT batch_id, started_at, committed_at, events_applied, progress FROM {R}.batch_metrics "
                       f"WHERE batch_id = %s", (trow["batch_id"],))
            batch = b[0] if b else None
        changes = self.q(f"SELECT batch_id, nct_id, ts, from_status, to_status, from_blocking, to_blocking, criteria "
                         f"FROM {R}.status_changes WHERE event_id = %s ORDER BY batch_id, seq", (event_id,))
        questions = self.questions(trow)
        return assemble_trace(inj, trow, batch, changes, questions)

    def questions(self, trow: dict | None) -> list[dict]:
        if trow is None:
            return []
        p = trow["payload"] if isinstance(trow["payload"], dict) else json.loads(trow["payload"])
        reqs = p.get("requests") or []
        if not reqs or not self.has("judge_tasks"):
            return [{**r, "asked_at": None} for r in reqs]
        R = self.R
        out = []
        has_criteria = self.has("criteria")
        for r in reqs:
            t = self.q(f"SELECT t.status, t.verdict, t.confidence, t.evidence, t.model, t.tier, t.answered_at, "
                       f"t.stored_at, c.created_at AS asked_at "
                       f"FROM {R}.judge_tasks t LEFT JOIN {R}.judge_chunks c ON c.chunk_id = t.chunk_id "
                       f"WHERE t.criterion_id = %s AND t.facts_hash = %s", (r["criterion_id"], r["facts_hash"]))
            t = t[0] if t else {}
            ct = self.q(f"SELECT text FROM {R}.criteria WHERE criterion_id = %s", (r["criterion_id"],)) \
                if has_criteria else []
            d = self.q(f"SELECT produced_at FROM {R}.judge_deliveries WHERE request_id = %s", (r["request_id"],))
            a = self.q(f"SELECT a.batch_id, a.outcome, b.committed_at FROM {R}.judge_answers a "
                       f"LEFT JOIN {R}.batch_metrics b ON b.batch_id = a.batch_id WHERE a.request_id = %s "
                       f"ORDER BY a.batch_id LIMIT 1", (r["request_id"],))
            a = a[0] if a else {}
            ch = self.q(f"SELECT from_status, to_status, from_blocking, to_blocking FROM {R}.status_changes "
                        f"WHERE answer_requests LIKE %s AND nct_id = %s ORDER BY batch_id LIMIT 1",
                        (f"%{r['request_id']}%", r["nct_id"])) if a else []
            chs = None
            if ch:
                c = ch[0]
                chs = (f"{r['nct_id']} {c['from_status']} -> {c['to_status']}, items left {c['from_blocking']} -> "
                       f"{c['to_blocking']}")
            out.append({**r, "task_status": t.get("status"), "verdict": t.get("verdict"),
                        "confidence": float(t["confidence"]) if t.get("confidence") is not None else None,
                        "evidence": t.get("evidence"), "criterion_text": ct[0]["text"] if ct else None,
                        "model": t.get("model"),
                        "tier": t.get("tier"), "asked_at": _iso(t.get("asked_at")),
                        "answered_at": _iso(t.get("answered_at") or t.get("stored_at")),
                        "delivered_at": _iso(d[0]["produced_at"]) if d else None,
                        "applied_batch": a.get("batch_id"), "outcome": a.get("outcome"),
                        "applied_at": _iso(a.get("committed_at")), "change": chs})
        return out


def default_finder(settings):
    """The scenario finder for the live schema: the stream's rule context (async judging, no fact views) and the
    1,000-patient sample."""
    from ctm.replay.source import load_patients, sample_patients
    from ctm.state import to_epoch
    from ctm.stream.config import EVENTS_DIR, PATIENTS_DIR, WINDOW_START, EngineConfig, ProcessorConfig, repo_path
    from ctm.stream.processor import build_context
    from ctm.stream.scenarios import ScenarioFinder, load_names

    cfg = ProcessorConfig(engine=EngineConfig(rules=str(settings.rules), trials=str(settings.trials)),
                          async_judge=True, facts_view=False)
    ctx = build_context(cfg)
    pats = {p["patient_id"]: p for p in sample_patients(load_patients(repo_path(PATIENTS_DIR)), 1000, 6893)}
    return ScenarioFinder(ctx, repo_path(EVENTS_DIR), pats, to_epoch(WINDOW_START), probes_per_patient=40,
                          time_budget_s=120.0, log=lambda m: print(m, flush=True),
                          names=load_names(repo_path("data/processed/vocab/vocab.parquet")))


class EventIn(BaseModel):
    scenario_id: str = Field(..., min_length=1, max_length=80, pattern=r"^[A-Za-z0-9_-]+$")


def install(app, settings, store, demo: Demo | None = None, start: bool = True) -> Demo:
    """Add ``GET /api/pipeline`` and, with ``settings.demo_controls``, the demo routes."""
    d = demo or Demo(settings, store)
    app.state.demo = d

    @app.get("/api/pipeline")
    def pipeline():
        return _j(d.pipeline())

    if not settings.demo_controls:
        return d

    @app.get("/api/demo/scenarios")
    def scenarios():
        """``[{id, title, description, patient_id, nct_id, kind, record, expect, checked_at_sim}]``. While the first
        list is being computed: 202 with ``[]`` and ``Retry-After: 2``; 503 only if computing it failed. The
        ``X-Scenarios`` header says how the list was made."""
        info = json.dumps({k: v for k, v in d.scenarios_info.items() if k != "stats"}, default=str)
        if not d.scenarios and d.scenarios_info.get("status") != "ready":
            if d.scenarios_info.get("status") == "failed":
                return Response(json.dumps({"detail": "the scenarios could not be computed", **d.scenarios_info},
                                           default=str), status_code=503, media_type="application/json",
                                headers={"X-Scenarios": info})
            return Response("[]", status_code=202, media_type="application/json",
                            headers={"X-Scenarios": info, "Retry-After": "2"})
        r = _j([s.public() for s in d.scenarios])
        r.headers["X-Scenarios"] = info
        return r

    @app.post("/api/demo/events")
    def send(body: EventIn):
        return _j(d.send(body.scenario_id))

    @app.get("/api/trace/{event_id}")
    def trace(event_id: str):
        if not event_id.startswith("demo-") or len(event_id) > 64 or not event_id.replace("-", "").isalnum():
            raise HTTPException(404, "not a demo event id")
        return _j(d.trace(event_id))

    if start and demo is None and getattr(store, "pool", None) is not None:
        d.start()
    return d


__all__ = ["Demo", "assemble_trace", "consequence", "install"]
