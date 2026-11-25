"""SQL behind the API. Read-only; every table name is qualified with a checked schema name.

``R`` = schema with the stream's tables (``web_dev`` / ``stream`` / ``stream_demo``),
``E`` = schema with the ``events`` table loaded by ``scripts/web_load_events.py``.
Columns or tables the stream adds later are tolerated: the code asks the catalogue what exists.
"""

from __future__ import annotations

import threading
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any

from ctm.api import present as P
from ctm.api.db import Pool
from ctm.api.reference import Reference
from ctm.api.settings import Settings

CAND = "('possible','eligible')"
WINDOW_START = datetime(2016, 11, 1, tzinfo=timezone.utc)
ANSWER_TABLES = ("judge_answers", "answers")
ANSWER_FLAG_COLUMNS = ("answered_at", "verdict", "answer", "answered")
ANSWER_METRIC_COLUMNS = ("answers_applied", "answers_received", "judge_answers")


class NotFound(LookupError):
    pass


class _TTL:
    """A tiny time-bounded cache (values keyed by name)."""

    def __init__(self, seconds: float):
        self.seconds = seconds
        self._d: dict[Any, tuple[float, Any]] = {}
        self._lock = threading.Lock()

    def get(self, key, make):
        now = time.monotonic()
        with self._lock:
            hit = self._d.get(key)
            if hit and now - hit[0] < self.seconds:
                return hit[1]
        v = make()
        with self._lock:
            self._d[key] = (now, v)
        return v


class Store:
    def __init__(self, pool: Pool, settings: Settings, ref: Reference):
        self.pool = pool
        self.s = settings
        self.ref = ref
        self.R = settings.schema
        self.E = settings.events_schema
        self._meta = _TTL(30.0)
        self._slow = _TTL(10.0)
        self._by_version: dict[str, tuple[Any, Any]] = {}
        self._vlock = threading.Lock()

    # ------------------------------------------------------------------ catalogue

    def columns(self, conn, schema: str, table: str) -> set[str]:
        def make():
            rows = conn.execute("SELECT column_name FROM information_schema.columns "
                                "WHERE table_schema = %s AND table_name = %s", (schema, table)).fetchall()
            return {r["column_name"] for r in rows}
        return self._meta.get(("cols", schema, table), make)

    def has_table(self, conn, schema: str, table: str) -> bool:
        return bool(self.columns(conn, schema, table))

    def has_events(self, conn) -> bool:
        return self.has_table(conn, self.E, "events")

    def trials_map(self, conn) -> dict[str, dict]:
        def make():
            rows = conn.execute(f"SELECT * FROM {self.R}.trials").fetchall()
            return {r["nct_id"]: r for r in rows}
        return self._meta.get(("trials", self.R), make)

    def criteria_map(self, conn) -> dict[str, dict]:
        def make():
            rows = conn.execute(f"SELECT criterion_id, nct_id, polarity, status, text FROM {self.R}.criteria").fetchall()
            return {r["criterion_id"]: r for r in rows}
        return self._meta.get(("criteria", self.R), make)

    def version(self, conn) -> tuple:
        r = conn.execute(f"SELECT count(*) AS n, max(batch_id) AS b, max(committed_at) AS c "
                         f"FROM {self.R}.batch_metrics").fetchone()
        return (r["n"], r["b"], r["c"])

    def _cached(self, name: str, ver, make):
        with self._vlock:
            hit = self._by_version.get(name)
        if hit and hit[0] == ver:
            return hit[1]
        v = make()
        with self._vlock:
            self._by_version[name] = (ver, v)
        return v

    def _event_cols(self, conn, alias: str = "e") -> tuple[str, str]:
        """(select list, join clause) for the event that caused a change, or NULLs without an events table."""
        if self.has_events(conn):
            return (f"{alias}.display, {alias}.value_num, {alias}.value_text, {alias}.unit",
                    f"LEFT JOIN {self.E}.events {alias} ON {alias}.event_id = sc.event_id")
        return ("NULL::text AS display, NULL::float8 AS value_num, NULL::text AS value_text, NULL::text AS unit", "")

    # ------------------------------------------------------------------ shared shaping

    def answer_models(self, conn) -> dict:
        """Which models wrote the answers in this schema (cached 30 s); ``stub-*`` = the test stub."""
        def make():
            if "model" not in self.columns(conn, self.R, "judge_answers"):
                return {"models": [], "any_stub": False, "all_stub": False}
            rows = conn.execute(f"SELECT DISTINCT model FROM {self.R}.judge_answers").fetchall()
            ms = sorted(r["model"] for r in rows if r["model"])
            stub = [P.is_stub(m) for m in ms]
            return {"models": ms, "any_stub": any(stub), "all_stub": bool(ms) and all(stub)}
        return self._meta.get(("models", self.R), make)

    def _answer_causes(self, conn, rows: list[dict]) -> dict:
        """Answers behind changes with trigger 'answer'.

        New stream schema: ``status_changes.answer_grp`` + ``answer_requests`` point at the exact answers
        (key ``("grp", patient_id, answer_grp)``). Older schemas: matched on (batch, patient, criterion).
        """
        want = [r for r in rows if r.get("trigger") in ("answer", "judge")]
        ja = self.columns(conn, self.R, "judge_answers")
        if not want or not ja:
            return {}
        if "answer_grp" in self.columns(conn, self.R, "status_changes") and {"grp", "request_id"} <= ja:
            want = [r for r in want if r.get("answer_grp") is not None]
            if not want:
                return {}
            res = conn.execute(
                f"SELECT patient_id, grp, request_id, criterion_id, verdict, model, tier, outcome "
                f"FROM {self.R}.judge_answers WHERE patient_id = ANY(%s) AND grp = ANY(%s)",
                (list({r["patient_id"] for r in want}), list({r["answer_grp"] for r in want}))).fetchall()
            out: dict = defaultdict(list)
            for x in res:
                out[("grp", x["patient_id"], x["grp"])].append(x)
            return dict(out)
        if not {"batch_id", "patient_id", "criterion_id", "outcome"} <= ja:
            return {}
        res = conn.execute(
            f"SELECT batch_id, patient_id, criterion_id, verdict, model, tier FROM {self.R}.judge_answers "
            f"WHERE patient_id = ANY(%s) AND batch_id = ANY(%s) AND outcome = 'applied'",
            (list({r["patient_id"] for r in want}), list({r["batch_id"] for r in want}))).fetchall()
        return {(a["batch_id"], a["patient_id"], a["criterion_id"]): [a] for a in res}

    @staticmethod
    def _answers_of_change(r: dict, crits: list[str], answers: dict) -> list[dict]:
        if r.get("answer_grp") is not None:
            got = answers.get(("grp", r["patient_id"], r["answer_grp"]), [])
            reqs = {x for x in (r.get("answer_requests") or "").split("|") if x}
            if reqs:
                return [x for x in got if x["request_id"] in reqs]
            return [x for x in got if x["criterion_id"] in crits]
        for c in crits:
            hit = answers.get((r.get("batch_id"), r["patient_id"], c))
            if hit:
                return hit
        return []

    def _change(self, r: dict, trials: dict | None = None, answers: dict | None = None) -> dict:
        kind = P.change_kind(r["from_status"], r["to_status"])
        ev = None
        crits = [c for c in (r.get("criteria") or "").split("|") if c]
        got = self._answers_of_change(r, crits, answers) if answers else []
        if got:
            models = sorted({x.get("model") for x in got if x.get("model")})
            tiers = sorted({x.get("tier") for x in got if x.get("tier")})
            if len(got) > 1:
                what = ", ".join(f"{_short(x['criterion_id'])} {x['verdict']}" for x in got)
            else:
                what = str(got[0]["verdict"])
            plural = "s" if len(got) > 1 else ""
            ev = {"event_id": None, "kind": "answer", "code": None,
                  "stub": any(P.is_stub(m) for m in models),
                  "text": f"Model answer{plural}: {what} ({', '.join(models + tiers)})"}
        elif r.get("trigger") in ("answer", "judge"):
            ev = {"event_id": None, "kind": "answer", "code": None, "stub": None, "text": "Model answer"}
        elif r.get("event_id") or r.get("event_kind"):
            ev = {"event_id": r.get("event_id"), "kind": r.get("event_kind"), "code": r.get("event_code"),
                  "text": P.event_text(r.get("event_kind"), r.get("display"), r.get("value_num"),
                                       r.get("value_text"), r.get("unit"))}
        out = {
            "patient_id": r["patient_id"], "nct_id": r["nct_id"], "ts": P.iso(r["ts"]),
            "batch_id": r.get("batch_id"),
            "from": P.pair_label(r["from_status"], r.get("from_blocking")) if r["from_status"] else None,
            "to": P.pair_label(r["to_status"], r.get("to_blocking")),
            "from_state": P.state_of(r["from_status"]), "to_state": P.state_of(r["to_status"]),
            "change": kind, "change_label": P.CHANGE_LABELS[kind],
            "trigger": r.get("trigger"), "trigger_label": P.TRIGGER_LABELS.get(r.get("trigger"), r.get("trigger")),
            "criteria": crits,
            "event": ev,
        }
        if trials is not None:
            out["title"] = (trials.get(r["nct_id"]) or {}).get("title")
        return out

    # ------------------------------------------------------------------ dashboard

    def dashboard(self) -> dict:
        with self.pool.connection() as conn:
            ver = self.version(conn)
            body = self._cached("dashboard", ver, lambda: self._dashboard(conn))
        return {**body, "server_time": P.iso(datetime.now(timezone.utc)), "version": list(map(P.iso, ver))}

    def _answers_total(self, conn) -> dict:
        """Answers that came back (applied / arrived stale) and tasks superseded before judging."""
        R = self.R
        out: dict = {"answered": None, "source": None}
        bm = self.columns(conn, R, "batch_metrics")
        if {"answers_applied", "answers_stale"} <= bm:
            r = conn.execute(f"SELECT coalesce(sum(answers_applied),0)::bigint AS a, "
                             f"coalesce(sum(answers_stale),0)::bigint AS s FROM {R}.batch_metrics").fetchone()
            out = {"applied": int(r["a"]), "stale": int(r["s"]), "answered": int(r["a"] + r["s"]),
                   "source": "batch_metrics"}
        else:
            cols = self.columns(conn, R, "judge_answers")
            if {"batch_id", "outcome"} <= cols:
                by = self._answer_outcomes(conn, "judge_answers")
                out = {"answered": sum(by.values()), "applied": by.get("applied", 0), "stale": by.get("stale", 0),
                       "by_outcome": dict(by.most_common()), "source": "judge_answers"}
            elif cols:
                n = conn.execute(f"SELECT count(*) AS n FROM {R}.judge_answers").fetchone()["n"]
                out = {"answered": int(n), "source": "judge_answers"}
        if "status" in self.columns(conn, R, "judge_tasks"):
            # a full count of judge_tasks (760k rows at full scale) costs ~60 ms: refresh at most every 10 s
            r = self._slow.get(("tasks", R), lambda: conn.execute(
                f"SELECT count(*) AS n, count(*) FILTER (WHERE status = 'superseded') AS sup, "
                f"count(*) FILTER (WHERE status = 'answered') AS ans FROM {R}.judge_tasks").fetchone())
            out.update({"tasks": r["n"], "tasks_answered": r["ans"], "superseded": r["sup"]})
        if out.get("answered") is not None:
            out.update(self.answer_models(conn))
        return out

    def _answer_outcomes(self, conn, table: str) -> Counter:
        """Answer counts by outcome, counted incrementally by batch (only new batches are re-read)."""
        st = getattr(self, "_ans", None)
        mx = conn.execute(f"SELECT max(batch_id) AS b FROM {self.R}.{table}").fetchone()["b"]
        if st is None or st["table"] != table or mx is None or mx < st["last"]:
            st = self._ans = {"table": table, "last": -10**9, "per_batch": {}}
        rows = conn.execute(f"SELECT batch_id, outcome, count(*) AS n FROM {self.R}.{table} "
                            f"WHERE batch_id >= %s GROUP BY 1, 2", (st["last"],)).fetchall()
        fresh: dict[int, Counter] = defaultdict(Counter)
        for r in rows:
            fresh[r["batch_id"]][r["outcome"] or "?"] += r["n"]
        st["per_batch"].update(fresh)
        if mx is not None:
            st["last"] = mx
        tot = Counter()
        for c in st["per_batch"].values():
            tot.update(c)
        return tot

    def _dashboard(self, conn) -> dict:
        R = self.R
        tot = conn.execute(
            f"SELECT count(*) FILTER (WHERE batch_id >= 0) AS batches, coalesce(sum(events_applied),0)::bigint AS events, "
            f"coalesce(sum(input_rows),0)::bigint AS input_rows, "
            f"coalesce(sum(judge_requests),0)::bigint AS judge_requests, "
            f"coalesce(sum(status_changes),0)::bigint AS status_changes, max(sim_ts_max) AS clock, "
            f"min(started_at) FILTER (WHERE batch_id >= 0) AS first_start, max(committed_at) AS last_commit, "
            f"min(query_name) FILTER (WHERE batch_id >= 0) AS query_name "
            f"FROM {R}.batch_metrics").fetchone()
        recent = conn.execute(
            f"SELECT batch_id, started_at, committed_at, input_rows, events_applied, batch_ms, latency_p50_ms, "
            f"latency_p95_ms, latency_max_ms, sim_ts_max, judge_requests, status_changes "
            f"FROM {R}.batch_metrics WHERE batch_id >= 0 ORDER BY batch_id DESC LIMIT 120").fetchall()
        recent.reverse()
        series = []
        for b in recent:
            ms = b["batch_ms"] or (
                (b["committed_at"] - b["started_at"]).total_seconds() * 1000 if b["committed_at"] and b["started_at"] else None)
            series.append({"batch_id": b["batch_id"], "committed_at": P.iso(b["committed_at"]),
                           "sim_ts": P.iso(b["sim_ts_max"]), "events": b["input_rows"],
                           "events_per_s": round(b["input_rows"] * 1000 / ms, 1) if ms and b["input_rows"] else 0,
                           "batch_ms": round(ms) if ms else None, "latency_p50_ms": b["latency_p50_ms"],
                           "latency_p95_ms": b["latency_p95_ms"], "changes": b["status_changes"]})
        tail = [b for b in recent if b["input_rows"]][-10:]
        recent_rate = None
        if tail and tail[0]["started_at"] and tail[-1]["committed_at"]:
            span = (tail[-1]["committed_at"] - tail[0]["started_at"]).total_seconds()
            if span > 0:
                recent_rate = round(sum(b["input_rows"] for b in tail) / span, 1)
        run_rate = None
        if tot["first_start"] and tot["last_commit"]:
            span = (tot["last_commit"] - tot["first_start"]).total_seconds()
            if span > 0:
                run_rate = round(tot["input_rows"] / span, 1)
        with_events = [b for b in recent if b["input_rows"] and b["latency_p50_ms"] is not None] or \
            [b for b in recent if b["input_rows"]]
        last = with_events[-1] if with_events else (recent[-1] if recent else None)

        pairs = conn.execute(
            f"SELECT status, tracked, coalesce(deceased, false) AS deceased, LEAST(coalesce(pending,0), 3) AS b, "
            f"count(*) AS n FROM {R}.pair_status GROUP BY 1, 2, 3, 4").fetchall()
        counts = {"ruled_out": 0, "ruled_out_deceased": 0, "candidates": 0,
                  "candidates_by_items_left": {"0": 0, "1": 0, "2": 0, "3+": 0}, "pairs": 0}
        for r in pairs:
            counts["pairs"] += r["n"]
            if r["status"] == "ineligible":
                counts["ruled_out"] += r["n"]
                if r["deceased"]:
                    counts["ruled_out_deceased"] += r["n"]
            else:
                counts["candidates"] += r["n"]
                counts["candidates_by_items_left"][P.bucket(r["b"])] += r["n"]
        patients = conn.execute(f"SELECT count(*) AS n FROM {R}.patients").fetchone()["n"]

        trials = self.trials_map(conn)
        sel, join = self._event_cols(conn)
        feed = conn.execute(
            f"SELECT sc.*, {sel} FROM {R}.status_changes sc {join} "
            f"WHERE NOT (sc.from_status = 'ineligible' AND sc.to_status = 'ineligible') "
            f"ORDER BY sc.batch_id DESC, sc.ts DESC, sc.seq DESC LIMIT 30").fetchall()
        ans = self._answer_causes(conn, feed)

        return {
            "schema": R,
            "run": {"query_name": tot["query_name"], "batches": tot["batches"],
                    "first_start": P.iso(tot["first_start"]), "last_commit": P.iso(tot["last_commit"])},
            "clock": P.iso(tot["clock"]),
            "events_processed": int(tot["events"]),
            "events_per_s_recent": recent_rate,
            "events_per_s_run": run_rate,
            "last_batch": None if last is None else {
                "batch_id": last["batch_id"], "events": last["input_rows"], "batch_ms": last["batch_ms"],
                "latency_p50_ms": last["latency_p50_ms"], "latency_p95_ms": last["latency_p95_ms"],
                "latency_max_ms": last["latency_max_ms"], "committed_at": P.iso(last["committed_at"])},
            "batches": series,
            "patients": patients,
            "pairs": counts,
            "judge": {"requests": int(tot["judge_requests"]), **self._answers_total(conn)},
            "status_changes": int(tot["status_changes"]),
            "feed": [self._change(r, trials, ans) for r in feed],
            "last_month": self._last_month(conn, tot["clock"], trials),
        }

    def _last_month(self, conn, clock, trials) -> dict | None:
        if clock is None:
            return None
        R = self.R
        cutoff = clock - timedelta(days=30)
        b0 = conn.execute(f"SELECT coalesce(min(batch_id), -1) AS b FROM {R}.batch_metrics WHERE sim_ts_max >= %s",
                          (cutoff,)).fetchone()["b"]
        rows = conn.execute(
            f"SELECT from_status, to_status, trigger, event_kind, count(*) AS n FROM {R}.status_changes "
            f"WHERE batch_id >= %s AND ts >= %s GROUP BY 1, 2, 3, 4", (b0, cutoff)).fetchall()
        by_change, by_trigger, ruled_out_by_kind = Counter(), Counter(), Counter()
        for r in rows:
            k = P.change_kind(r["from_status"], r["to_status"])
            by_change[k] += r["n"]
            by_trigger[r["trigger"] or "?"] += r["n"]
            if k == "ruled_out":
                ruled_out_by_kind[P.EVENT_KIND_LABELS.get(r["event_kind"]) or r["event_kind"]
                                  or P.TRIGGER_LABELS.get(r["trigger"], r["trigger"] or "?")] += r["n"]
        top = conn.execute(
            f"SELECT nct_id, "
            f"count(*) FILTER (WHERE to_status IN {CAND} AND (from_status IS NULL OR from_status = 'ineligible')) AS gained, "
            f"count(*) FILTER (WHERE from_status IN {CAND} AND to_status = 'ineligible') AS lost "
            f"FROM {R}.status_changes WHERE batch_id >= %s AND ts >= %s GROUP BY 1 "
            f"ORDER BY count(*) FILTER (WHERE (to_status IN {CAND}) <> (coalesce(from_status,'ineligible') IN {CAND})) DESC "
            f"LIMIT 5", (b0, cutoff)).fetchall()
        gained = by_change["admitted_candidate"] + by_change["back_to_candidate"]
        lost = by_change["ruled_out"]
        return {
            "from": P.iso(cutoff), "to": P.iso(clock),
            "changes": sum(by_change.values()),
            "new_candidates": gained, "ruled_out": lost, "net_candidates": gained - lost,
            "items_changed": by_change["items_changed"],
            "by_change": {P.CHANGE_LABELS[k]: v for k, v in by_change.most_common()},
            "by_trigger": {P.TRIGGER_LABELS.get(k, k): v for k, v in by_trigger.most_common()},
            "ruled_out_by": dict(ruled_out_by_kind.most_common()),
            "top_trials": [{"nct_id": r["nct_id"], "title": (trials.get(r["nct_id"]) or {}).get("title"),
                            "gained": r["gained"], "lost": r["lost"]} for r in top if r["gained"] or r["lost"]],
        }

    # ------------------------------------------------------------------ patients

    def patients(self, q: str | None = None, limit: int = 30) -> dict:
        R = self.R
        limit = max(1, min(int(limit), 200))
        with self.pool.connection() as conn:
            if q:
                like = q.strip().lower().replace("\\", "").replace("%", "").replace("_", r"\_") + "%"
                rows = conn.execute(f"SELECT * FROM {R}.patients WHERE patient_id LIKE %s ORDER BY patient_id LIMIT %s",
                                    (like, limit)).fetchall()
                featured = []
            else:
                ver = self.version(conn)
                featured = self._cached("featured", ver, lambda: self._featured(conn))
                ids = [f["patient_id"] for f in featured]
                rows = conn.execute(f"SELECT * FROM {R}.patients WHERE patient_id = ANY(%s)", (ids,)).fetchall()
                order = {p: i for i, p in enumerate(ids)}
                rows.sort(key=lambda r: order.get(r["patient_id"], 1e9))
            ids = [r["patient_id"] for r in rows]
            summ = {r["patient_id"]: r for r in conn.execute(
                f"SELECT patient_id, count(*) FILTER (WHERE status IN {CAND}) AS candidates, "
                f"count(*) FILTER (WHERE status = 'ineligible') AS ruled_out, "
                f"min(pending) FILTER (WHERE status IN {CAND}) AS fewest_left "
                f"FROM {R}.pair_status WHERE patient_id = ANY(%s) GROUP BY 1", (ids,)).fetchall()}
            clock = self._clock(conn)
        feat = {f["patient_id"]: f for f in featured}
        out = []
        for r in rows:
            s = summ.get(r["patient_id"], {})
            out.append({"patient_id": r["patient_id"], "cohort": r.get("cohort"), "sex": r.get("sex"),
                        "age": P.age_years(r.get("birth_date"), r.get("death_date") or clock),
                        "deceased": r.get("death_date") is not None and (clock is None or r["death_date"] <= clock.date()),
                        "candidates": s.get("candidates", 0), "ruled_out": s.get("ruled_out", 0),
                        "fewest_left": s.get("fewest_left"),
                        "moments": feat.get(r["patient_id"], {}).get("moments")})
        return {"q": q, "patients": out}

    def _featured(self, conn) -> list[dict]:
        """Patients with the most 'candidate -> ruled out because of a new record' moments (lab results first)."""
        R = self.R
        # patients whose records are loaded come first (the timeline needs them)
        has_ev = (f"(EXISTS (SELECT 1 FROM {self.E}.events e WHERE e.patient_id = m.patient_id)) DESC, "
                  if self.has_events(conn) else "")
        rows = conn.execute(
            f"WITH m AS (SELECT patient_id, count(*) FILTER (WHERE event_kind = 'observation') AS by_lab, "
            f"count(*) AS n FROM {R}.status_changes WHERE from_status IN {CAND} AND to_status = 'ineligible' "
            f"AND trigger = 'event' GROUP BY 1), "
            f"c AS (SELECT patient_id, count(*) AS cand FROM {R}.pair_status WHERE status IN {CAND} GROUP BY 1) "
            f"SELECT m.patient_id, m.by_lab, m.n FROM m JOIN c USING (patient_id) "
            f"JOIN {R}.patients p USING (patient_id) WHERE p.death_date IS NULL "
            f"ORDER BY {has_ev}least(m.by_lab, 10) DESC, c.cand DESC, m.n DESC LIMIT 15").fetchall()
        return [{"patient_id": r["patient_id"], "moments": {"ruled_out_by_record": r["n"], "by_lab": r["by_lab"]}}
                for r in rows]

    def _clock(self, conn):
        return conn.execute(f"SELECT max(sim_ts_max) AS c FROM {self.R}.batch_metrics").fetchone()["c"]

    def patient(self, pid: str) -> dict:
        R = self.R
        with self.pool.connection() as conn:
            p = conn.execute(f"SELECT * FROM {R}.patients WHERE patient_id = %s", (pid,)).fetchone()
            if p is None:
                raise NotFound(pid)
            clock = self._clock(conn)
            pairs = conn.execute(f"SELECT * FROM {R}.pair_status WHERE patient_id = %s", (pid,)).fetchall()
            sel, join = self._event_cols(conn)
            changes = conn.execute(
                f"SELECT sc.*, {sel} FROM {R}.status_changes sc {join} WHERE sc.patient_id = %s "
                f"ORDER BY sc.ts, sc.batch_id, sc.src, sc.seq", (pid,)).fetchall()
            judge = {r["nct_id"]: r for r in conn.execute(
                f"SELECT nct_id, count(*) AS n, max(ts) AS last FROM {R}.judge_requests WHERE patient_id = %s "
                f"GROUP BY 1", (pid,)).fetchall()}
            answers = self._answers_for(conn, pid)
            causes = self._answer_causes(conn, changes)
            trials = self.trials_map(conn)
            crit = self.criteria_map(conn)

        demo = self.ref.demographics.get(pid, {})
        died = p.get("death_date")
        hist = defaultdict(list)
        for r in changes:
            hist[r["nct_id"]].append(self._change(r, None, causes))
        out_pairs = [self._pair(r, trials, crit, hist.get(r["nct_id"], []), judge.get(r["nct_id"]), answers)
                     for r in pairs]
        cands = sorted((x for x in out_pairs if x["state"] == "candidate"),
                       key=lambda x: (x["pending"], x["nct_id"]))
        ruled = sorted((x for x in out_pairs if x["state"] == "ruled_out"),
                       key=lambda x: (x["last_change_ts"] or "", x["nct_id"]), reverse=True)
        moments = [c for r in changes for c in [self._change(r, trials, causes)]
                   if c["change"] in ("ruled_out", "back_to_candidate", "admitted_candidate")
                   and c["trigger"] != "initial_load"]
        return {
            "patient": {"patient_id": pid, "cohort": p.get("cohort"), "sex": p.get("sex"),
                        "birth_date": P.iso(p.get("birth_date")), "death_date": P.iso(died),
                        "race": demo.get("race"), "ethnicity": demo.get("ethnicity"),
                        "age_at_clock": P.age_years(p.get("birth_date"), (died if died and clock and died <= clock.date()
                                                                          else clock)),
                        "deceased_by_clock": bool(died and clock and died <= clock.date())},
            "clock": P.iso(clock),
            "counts": {"candidates": len(cands), "ruled_out": len(ruled),
                       "candidates_by_items_left": dict(Counter(P.bucket(x["pending"]) for x in cands)),
                       "status_changes": len(changes),
                       "judge_requests": sum(j["n"] for j in judge.values())},
            "candidates": cands,
            "ruled_out": ruled,
            "moments": moments[-40:],
            "answers_available": answers is not None,
        }

    def _answers_for(self, conn, pid: str) -> dict | None:
        """criterion_id -> the latest model answer for this patient, when the stream writes answers."""
        for t in ANSWER_TABLES:
            cols = self.columns(conn, self.R, t)
            if {"patient_id", "criterion_id"} <= cols:
                order = [c for c in ("batch_id", "seq", "answered_at", "at") if c in cols]
                rows = conn.execute(f"SELECT * FROM {self.R}.{t} WHERE patient_id = %s"
                                    + (f" ORDER BY {', '.join(order)}" if order else ""), (pid,)).fetchall()
                out = {}
                for r in rows:
                    a = dict(r.get("answer") or {}) if isinstance(r.get("answer"), dict) else {}
                    a.update({k: r[k] for k in ("verdict", "tier", "model", "evidence", "confidence", "outcome")
                              if r.get(k) is not None})
                    out[r["criterion_id"]] = {k: P.iso(a.get(k)) for k in
                                              ("verdict", "confidence", "tier", "model", "evidence", "outcome",
                                               "answered_at") if a.get(k) is not None}
                    out[r["criterion_id"]]["stub"] = P.is_stub(a.get("model"))
                return out
        return None

    def _criterion(self, cid: str, crit: dict) -> dict:
        c = crit.get(cid) or {}
        rr = self.ref.rules.get(cid) or {}
        pol = c.get("polarity") or rr.get("polarity") or {"inc": "inclusion", "exc": "exclusion"}.get(
            (cid.split(":") + ["", ""])[1], "unknown")
        return {"criterion_id": cid, "polarity": pol, "status": c.get("status") or rr.get("status"),
                "text": c.get("text") or rr.get("text"), "rule_text": rr.get("rule_text"),
                "reason": rr.get("reason"), "missing_concepts": rr.get("missing_concepts") or [],
                "opaque": rr.get("opaque") or []}

    def _pair(self, r: dict, trials: dict, crit: dict, history: list, judge: dict | None,
              answers: dict | None) -> dict:
        nct = r["nct_id"]
        failed = []
        for item in r.get("failed_criteria") or []:
            cid, result, evs, ev_total = (list(item) + [None, None, None, None])[:4]
            c = self._criterion(cid, crit)
            expr = (self.ref.rules.get(cid) or {}).get("expr")
            ev_out = []
            for ev in evs or []:
                e = P.evidence_text(ev)
                e["threshold"] = P.threshold_for(expr, ev)
                ev_out.append(e)
            why = ("Inclusion not met" if c["polarity"] == "inclusion" else
                   "Exclusion applies" if c["polarity"] == "exclusion" else f"Result: {result}")
            if any(ev.get("atom") == "deceased" or "died" in str(ev.get("reason", "")) for ev in evs or []):
                why = "Patient died"
            failed.append({**c, "result": result, "why": why, "evidence": ev_out,
                           "evidence_total": ev_total if isinstance(ev_total, int) else len(ev_out),
                           "answer": (answers or {}).get(cid)})
        groups: dict[str, list] = defaultdict(list)
        pending_ev = r.get("pending_evidence") if isinstance(r.get("pending_evidence"), dict) else None
        for item in r.get("pending_criteria") or []:
            cid, kind = (list(item) + [None, None])[:2]
            pev = []
            if pending_ev and cid in pending_ev:
                expr = (self.ref.rules.get(cid) or {}).get("expr")
                for ev in pending_ev[cid] or []:
                    e = P.evidence_text(ev)
                    e["threshold"] = P.threshold_for(expr, ev)
                    pev.append(e)
            groups[kind or "?"].append({**self._criterion(cid, crit), "answer": (answers or {}).get(cid),
                                        "evidence": pev})
        pending_groups = [{"kind": k, "label": P.KIND_LABELS.get(k, k), "items": groups[k]}
                          for k in P.KIND_ORDER + sorted(set(groups) - set(P.KIND_ORDER)) if k in groups]
        t = trials.get(nct) or {}
        return {
            "nct_id": nct, "title": t.get("title"), "diseases": t.get("diseases"),
            "state": P.state_of(r["status"]), "label": P.pair_label(r["status"], r.get("pending")),
            "pending": int(r.get("pending") or 0), "failed_n": int(r.get("failed") or 0),
            "breakdown": r.get("breakdown") or {}, "deceased": bool(r.get("deceased")),
            "tracked": bool(r.get("tracked")),
            "last_change_ts": P.iso(r.get("last_change_ts")), "sim_ts": P.iso(r.get("sim_ts")),
            "failed": failed, "pending_groups": pending_groups,
            "history": history,
            "judge": {"requests": judge["n"], "last": P.iso(judge["last"])} if judge else {"requests": 0, "last": None},
        }

    def patient_events(self, pid: str, phase: str = "replay", kind: str | None = None,
                       before: str | None = None, limit: int = 200, only_changes: bool = False) -> dict:
        limit = max(1, min(int(limit), 1000))
        with self.pool.connection() as conn:
            if not self.has_events(conn):
                return {"available": False, "events": [], "next_before": None}
            where, args = ["e.patient_id = %s"], [pid]
            if phase in ("history", "replay"):
                where.append("e.phase = %s")
                args.append(phase)
            if kind:
                where.append("e.kind = %s")
                args.append(kind)
            if before:
                where.append("e.ts < %s")
                args.append(before)
            if only_changes:
                where.append(f"e.event_id IN (SELECT event_id FROM {self.R}.status_changes "
                             f"WHERE patient_id = %s AND event_id IS NOT NULL)")
                args.append(pid)
            rows = conn.execute(
                f"SELECT e.event_id, e.ts, e.kind, e.system, e.code, e.display, e.value_num, e.value_text, e.unit, "
                f"e.phase FROM {self.E}.events e WHERE {' AND '.join(where)} "
                f"ORDER BY e.ts DESC, e.event_id DESC LIMIT %s", (*args, limit + 1)).fetchall()
            caused = {r["event_id"]: r["n"] for r in conn.execute(
                f"SELECT event_id, count(*) AS n FROM {self.R}.status_changes WHERE patient_id = %s "
                f"AND event_id = ANY(%s) GROUP BY 1", (pid, [r["event_id"] for r in rows])).fetchall()}
        more = len(rows) > limit
        rows = rows[:limit]
        return {
            "available": True,
            "events": [{"event_id": r["event_id"], "ts": P.iso(r["ts"]), "kind": r["kind"],
                        "kind_label": P.EVENT_KIND_LABELS.get(r["kind"], r["kind"]),
                        "code": f"{r['system']}:{r['code']}" if r["system"] else r["code"],
                        "text": P.event_text(None, r["display"], r["value_num"], r["value_text"], r["unit"]).split(": ", 1)[-1],
                        "phase": r["phase"], "changes": caused.get(r["event_id"], 0)} for r in rows],
            "next_before": P.iso(rows[-1]["ts"]) if more and rows else None,
        }

    def patient_event_summary(self, pid: str) -> dict:
        with self.pool.connection() as conn:
            if not self.has_events(conn):
                return {"available": False}
            rows = conn.execute(
                f"SELECT to_char(date_trunc('month', ts), 'YYYY-MM') AS m, kind, count(*) AS n "
                f"FROM {self.E}.events WHERE patient_id = %s AND phase = 'replay' GROUP BY 1, 2", (pid,)).fetchall()
            tot = conn.execute(
                f"SELECT phase, count(*) AS n, min(ts) AS first, max(ts) AS last FROM {self.E}.events "
                f"WHERE patient_id = %s GROUP BY 1", (pid,)).fetchall()
            ch = conn.execute(
                f"SELECT to_char(date_trunc('month', ts), 'YYYY-MM') AS m, from_status, to_status, count(*) AS n "
                f"FROM {self.R}.status_changes WHERE patient_id = %s AND trigger <> 'initial_load' "
                f"GROUP BY 1, 2, 3", (pid,)).fetchall()
        months = defaultdict(Counter)
        kinds = Counter()
        for r in rows:
            months[r["m"]][r["kind"]] += r["n"]
            kinds[r["kind"]] += r["n"]
        chm = defaultdict(Counter)
        for r in ch:
            chm[r["m"]][P.change_kind(r["from_status"], r["to_status"])] += r["n"]
        return {"available": True,
                "phases": {r["phase"]: {"events": r["n"], "first": P.iso(r["first"]), "last": P.iso(r["last"])}
                           for r in tot},
                "kinds": {k: {"label": P.EVENT_KIND_LABELS.get(k, k), "events": n} for k, n in kinds.most_common()},
                "months": [{"month": m, "by_kind": dict(months[m])} for m in sorted(months)],
                "change_months": [{"month": m, **dict(chm[m])} for m in sorted(chm)]}

    # ------------------------------------------------------------------ trials

    def trials(self) -> dict:
        R = self.R
        with self.pool.connection() as conn:
            ver = self.version(conn)

            def make():
                rows = conn.execute(
                    f"SELECT nct_id, count(*) FILTER (WHERE status IN {CAND}) AS candidates, "
                    f"count(*) FILTER (WHERE status IN {CAND} AND pending = 0) AS c0, "
                    f"count(*) FILTER (WHERE status IN {CAND} AND pending = 1) AS c1, "
                    f"count(*) FILTER (WHERE status IN {CAND} AND pending = 2) AS c2, "
                    f"count(*) FILTER (WHERE status IN {CAND} AND pending >= 3) AS c3, "
                    f"count(*) FILTER (WHERE status = 'ineligible') AS ruled_out "
                    f"FROM {R}.pair_status GROUP BY 1").fetchall()
                return {r["nct_id"]: r for r in rows}
            counts = self._cached("trial_counts", ver, make)
            trials = self.trials_map(conn)
            crit = self.criteria_map(conn)
        by_status = defaultdict(Counter)
        for c in crit.values():
            by_status[c["nct_id"]][c["status"]] += 1
        out = []
        for nct, t in trials.items():
            c = counts.get(nct) or {}
            out.append({"nct_id": nct, "title": t.get("title"), "diseases": t.get("diseases"),
                        "min_age": t.get("min_age"), "max_age": t.get("max_age"), "sex": t.get("sex"),
                        "criteria_by_status": dict(by_status[nct]),
                        "candidates": c.get("candidates", 0), "ruled_out": c.get("ruled_out", 0),
                        "candidates_by_items_left": {"0": c.get("c0", 0), "1": c.get("c1", 0),
                                                     "2": c.get("c2", 0), "3+": c.get("c3", 0)}})
        out.sort(key=lambda x: (-x["candidates"], x["nct_id"]))
        return {"trials": out}

    def trial(self, nct: str, limit: int = 200) -> dict:
        R = self.R
        limit = max(1, min(int(limit), 1000))
        with self.pool.connection() as conn:
            trials = self.trials_map(conn)
            if nct not in trials:
                raise NotFound(nct)
            crit = self.criteria_map(conn)
            failed_n = {r["cid"]: r["n"] for r in conn.execute(
                f"SELECT f->>0 AS cid, count(*) AS n FROM {R}.pair_status ps, "
                f"jsonb_array_elements(ps.failed_criteria) f WHERE ps.nct_id = %s GROUP BY 1", (nct,)).fetchall()}
            pending_n = {r["cid"]: r["n"] for r in conn.execute(
                f"SELECT f->>0 AS cid, count(*) AS n FROM {R}.pair_status ps, "
                f"jsonb_array_elements(ps.pending_criteria) f WHERE ps.nct_id = %s AND ps.status IN {CAND} "
                f"GROUP BY 1", (nct,)).fetchall()}
            cands = conn.execute(
                f"SELECT ps.patient_id, ps.status, ps.pending, ps.breakdown, ps.last_change_ts, p.sex, p.birth_date, "
                f"p.cohort FROM {R}.pair_status ps LEFT JOIN {R}.patients p USING (patient_id) "
                f"WHERE ps.nct_id = %s AND ps.status IN {CAND} "
                f"ORDER BY ps.pending, ps.last_change_ts DESC, ps.patient_id LIMIT %s", (nct, limit)).fetchall()
            tot = conn.execute(
                f"SELECT count(*) FILTER (WHERE status IN {CAND}) AS candidates, "
                f"count(*) FILTER (WHERE status = 'ineligible') AS ruled_out, "
                f"count(*) FILTER (WHERE status = 'ineligible' AND deceased) AS deceased "
                f"FROM {R}.pair_status WHERE nct_id = %s", (nct,)).fetchone()
            clock = self._clock(conn)
            ver = self.version(conn)
            monthly = self._cached(f"monthly:{nct}", ver, lambda: monthly_counts(conn.execute(
                f"SELECT to_char(date_trunc('month', greatest(ts, %s)), 'YYYY-MM') AS month, "
                f"sum((to_status IN {CAND})::int - (coalesce(from_status, '') IN {CAND})::int) AS d_cand, "
                f"sum((to_status = 'ineligible')::int - (coalesce(from_status, '') = 'ineligible')::int) AS d_out "
                f"FROM {R}.status_changes WHERE nct_id = %s GROUP BY 1", (WINDOW_START, nct)).fetchall(), clock))
        t = trials[nct]
        rt = self.ref.trials.get(nct) or {}
        order = {"inclusion": 0, "exclusion": 1}

        def ckey(cid):
            parts = cid.split(":")
            return (order.get((crit.get(cid) or {}).get("polarity"), 2), int(parts[-1]) if parts[-1].isdigit() else 0)

        criteria = []
        for cid in sorted((c for c, v in crit.items() if v["nct_id"] == nct), key=ckey):
            c = self._criterion(cid, crit)
            c["status_label"] = P.CRITERION_STATUS_LABELS.get(c["status"], c["status"])
            c["rules_out_n"] = failed_n.get(cid, 0)
            c["open_for_candidates_n"] = pending_n.get(cid, 0)
            criteria.append(c)
        return {
            "trial": {"nct_id": nct, "title": t.get("title"), "diseases": t.get("diseases"),
                      "min_age": t.get("min_age"), "max_age": t.get("max_age"), "sex": t.get("sex"),
                      "conditions": rt.get("conditions"), "n_by_status": rt.get("n_by_status")},
            "clock": P.iso(clock),
            "counts": {"candidates": tot["candidates"], "ruled_out": tot["ruled_out"],
                       "ruled_out_deceased": tot["deceased"]},
            "criteria": criteria,
            "candidates": [{"patient_id": r["patient_id"], "label": P.pair_label(r["status"], r["pending"]),
                            "pending": r["pending"], "breakdown": r["breakdown"] or {},
                            "sex": r["sex"], "cohort": r["cohort"], "age": P.age_years(r["birth_date"], clock),
                            "last_change_ts": P.iso(r["last_change_ts"])} for r in cands],
            "candidates_shown": len(cands),
            "monthly": monthly,
        }

    # ------------------------------------------------------------------ registry / health

    def registry(self) -> dict:
        return {"registry": self.ref.registry, "population": self.ref.population,
                "stream_perf": self.ref.stream_perf}

    def meta(self) -> dict:
        """What every page needs to know about the schema (for the stub-answer banner)."""
        with self.pool.connection() as conn:
            return {"schema": self.R, "events_schema": self.E, "events_table": self.has_events(conn),
                    "answers": self.answer_models(conn)}

    def health(self) -> dict:
        with self.pool.connection() as conn:
            ok = conn.execute("SELECT 1 AS ok").fetchone()["ok"] == 1
            tables = sorted(r["table_name"] for r in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = %s", (self.R,)).fetchall())
            ev = self.has_events(conn)
        return {"db": ok, "schema": self.R, "events_schema": self.E, "tables": tables, "events_table": ev}


def monthly_counts(deltas: list[dict], clock) -> list[dict]:
    """Candidates / ruled out at the end of every simulated month of a trial.

    ``deltas``: per month, the net change of candidates (``d_cand``) and ruled-out pairs (``d_out``),
    computed in SQL from the change rows (each row moves one pair from ``from_status`` to
    ``to_status``), so the database returns ~120 rows instead of every change.
    """
    if not deltas:
        return []
    by = {r["month"]: r for r in deltas}
    cur = min(by)
    end = max(max(by), clock.strftime("%Y-%m") if clock else cur)
    cand = out_ = 0
    res = []
    while True:
        r = by.get(cur)
        if r:
            cand += int(r["d_cand"] or 0)
            out_ += int(r["d_out"] or 0)
        res.append({"month": cur, "candidates": cand, "ruled_out": out_})
        if cur >= end:
            break
        cur = _next_month(cur)
    return res


def _short(cid: str) -> str:
    p = str(cid).split(":")
    return f"{p[1]}:{p[2]}" if len(p) >= 3 else str(cid)


def _next_month(ym: str) -> str:
    y, m = int(ym[:4]), int(ym[5:7])
    return f"{y + (m == 12):04d}-{(m % 12) + 1:02d}"
