"""Real examples for the "How it works" page (``GET /api/explain``).

Each layer of the system is shown with one actual row from the schema the service reads, not with
made-up text: a criterion and the rule it became, a patient record that ruled a pair out and the
handful of criteria the dependency index sent it to, a timer that fired, a model answer with its
reason, and the tables the results land in. The numbers of the run come from ``batch_metrics``.

Queries are cheap (small ``LIMIT``s, catalogue estimates for table sizes) and the whole answer is
cached for two minutes, so a live run does not recompute it on every batch. Every block may be
``None`` when the schema has no matching row (for example a schema without model answers).
"""

from __future__ import annotations

import threading
from typing import Any

from ctm.api import present as P
from ctm.api.queries import CAND, _TTL

# Headline results, quoted from the project's notes (README, docs/experiments/, docs/validation.md). Each one carries
# its limit; the page shows both. Kept here so the page and its test read the same text.
MEASURED = [
    {
        "claim": "Incremental results equal full recomputation",
        "figure": "0 mismatches",
        "detail": "35,668,662 criterion results and 2,725,597 trial statuses compared at 20 checkpoints, "
                  "full rule set, timers on.",
        "limit": "A 5% stratified sample (1,145 patients); all 22,901 patients were not compared at every checkpoint.",
        "source": "docs/experiments/2_consistency.md",
    },
    {
        "claim": "Without timers, results drift",
        "figure": "1.33% → 8.83%",
        "detail": "With timers off, 304,299 criterion results are wrong, all on time-dependent rules; the wrong "
                  "share of time-dependent results grows from 1.33% after 6 months to 8.83% after 10 years.",
        "limit": "Same 1,145-patient sample.",
        "source": "docs/experiments/2_consistency.md",
    },
    {
        "claim": "The stream equals the offline replay",
        "figure": "16,314,423 changes identical",
        "detail": "Kafka → Spark Structured Streaming → PostgreSQL on all 22,901 patients and the full "
                  "rule set: every status change, counter and final table equal to the offline replay.",
        "limit": "Finished over several resumes; about 2.8 h measured in total.",
        "source": "README.md",
    },
    {
        "claim": "One laptop sustains",
        "figure": "1,000 events/s",
        "detail": "22,901 patients, full rule set, Kafka, Spark, PostgreSQL and the producer on one laptop: "
                  "batches about 57 s, latency p50 83 s, p95 110 s.",
        "limit": "1,400 events/s is the first failing rate; no rate in between was tried.",
        "source": "docs/experiments/5_throughput.md",
    },
    {
        "claim": "Model requests: same as a fair baseline",
        "figure": "within 0.4%",
        "detail": "A baseline that re-checks per batch with the same caching and cascade needs the same number "
                  "of model requests (90.4M over ten simulated years). Our gain is timeliness and far fewer "
                  "rule evaluations: 1.7% of that baseline's criterion evaluations; a "
                  "nightly baseline sees result changes about 9 days late on average.",
        "limit": "We do not claim fewer model requests than the baseline.",
        "source": "docs/experiments/1_savings.md",
    },
    {
        "claim": "Model judging on the 1,000-patient sample",
        "figure": "112,979 requests, US$12.07",
        "detail": "Claude Haiku 5.5 answered every pending free-text item on candidate pairs; its answers ruled "
                  "out 21,403 of 50,014 pairs. On TrialGPT's expert annotations (545 criteria) it scores 81.8%.",
        "limit": "Synthetic patients have no gold labels, so the run measures workload, not accuracy.",
        "source": "docs/validation.md",
    },
]

LIMITS = ("Synthetic patients (Synthea); no real patient data and no clinical validation. "
          "A research prototype, not medical advice.")

KEY_FAMILY = {"cond": "diagnosis", "lab": "lab or observation", "med": "medication", "proc": "procedure",
              "enc": "visit", "demo": "demographics"}

TABLES = {
    "pair_status": "one row per patient and trial: ruled out, or a candidate with its items left",
    "status_changes": "every change of a pair, with the record, timer or answer that caused it",
    "batch_metrics": "one row per micro-batch: size, duration, latency, rule evaluations",
    "judge_answers": "model answers as they came back, applied or arrived stale",
    "judge_tasks": "free-text questions waiting for, or answered by, the model",
    "judge_latest": "the newest question per patient and criterion",
    "patients": "the patients of this run",
    "trials": "the trials of the rule set",
    "criteria": "the criteria of the rule set",
    "events": "the patient records (for the patient pages)",
}


def key_label(key: str) -> str:
    """``lab:LOINC:4548-4`` -> ``lab or observation, LOINC 4548-4``."""
    fam, _, rest = key.partition(":")
    if fam == "demo":
        return {"demo:age": "age (changes with time)", "demo:sex": "sex", "demo:death": "death"}.get(key, key)
    what = KEY_FAMILY.get(fam, fam)
    if rest.endswith("*"):
        return f"any {what}" + (f" coded in {rest[:-2]}" if rest[:-1] else "")
    return f"{what}, {rest.replace(':', ' ', 1)}" if rest else what


def _atoms(expr) -> list[dict]:
    return list(P.atoms(expr)) if isinstance(expr, dict) else []


def score_event_row(row: dict, rules: dict) -> tuple:
    """Rank candidate rows for the "a record arrives" example (higher is better).

    A single failing criterion whose rule is one lab atom with a numeric threshold reads best; HbA1c is
    the most familiar lab, and a patient still alive keeps the example on a living record.
    """
    crits = [c for c in (row.get("criteria") or "").split("|") if c]
    if len(crits) != 1:
        return (0,)
    r = rules.get(crits[0]) or {}
    atoms = _atoms(r.get("expr"))
    one_lab = len(atoms) == 1 and atoms[0].get("type") == "lab" and (
        atoms[0].get("min") is not None or atoms[0].get("max") is not None)
    return (1, int(one_lab), int(row.get("value_num") is not None),
            int(str(row.get("ecode") or row.get("event_code") or "").endswith("4548-4")),
            int(not row.get("died")))


def score_timer_row(row: dict, rules: dict) -> tuple:
    """An age limit reached on a birthday is the plainest timer; then any single-atom rule."""
    crits = [c for c in (row.get("criteria") or "").split("|") if c]
    if len(crits) != 1:
        return (0,)
    atoms = _atoms((rules.get(crits[0]) or {}).get("expr"))
    return (1, int(len(atoms) == 1), int(bool(atoms) and atoms[0].get("type") == "age"),
            int(not row.get("died")))


def _pick(rows: list[dict], score) -> dict | None:
    if not rows:
        return None
    best = max(rows, key=lambda r: (score(r), str(r.get("ts")), r.get("patient_id"), r.get("nct_id")))
    return best if score(best)[0] else None


class Explainer:
    """Builds and caches the ``/api/explain`` answer for one store."""

    def __init__(self, store, ttl_s: float = 120.0):
        self.store = store
        self._ttl = _TTL(ttl_s)
        self._index = None
        self._lock = threading.Lock()

    # the dependency index over the loaded rule file (the same index the engine uses)
    def index(self):
        with self._lock:
            if self._index is None:
                from ctm.match.index import DependencyIndex
                from ctm.replay.rulesets import load_criteria

                try:
                    crits, _ = load_criteria(self.store.s.rules)
                except (OSError, ValueError):
                    crits = []
                self._index = DependencyIndex(crits)
            return self._index

    def get(self) -> dict:
        return self._ttl.get("explain", self._build)

    def timeline(self, pid: str, per_month: int = 6) -> dict:
        """A patient's flips between candidate and ruled out over the whole replay: up to ``per_month``
        per simulated month (flips caused by a new record first), each with its cause."""
        st, R = self.store, self.store.R

        def make() -> dict:
            with st.pool.connection() as conn:
                sel, join = st._event_cols(conn)
                rows = conn.execute(
                    f"WITH f AS (SELECT sc.*, row_number() OVER (PARTITION BY date_trunc('month', sc.ts) "
                    f"  ORDER BY (sc.trigger = 'event') DESC, sc.ts, sc.nct_id) AS k "
                    f"  FROM {R}.status_changes sc WHERE sc.patient_id = %s AND sc.trigger <> 'initial_load' "
                    f"  AND ({st._FLIP})) "
                    f"SELECT sc.*, {sel} FROM f sc {join} WHERE sc.k <= %s "
                    f"ORDER BY sc.ts, sc.batch_id, sc.src, sc.seq", (pid, per_month)).fetchall()
                causes = st._answer_causes(conn, rows)
                trials = st.trials_map(conn)
                total = conn.execute(
                    f"SELECT to_char(date_trunc('month', sc.ts), 'YYYY-MM') AS month, "
                    f"count(*) FILTER (WHERE sc.to_status = 'ineligible') AS ruled_out, "
                    f"count(*) FILTER (WHERE sc.to_status IN {CAND}) AS to_candidate, "
                    # who decided: the model (an answer), time (a timer) or a rule on a record or the screen
                    f"count(*) FILTER (WHERE sc.to_status = 'ineligible' AND sc.trigger IN ('answer', 'judge')) AS out_model, "
                    f"count(*) FILTER (WHERE sc.to_status = 'ineligible' AND sc.trigger = 'timer') AS out_time, "
                    f"count(*) FILTER (WHERE sc.to_status IN {CAND} AND sc.trigger IN ('answer', 'judge')) AS cand_model, "
                    f"count(*) FILTER (WHERE sc.to_status IN {CAND} AND sc.trigger = 'timer') AS cand_time "
                    f"FROM {R}.status_changes sc WHERE sc.patient_id = %s AND sc.trigger <> 'initial_load' "
                    f"AND ({st._FLIP}) GROUP BY 1 ORDER BY 1", (pid,)).fetchall()
            return {"patient_id": pid, "per_month": per_month, "months": [dict(r) for r in total],
                    "moments": [st._change(r, trials, causes) for r in rows]}

        return self._ttl.get(("timeline", pid, per_month), make)

    def batch_flow(self) -> list[dict]:
        """Per micro-batch transitions between candidate and ruled out, for running totals (cached per batch)."""
        st, R = self.store, self.store.R

        def make(conn):
            return [dict(r) for r in conn.execute(
                f"SELECT batch_id, "
                f"count(*) FILTER (WHERE to_status = 'ineligible' AND from_status IS NULL) AS new_out, "
                f"count(*) FILTER (WHERE to_status = 'ineligible' AND from_status IN {CAND}) AS cand_to_out, "
                f"count(*) FILTER (WHERE to_status IN {CAND} AND from_status IS NULL) AS new_cand, "
                f"count(*) FILTER (WHERE to_status IN {CAND} AND from_status = 'ineligible') AS out_to_cand "
                f"FROM {R}.status_changes GROUP BY batch_id ORDER BY batch_id").fetchall()]

        with st.pool.connection() as conn:
            ver = st.version(conn)
            return st._cached("batch_flow", ver, lambda: make(conn))

    # ------------------------------------------------------------------ build

    def _build(self) -> dict:
        st = self.store
        with st.pool.connection() as conn:
            trials = st.trials_map(conn)
            crit = st.criteria_map(conn)
            out: dict[str, Any] = {
                "schema": st.R,
                "registry": (st.ref.registry or {}).get("totals") or {},
                "rule_set": self._rule_set(crit, trials),
                "run": self._run(conn),
                "event_example": self._event_example(conn, trials),
                "timer_example": self._timer_example(conn, trials),
                "answer_example": self._answer_example(conn, trials, crit),
                "answers": self._answer_counts(conn),
                "store": self._tables(conn),
                "measured": MEASURED,
                "limits": LIMITS,
            }
        out["rule_example"] = (out["event_example"] or {}).get("criterion")
        return out

    def _rule_set(self, crit: dict, trials: dict) -> dict:
        rules = self.store.ref.rules or {}
        by = {}
        for cid, c in crit.items():
            r = rules.get(cid) or {}
            cat = P.criterion_category(c.get("status") or r.get("status"), r.get("opaque")) or "?"
            by[cat] = by.get(cat, 0) + 1
        order = ["rule", "partial_rule", "text", "unobservable", "human", "not_patient"]
        return {"name": getattr(self.store.s, "rules_name", None), "criteria": len(crit), "trials": len(trials),
                "by_category": [{"category": k, "label": P.CRITERION_STATUS_LABELS.get(k, k), "n": by[k]}
                                for k in order + sorted(set(by) - set(order)) if k in by]}

    def _run(self, conn) -> dict:
        R = self.store.R
        cols = self.store.columns(conn, R, "batch_metrics")
        ce = ("coalesce(sum((counters->>'criterion_evaluations')::bigint) FILTER (WHERE batch_id >= 0), 0)::bigint"
              if "counters" in cols else "NULL::bigint")
        dj = ("coalesce(sum((counters->>'deferred_judge_calls')::bigint) FILTER (WHERE batch_id >= 0), 0)::bigint"
              if "counters" in cols else "NULL::bigint")
        tf = "coalesce(sum(timers_fired), 0)::bigint" if "timers_fired" in cols else "NULL::bigint"
        er = ("coalesce(sum(evals_rule) FILTER (WHERE batch_id >= 0), 0)::bigint" if "evals_rule" in cols
              else "NULL::bigint")
        r = conn.execute(
            f"SELECT count(*) FILTER (WHERE batch_id >= 0) AS batches, "
            f"coalesce(sum(events_applied), 0)::bigint AS events, {ce} AS evaluations, {er} AS rule_evaluations, "
            f"{tf} AS timers_fired, {dj} AS held_back, "
            f"coalesce(sum(judge_requests) FILTER (WHERE batch_id >= 0), 0)::bigint AS judge_requests, "
            f"coalesce(sum(status_changes), 0)::bigint AS status_changes, "
            f"max(committed_at) AS last_commit, min(sim_ts_max) AS sim_from, max(sim_ts_max) AS sim_to, "
            f"min(query_name) FILTER (WHERE batch_id >= 0) AS query_name FROM {R}.batch_metrics").fetchone()
        ev = int(r["events"] or 0)
        out = {k: (int(r[k]) if r[k] is not None else None)
               for k in ("batches", "events", "evaluations", "rule_evaluations", "timers_fired", "held_back",
                         "judge_requests", "status_changes")}
        out.update({"query_name": r["query_name"], "last_commit": P.iso(r["last_commit"]),
                    "sim_from": P.iso(r["sim_from"]), "sim_to": P.iso(r["sim_to"]),
                    "evaluations_per_event": round(out["evaluations"] / ev, 1) if ev and out["evaluations"] else None})
        return out

    # ------------------------------------------------------------------ examples

    def _criterion(self, cid: str, crit: dict, trials: dict) -> dict:
        st = self.store
        c = st._criterion(cid, crit)
        idx = self.index()
        ic = idx.criteria.get(cid)
        keys = list(ic.depends_on) if ic else []
        nct = cid.split(":")[0]
        return {**{k: c.get(k) for k in ("criterion_id", "polarity", "status", "category", "category_label",
                                          "text", "rule_text", "reason")},
                "nct_id": nct, "title": (trials.get(nct) or {}).get("title"),
                "depends_on": [{"key": k, "label": key_label(k),
                                "criteria_reading": len(idx.lookup(k)) if not k.endswith("*") else None}
                               for k in keys[:12]],
                "depends_on_n": len(keys),
                "time_sensitive": bool(ic and ic.time_sensitive)}

    def _patient(self, conn, pid: str) -> dict:
        p = conn.execute(f"SELECT patient_id, sex, birth_date, death_date FROM {self.store.R}.patients "
                         f"WHERE patient_id = %s", (pid,)).fetchone() or {}
        return {"patient_id": pid, "sex": p.get("sex"), "birth_date": P.iso(p.get("birth_date")),
                "death_date": P.iso(p.get("death_date"))}

    def _event_example(self, conn, trials: dict) -> dict | None:
        st, R, E = self.store, self.store.R, self.store.E
        if st.has_events(conn):
            sel = ("sc.*, e.display, e.value_num, e.value_text, e.unit, e.system AS esystem, e.code AS ecode, "
                   "(p.death_date IS NOT NULL) AS died")
            join = f"JOIN {E}.events e ON e.event_id = sc.event_id"
        else:
            sel = ("sc.*, NULL::text AS display, NULL::float8 AS value_num, NULL::text AS value_text, "
                   "NULL::text AS unit, NULL::text AS esystem, NULL::text AS ecode, (p.death_date IS NOT NULL) AS died")
            join = ""
        rows = conn.execute(
            f"SELECT {sel} FROM {R}.status_changes sc {join} JOIN {R}.patients p ON p.patient_id = sc.patient_id "
            f"WHERE sc.trigger = 'event' AND sc.event_kind = 'observation' AND sc.batch_id >= 0 "
            f"AND sc.from_status IN {CAND} AND sc.to_status = 'ineligible' "
            f"ORDER BY sc.ts, sc.patient_id, sc.nct_id LIMIT 400").fetchall()
        row = _pick(rows, lambda r: score_event_row(r, st.ref.rules or {}))
        if row is None:
            return None
        crit = st.criteria_map(conn)
        cid = row["criteria"].split("|")[0]
        key = None
        system = row.get("esystem")
        code = row.get("ecode")
        if not system and row.get("event_code") and ":" in str(row["event_code"]):
            system, code = str(row["event_code"]).split(":", 1)
        if system and code:
            from ctm.rules.keys import code_key

            key = code_key("lab", system, str(code))
        idx = self.index()
        reading = sorted(idx.lookup(key)) if key else []
        tracked = {r["nct_id"] for r in conn.execute(
            f"SELECT nct_id FROM {R}.pair_status WHERE patient_id = %s AND tracked", (row["patient_id"],)).fetchall()}
        all_pairs = {r["nct_id"] for r in conn.execute(
            f"SELECT nct_id FROM {R}.pair_status WHERE patient_id = %s", (row["patient_id"],)).fetchall()}
        scope = tracked or all_pairs
        touched = [c for c in reading if c.split(":")[0] in scope]
        in_scope_total = sum(len(idx.criteria_of(n)) for n in scope)
        change = st._change(row, trials)
        return {
            "patient": self._patient(conn, row["patient_id"]),
            "ts": P.iso(row["ts"]),
            "batch_id": row.get("batch_id"),
            "event_text": P.event_text("observation", row.get("display"), row.get("value_num"),
                                       row.get("value_text"), row.get("unit")),
            "value": (P._num(row["value_num"]) + (f" {row['unit']}" if row.get("unit") else ""))
            if row.get("value_num") is not None else row.get("value_text"),
            "display": row.get("display"),
            "key": key, "key_label": key_label(key) if key else None,
            "criteria_total": len(idx.criteria),
            "criteria_reading_key": len(reading),
            "patient_trials": len(scope), "patient_trials_tracked_now": bool(tracked),
            "patient_criteria": in_scope_total,
            "criteria_touched": len(touched),
            "touched": [{"criterion_id": c, "nct_id": c.split(":")[0],
                         "rule_text": (st.ref.rules.get(c) or {}).get("rule_text")} for c in touched[:8]],
            "change": change,
            "criterion": self._criterion(cid, crit, trials),
        }

    def _timer_example(self, conn, trials: dict) -> dict | None:
        st, R = self.store, self.store.R
        rows = conn.execute(
            f"SELECT sc.*, (p.death_date IS NOT NULL) AS died FROM {R}.status_changes sc "
            f"JOIN {R}.patients p USING (patient_id) WHERE sc.trigger = 'timer' AND sc.batch_id >= 0 "
            f"AND sc.from_status IN {CAND} AND sc.to_status = 'ineligible' "
            f"ORDER BY sc.ts, sc.patient_id, sc.nct_id LIMIT 400").fetchall()
        row = _pick(rows, lambda r: score_timer_row(r, st.ref.rules or {}))
        if row is None:
            return None
        cid = row["criteria"].split("|")[0]
        pt = self._patient(conn, row["patient_id"])
        age = None
        if pt.get("birth_date") and row.get("ts"):
            from datetime import date

            age = P.age_years(date.fromisoformat(pt["birth_date"]), row["ts"])
        return {"patient": pt, "ts": P.iso(row["ts"]), "age_at_change": age, "batch_id": row.get("batch_id"),
                "change": st._change(row, trials),
                "criterion": self._criterion(cid, st.criteria_map(conn), trials)}

    def _answer_example(self, conn, trials: dict, crit: dict) -> dict | None:
        st, R = self.store, self.store.R
        if not st.columns(conn, R, "judge_answers"):
            return None
        rows = conn.execute(
            f"SELECT sc.* FROM {R}.status_changes sc WHERE sc.trigger IN ('answer', 'judge') AND sc.batch_id >= 0 "
            f"AND sc.from_status IN {CAND} AND sc.to_status = 'ineligible' "
            f"ORDER BY sc.ts, sc.patient_id, sc.nct_id LIMIT 300").fetchall()
        causes = st._answer_causes(conn, rows)
        best = None
        for r in rows:
            crits = [c for c in (r.get("criteria") or "").split("|") if c]
            got = st._answers_of_change(r, crits, causes)
            real = [a for a in got if P.answer_source(a.get("model"), a.get("tier")) == "model" and a.get("reason")]
            if len(got) == 1 and real:
                text = (crit.get(real[0]["criterion_id"]) or {}).get("text") or ""
                k = (len(text) < 160, len(real[0]["reason"]) < 220, str(r["ts"]), r["patient_id"])
                if best is None or k > best[0]:
                    best = (k, r, real[0])
        if best is None:
            return None
        _, r, a = best
        return {"patient": self._patient(conn, r["patient_id"]), "ts": P.iso(r["ts"]), "batch_id": r.get("batch_id"),
                "change": st._change(r, trials, causes),
                "answer": {"criterion_id": a["criterion_id"], "verdict": a.get("verdict"),
                           "verdict_label": P.verdict_label(a.get("verdict")), "reason": P.short(a.get("reason"), 300),
                           "model": a.get("model"), "tier": a.get("tier"), "stub": P.is_stub(a.get("model"))},
                "criterion": self._criterion(a["criterion_id"], crit, trials)}

    def _answer_counts(self, conn) -> dict | None:
        st, R = self.store, self.store.R
        cols = st.columns(conn, R, "judge_answers")
        if not {"model", "outcome"} <= cols:
            return None
        rows = conn.execute(f"SELECT model, tier, outcome, count(*) AS n FROM {R}.judge_answers "
                            f"GROUP BY 1, 2, 3").fetchall()
        by_source: dict[str, int] = {}
        models: dict[str, int] = {}
        outcome: dict[str, int] = {}
        for r in rows:
            src = P.answer_source(r["model"], r["tier"])
            if src == "model" and r["tier"] and "cache" in str(r["tier"]):
                src = "cache"
            by_source[src] = by_source.get(src, 0) + r["n"]
            if src in ("model", "cache") and r["model"]:
                models[r["model"]] = models.get(r["model"], 0) + r["n"]
            outcome[r["outcome"] or "?"] = outcome.get(r["outcome"] or "?", 0) + r["n"]
        return {"total": sum(by_source.values()), "by_source": by_source, "models": models, "by_outcome": outcome}

    def _tables(self, conn) -> list[dict]:
        st = self.store
        out = []
        for schema in dict.fromkeys([st.R, st.E]):
            rows = conn.execute(
                "SELECT c.relname AS name, greatest(c.reltuples, 0)::bigint AS rows, "
                "pg_total_relation_size(c.oid) AS bytes FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = %s AND c.relkind IN ('r', 'p')", (schema,)).fetchall()
            for r in rows:
                if r["name"] in TABLES and (schema == st.R or r["name"] == "events"):
                    out.append({"schema": schema, "table": r["name"], "rows_estimate": int(r["rows"]),
                                "bytes": int(r["bytes"]), "holds": TABLES[r["name"]]})
        order = list(TABLES)
        out.sort(key=lambda x: order.index(x["table"]))
        return out
