"""Write one micro-batch of operator output rows to PostgreSQL, idempotently.

The operator emits rows of four kinds (see ``ctm.stream.processor``):
``change`` (status change), ``judge`` (judge request), ``pair`` (current pair
summary) and ``stat`` (per-key counters and the Kafka timestamps of the events
processed); with asynchronous judging also ``answer`` (what the operator did with a
judge answer message: ``judge_answers``), and judge rows carry the fact view, stored
once per (criterion, facts hash) in ``judge_tasks`` (``ON CONFLICT DO NOTHING``).
:func:`write_batch` writes them in **one transaction**:

1. ``DELETE`` the batch's rows from the append-only tables (a retried batch
   replaces exactly what an earlier attempt wrote), then ``COPY`` them in;
2. upsert the newest pair row per (patient, trial) into ``pair_status``
   (``WHERE pair_status.batch_id <= EXCLUDED.batch_id``: never overwrite a
   newer batch; an empty ``blocking`` keeps the stored count: the row of a
   pair dropped at death carries a count only when one of its status changes
   fell in the same batch);
3. upsert the ``batch_metrics`` row (after the commit, with the latency
   measured at the commit).

So a micro-batch that Spark re-executes after a crash (same batch id, same
input, same state version, hence the same rows) leaves the tables as one
execution would.
"""

from __future__ import annotations

import json
import math
import time
import zlib
from collections import Counter
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping

CHANGE_COLS = ("batch_id", "patient_id", "src", "seq", "cohort", "nct_id", "ts", "from_status", "to_status",
               "from_blocking", "to_blocking", "to_confirm", "trigger", "criteria", "event_id", "event_kind",
               "event_code", "answer_grp", "answer_requests")
JUDGE_COLS = ("batch_id", "patient_id", "src", "seq", "nct_id", "criterion_id", "ts", "trigger", "facts_hash",
              "request_id", "criterion_kind")
TASK_COLS = ("criterion_id", "facts_hash", "nct_id", "criterion_kind", "facts_z", "n_facts", "first_batch", "first_ts")
ANSWER_COLS = ("batch_id", "patient_id", "src", "seq", "nct_id", "criterion_id", "request_id", "facts_hash",
               "outcome", "at", "after_bursts", "grp", "kafka_offset", "kafka_ts", "verdict", "tier", "model",
               "answer")
PAIR_COLS = ("patient_id", "nct_id", "cohort", "status", "blocking", "failed", "pending", "to_confirm",
             "opaque_pending", "deceased", "tracked", "breakdown", "failed_criteria", "pending_criteria",
             "pending_evidence", "sim_ts", "last_change_ts", "batch_id")
METRIC_COLS = ("batch_id", "query_name", "started_at", "committed_at", "input_rows", "events_applied", "bursts",
               "keys", "timer_calls", "evals_rule", "evals_text", "evals_unobservable", "evals_human",
               "judge_requests", "status_changes", "pair_rows", "timers_fired", "late_bursts", "duplicates",
               "pending_events", "sim_ts_max", "watermark", "collect_ms", "sink_ms", "python_step_ms",
               "latency_p50_ms", "latency_p95_ms", "latency_max_ms", "latency_hist", "counters", "answers_applied",
               "answers_stale")
SRC_RANK = {"b": 0, "i": 1, "t": 2}


def ts(t) -> datetime | None:
    if t is None:
        return None
    return datetime.fromtimestamp(int(t), tz=timezone.utc)


def copy_sql(table: str, cols: Iterable[str]) -> str:
    return f"COPY {table} ({', '.join(cols)}) FROM STDIN"


def delete_batch_sql(table: str) -> str:
    return f"DELETE FROM {table} WHERE batch_id = %s"


def pair_upsert_sql() -> str:
    cols = ", ".join(PAIR_COLS)
    upd = ", ".join(f"{c} = EXCLUDED.{c}" for c in PAIR_COLS
                    if c not in ("patient_id", "nct_id", "last_change_ts", "blocking"))
    return (f"INSERT INTO pair_status ({cols}) SELECT {cols} FROM _pair_in "
            f"ON CONFLICT (patient_id, nct_id) DO UPDATE SET {upd}, "
            f"blocking = COALESCE(EXCLUDED.blocking, pair_status.blocking), "
            f"last_change_ts = COALESCE(EXCLUDED.last_change_ts, pair_status.last_change_ts), updated_at = now() "
            f"WHERE pair_status.batch_id <= EXCLUDED.batch_id")


def metrics_upsert_sql(cols: Iterable[str] = METRIC_COLS) -> str:
    cols = list(cols)
    upd = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c != "batch_id")
    ph = ", ".join(["%s"] * len(cols))
    return (f"INSERT INTO batch_metrics ({', '.join(cols)}) VALUES ({ph}) "
            f"ON CONFLICT (batch_id) DO UPDATE SET {upd}, attempts = batch_metrics.attempts + 1, "
            f"replaced_rows = batch_metrics.replaced_rows + %s")


def progress_update_sql() -> str:
    return ("UPDATE batch_metrics SET progress = %s, state_rows = %s, rows_dropped_by_watermark = %s, "
            "batch_ms = %s, input_rows = %s, watermark = %s WHERE batch_id = %s")


def quantiles(values: list[int]) -> tuple[int | None, int | None, int | None]:
    """p50, p95, max (nearest-rank) of a list of integers."""
    if not values:
        return None, None, None
    v = sorted(values)
    n = len(v)

    def q(p):
        k = max(0, min(n - 1, math.ceil(p * n) - 1))
        return v[k]

    return q(0.50), q(0.95), v[-1]


def latency_hist(values: list[int]) -> dict[str, int]:
    """Latencies rounded to two significant digits (ms) -> count; merging batches gives quantiles within 5%."""
    h: Counter = Counter()
    for v in values:
        v = max(0, int(v))
        if v >= 100:
            e = 10 ** (len(str(v)) - 2)
            v = (v // e) * e
        h[v] += 1
    return {str(k): n for k, n in sorted(h.items())}


def hist_quantiles(hist: dict, qs=(0.5, 0.95, 0.99)) -> dict:
    items = sorted((int(k), n) for k, n in hist.items())
    total = sum(n for _, n in items)
    out = {}
    for q in qs:
        need = math.ceil(q * total)
        acc = 0
        for v, n in items:
            acc += n
            if acc >= need:
                out[f"p{int(q * 100)}"] = v
                break
    out["n"] = total
    out["max"] = items[-1][0] if items else None
    return out


# ------------------------------------------------------------------ row shaping


def split_rows(rows: Iterable[Mapping[str, Any]]):
    """-> (changes, judges, newest pair row per pair, summed counters, Kafka timestamps, max sim time)."""
    changes, judges, kts = [], [], []
    pairs: dict[tuple[str, str], tuple] = {}
    counters: Counter = Counter()
    sim_max = None
    for r in rows:
        k = r["kind"]
        if k == "change":
            changes.append(r)
        elif k == "judge":
            judges.append(r)
        elif k == "pair":
            key = (r["patient_id"], r["nct_id"])
            order = (SRC_RANK.get(r["src"], 9), int(r["seq"]))
            cur = pairs.get(key)
            if cur is None or order > cur[0]:
                pairs[key] = (order, r)
        elif k == "stat":
            p = json.loads(r["payload"])
            counters.update(p["c"])
            kts += p["kts"]
            if r.get("ts") is not None:
                sim_max = r["ts"] if sim_max is None else max(sim_max, r["ts"])
    return changes, judges, [v[1] for v in pairs.values()], counters, kts, sim_max


def change_tuple(batch_id: int, r: Mapping[str, Any]) -> tuple:
    return (batch_id, r["patient_id"], r["src"], int(r["seq"]), r.get("cohort"), r["nct_id"], ts(r["ts"]),
            r.get("from_status"), r.get("to_status"), _int(r.get("from_blocking")), _int(r.get("to_blocking")),
            _int(r.get("to_confirm")), r.get("trigger"), r.get("criteria") or "", r.get("event_id"),
            r.get("event_kind"), r.get("event_code"), *_answer_ref(r))


def _answer_ref(r: Mapping[str, Any]) -> tuple:
    p = r.get("payload")
    if not p:
        return None, None
    p = json.loads(p)
    reqs = p.get("answer_requests")
    return _int(p.get("answer_grp")), ("|".join(reqs) if reqs else None)


def judge_tuple(batch_id: int, r: Mapping[str, Any]) -> tuple:
    p = json.loads(r["payload"]) if r.get("payload") else {}
    return (batch_id, r["patient_id"], r["src"], int(r["seq"]), r["nct_id"], r["criterion_id"], ts(r["ts"]),
            r.get("trigger"), r.get("facts_hash"), p.get("request_id"), p.get("criterion_kind"))


def task_tuples(batch_id: int, judges: Iterable[Mapping[str, Any]]) -> list[tuple]:
    """One judge_tasks row per distinct (criterion, facts hash) among the batch's async requests (first wins)."""
    out: dict[tuple[str, str], tuple] = {}
    for r in judges:
        if r.get("data") is None or r.get("facts_hash") is None:
            continue
        k = (r["criterion_id"], r["facts_hash"])
        if k in out:
            continue
        data = bytes(r["data"])
        p = json.loads(r["payload"]) if r.get("payload") else {}
        n_facts = None
        try:
            n_facts = json.loads(zlib.decompress(data)).get("n_facts")
        except Exception:  # noqa: BLE001 - only a convenience column
            pass
        out[k] = (k[0], k[1], r.get("nct_id"), p.get("criterion_kind"), data, n_facts, batch_id, ts(r["ts"]))
    return list(out.values())


LATEST_COLS = ("patient_id", "criterion_id", "nct_id", "facts_hash", "request_id", "criterion_kind", "ts", "trigger",
               "batch_id", "src", "seq")


def latest_tuples(batch_id: int, judges: Iterable[Mapping[str, Any]]) -> list[tuple]:
    """The newest async request per (patient, criterion) among the batch's judge rows."""
    best: dict[tuple[str, str], tuple] = {}
    for r in judges:
        if not r.get("payload"):
            continue
        k = (r["patient_id"], r["criterion_id"])
        order = (SRC_RANK.get(r["src"], 9), int(r["seq"]))
        cur = best.get(k)
        if cur is None or order > cur[0]:
            best[k] = (order, r)
    out = []
    for (pid, cid), (_, r) in best.items():
        p = json.loads(r["payload"])
        out.append((pid, cid, r.get("nct_id"), r.get("facts_hash"), p.get("request_id"), p.get("criterion_kind"),
                    ts(r["ts"]), r.get("trigger"), batch_id, r["src"], int(r["seq"])))
    return out


def latest_upsert_sql() -> str:
    cols = ", ".join(LATEST_COLS)
    upd = ", ".join(f"{c} = EXCLUDED.{c}" for c in LATEST_COLS if c not in ("patient_id", "criterion_id"))
    return (f"INSERT INTO judge_latest ({cols}) SELECT {cols} FROM _latest_in "
            f"ON CONFLICT (patient_id, criterion_id) DO UPDATE SET {upd} "
            f"WHERE (judge_latest.batch_id, judge_latest.src, judge_latest.seq) <= "
            f"(EXCLUDED.batch_id, EXCLUDED.src, EXCLUDED.seq)")


def view_tuples(rows: Iterable[Mapping[str, Any]]) -> list[tuple]:
    """Fact views the operator returned for the drain (kind "view"): (criterion, hash, facts_z, status, n)."""
    out = {}
    for r in rows:
        if r["kind"] != "view":
            continue
        data = bytes(r["data"]) if r.get("data") is not None else None
        n = None
        if data is not None:
            try:
                n = json.loads(zlib.decompress(data)).get("n_facts")
            except Exception:  # noqa: BLE001
                pass
        k = (r["criterion_id"], r["facts_hash"])
        if k not in out or (data is not None and out[k][2] is None):
            out[k] = (k[0], k[1], data, r.get("trigger"), n)
    return list(out.values())


def answer_tuple(batch_id: int, r: Mapping[str, Any]) -> tuple:
    p = json.loads(r["payload"])
    a = p.get("answer") or {}
    kts = p.get("kts")
    return (batch_id, r["patient_id"], r["src"], int(r["seq"]), r.get("nct_id"), r["criterion_id"],
            a.get("request_id"), r.get("facts_hash"), r.get("trigger") or "unknown", ts(r.get("ts")),
            _int(p.get("after_bursts")), _int(p.get("grp")), _int(p.get("off")),
            datetime.fromtimestamp(int(kts) / 1000, tz=timezone.utc) if kts is not None else None,
            a.get("verdict"), a.get("tier"), a.get("model"), json.dumps(a, separators=(",", ":")))


def task_insert_sql() -> str:
    cols = ", ".join(TASK_COLS)
    return (f"INSERT INTO judge_tasks ({cols}) SELECT {cols} FROM _task_in "
            f"ON CONFLICT (criterion_id, facts_hash) DO NOTHING")


def pair_tuple(batch_id: int, r: Mapping[str, Any]) -> tuple:
    p = json.loads(r["payload"])
    j = lambda x: None if x is None else json.dumps(x, separators=(",", ":"))  # noqa: E731
    return (r["patient_id"], r["nct_id"], r.get("cohort"), p.get("status"), _int(p.get("blocking")),
            _int(p.get("failed")), _int(p.get("pending")), _int(p.get("to_confirm")),
            _int(p.get("opaque_pending")), p.get("deceased"), bool(p.get("tracked")), j(p.get("breakdown")),
            j(p.get("failed_criteria")), j(p.get("pending_criteria")), j(p.get("pending_evidence") or None),
            ts(r.get("ts")), ts(p.get("last_change_ts")), batch_id)


def _int(v):
    if v is None:
        return None
    try:
        if v != v:  # NaN
            return None
    except TypeError:
        pass
    return int(v)


# ------------------------------------------------------------------ writing


def connect(dsn: str, schema: str):
    import psycopg

    from .apply import check_name

    conn = psycopg.connect(dsn)
    with conn.cursor() as cur:
        cur.execute(f"SET search_path TO {check_name(schema)}")
    conn.commit()
    return conn


def _copy(cur, table: str, cols, tuples) -> None:
    with cur.copy(copy_sql(table, cols)) as cp:
        for t in tuples:
            cp.write_row(t)


def write_batch(conn, batch_id: int, rows: Iterable[Mapping[str, Any]], *, query_name: str = "",
                started_at: float | None = None, collect_ms: int | None = None, watermark_ms: int | None = None,
                request_rows: bool = True, replace: bool = True, metrics: bool = True,
                carry: Counter | None = None) -> dict:
    """Write one micro-batch (one transaction) and its metrics row. Returns the metrics.

    ``request_rows=False``: do not append every judge request to ``judge_requests`` (only ``judge_latest``
    is kept up to date); for large rule sets, where requests run into the tens of millions.
    ``replace=False`` / ``metrics=False`` / ``carry``: one batch written in several parts (the initial state of
    a large run): only the first part deletes earlier rows of the batch, only the last writes the metrics row,
    with the counters of the earlier parts added (``carry``)."""
    t0 = time.perf_counter()
    rows = list(rows)
    changes, judges, pairs, c, kts, sim_max = split_rows(rows)
    if carry:
        c.update(carry)
    answers = [r for r in rows if r["kind"] == "answer"]
    tasks = task_tuples(batch_id, judges)
    latest = latest_tuples(batch_id, judges)
    views = view_tuples(rows)
    with conn.cursor() as cur:
        replaced = 0
        if replace:
            cur.execute(delete_batch_sql("status_changes"), (batch_id,))
            replaced = cur.rowcount
            cur.execute(delete_batch_sql("judge_requests"), (batch_id,))
            replaced += cur.rowcount
            cur.execute(delete_batch_sql("judge_answers"), (batch_id,))
            replaced += cur.rowcount
        _copy(cur, "status_changes", CHANGE_COLS, (change_tuple(batch_id, r) for r in changes))
        if request_rows:
            _copy(cur, "judge_requests", JUDGE_COLS, (judge_tuple(batch_id, r) for r in judges))
        if latest:
            cur.execute("CREATE TEMP TABLE IF NOT EXISTS _latest_in (LIKE judge_latest INCLUDING DEFAULTS) "
                        "ON COMMIT DELETE ROWS")
            _copy(cur, "_latest_in", LATEST_COLS, latest)
            cur.execute(latest_upsert_sql())
        if views:
            cur.execute("CREATE TEMP TABLE IF NOT EXISTS _view_in (criterion_id text, facts_hash text, facts_z bytea, "
                        "view_status text, n_facts int) ON COMMIT DELETE ROWS")
            _copy(cur, "_view_in", ("criterion_id", "facts_hash", "facts_z", "view_status", "n_facts"), views)
            cur.execute("UPDATE judge_tasks t SET facts_z = coalesce(v.facts_z, t.facts_z), "
                        "n_facts = coalesce(v.n_facts, t.n_facts), view_status = v.view_status FROM _view_in v "
                        "WHERE t.criterion_id = v.criterion_id AND t.facts_hash = v.facts_hash "
                        "AND (t.view_status IS NULL OR t.view_status <> 'current')")
        if answers:
            _copy(cur, "judge_answers", ANSWER_COLS, (answer_tuple(batch_id, r) for r in answers))
        if tasks:
            cur.execute("CREATE TEMP TABLE IF NOT EXISTS _task_in (LIKE judge_tasks INCLUDING DEFAULTS) "
                        "ON COMMIT DELETE ROWS")
            _copy(cur, "_task_in", TASK_COLS, tasks)
            cur.execute(task_insert_sql())
        if pairs:
            cur.execute("CREATE TEMP TABLE IF NOT EXISTS _pair_in (LIKE pair_status INCLUDING DEFAULTS) "
                        "ON COMMIT DELETE ROWS")
            _copy(cur, "_pair_in", PAIR_COLS, (pair_tuple(batch_id, r) for r in pairs))
            cur.execute(pair_upsert_sql())
    conn.commit()
    if not metrics:
        return {"counters": dict(c), "status_changes": len(changes), "judge_requests": len(judges),
                "pair_rows": len(pairs)}
    commit = time.time()
    sink_ms = int((time.perf_counter() - t0) * 1000)
    lat = [int(commit * 1000) - int(k) for k in kts]
    p50, p95, mx = quantiles(lat)
    m = {
        "batch_id": batch_id, "query_name": query_name,
        "started_at": datetime.fromtimestamp(started_at, tz=timezone.utc) if started_at else None,
        "committed_at": datetime.fromtimestamp(commit, tz=timezone.utc),
        "input_rows": None,
        "events_applied": c.get("events_applied", 0), "bursts": c.get("bursts", 0), "keys": c.get("keys", 0),
        "timer_calls": c.get("timer_calls", 0),
        "evals_rule": c.get("evals_rule", 0), "evals_text": c.get("evals_text", 0),
        "evals_unobservable": c.get("evals_unobservable", 0), "evals_human": c.get("evals_human", 0),
        "judge_requests": len(judges), "status_changes": len(changes), "pair_rows": len(pairs),
        "timers_fired": c.get("timers_fired", 0), "late_bursts": c.get("late_bursts", 0),
        "duplicates": c.get("duplicates", 0), "pending_events": c.get("pending_events", 0),
        "sim_ts_max": ts(sim_max),
        "watermark": datetime.fromtimestamp(watermark_ms / 1000, tz=timezone.utc) if watermark_ms else None,
        "collect_ms": collect_ms, "sink_ms": sink_ms, "python_step_ms": c.get("step_us", 0) // 1000,
        "latency_p50_ms": p50, "latency_p95_ms": p95, "latency_max_ms": mx,
        "latency_hist": json.dumps(latency_hist(lat), separators=(",", ":")),
        "counters": json.dumps(dict(c), separators=(",", ":")),
        "answers_applied": c.get("answers_applied", 0), "answers_stale": c.get("answers_stale", 0),
    }
    with conn.cursor() as cur:
        cur.execute(metrics_upsert_sql(), tuple(m[k] for k in METRIC_COLS) + (replaced,))
    conn.commit()
    m["counters"] = dict(c)
    m["latency_ms"] = lat
    m["replaced_rows"] = replaced
    return m


def write_progress(conn, p: Mapping[str, Any]) -> None:
    """Store a StreamingQueryProgress (as a dict) on its batch's metrics row."""
    so = (p.get("stateOperators") or [{}])[0]
    wm = (p.get("eventTime") or {}).get("watermark")
    with conn.cursor() as cur:
        cur.execute(progress_update_sql(), (json.dumps(p), so.get("numRowsTotal"),
                                            so.get("numRowsDroppedByWatermark"),
                                            (p.get("durationMs") or {}).get("triggerExecution"),
                                            p.get("numInputRows"), wm, p["batchId"]))
    conn.commit()


# ------------------------------------------------------------------ static data


def load_static(conn, ruleset, patients: list[dict]) -> dict:
    """Upsert trials, criteria and patients (reference data for the pages)."""
    with conn.cursor() as cur:
        cur.execute("CREATE TEMP TABLE _t (LIKE trials) ON COMMIT DROP")
        _copy(cur, "_t", ("nct_id", "title", "min_age", "max_age", "sex", "diseases"),
              ((t.nct_id, t.title, t.min_age, t.max_age, t.sex, list(t.diseases)) for t in ruleset.trials.values()))
        cur.execute("INSERT INTO trials SELECT * FROM _t ON CONFLICT (nct_id) DO UPDATE SET title = EXCLUDED.title, "
                    "min_age = EXCLUDED.min_age, max_age = EXCLUDED.max_age, sex = EXCLUDED.sex, "
                    "diseases = EXCLUDED.diseases")
        cur.execute("CREATE TEMP TABLE _c (LIKE criteria) ON COMMIT DROP")
        _copy(cur, "_c", ("criterion_id", "nct_id", "polarity", "status", "time_sensitive", "depends_on", "text"),
              ((c.criterion_id, c.nct_id, c.polarity, c.status, bool(c.time_sensitive), list(c.depends_on), c.text)
               for c in ruleset.criteria))
        cur.execute("INSERT INTO criteria SELECT * FROM _c ON CONFLICT (criterion_id) DO UPDATE SET "
                    "nct_id = EXCLUDED.nct_id, polarity = EXCLUDED.polarity, status = EXCLUDED.status, "
                    "time_sensitive = EXCLUDED.time_sensitive, depends_on = EXCLUDED.depends_on, text = EXCLUDED.text")
        cur.execute("CREATE TEMP TABLE _p (LIKE patients) ON COMMIT DROP")
        _copy(cur, "_p", ("patient_id", "cohort", "sex", "birth_date", "death_date"),
              ((p["patient_id"], p.get("cohort"), p.get("sex"), p.get("birth_date"), p.get("death_date"))
               for p in patients))
        cur.execute("INSERT INTO patients SELECT * FROM _p ON CONFLICT (patient_id) DO UPDATE SET "
                    "cohort = EXCLUDED.cohort, sex = EXCLUDED.sex, birth_date = EXCLUDED.birth_date, "
                    "death_date = EXCLUDED.death_date")
    conn.commit()
    return {"trials": len(ruleset.trials), "criteria": len(ruleset.criteria), "patients": len(patients)}
