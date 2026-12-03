"""Parallel sink: Spark tasks write their partition's rows into staging tables; the driver merges once per batch.

The old sink (:func:`ctm.store.sink.write_batch`) collected every output row of a micro-batch to the Spark driver
and wrote them from one Python process; with all 22,901 patients on the full rule set that capped the batch size
(driver memory, ``spark.driver.maxResultSize``) and made the write serial. Here:

1. :func:`partition_writer` - runs inside every Spark task (``df.foreachPartition``): converts the partition's
   rows to tuples (the same functions as the old sink) and COPYs them into UNLOGGED staging tables
   ``stg_changes``, ``stg_judge``, ``stg_answers``, ``stg_pairs``, ``stg_views``, plus one ``stg_stats`` row
   (summed counters, Kafka timestamps, row counts). One transaction per task, which first deletes the task's
   earlier rows (same batch, same partition): a task that Spark retries replaces its own rows.
2. :func:`merge_batch` - on the driver, ONE transaction: insert the batch into ``sink_batches`` (if it is there
   already, the batch was merged before and nothing is done), then INSERT ... SELECT from staging into
   ``status_changes`` / ``judge_requests`` / ``judge_answers``, the newest row per key into ``judge_latest`` and
   ``pair_status`` (same upsert rules as the old sink), the tasks and fact views into ``judge_tasks``. Then the
   metrics row, then the staging tables are emptied.

Exactly once: a crash after the staging writes and before the merge commit leaves no trace in the real tables;
Spark runs the batch again, the staging tables are emptied first and written again. A crash after the merge
commit and before Spark's checkpoint commit: Spark runs the batch again, :func:`is_merged` sees it in
``sink_batches``, and the rows are computed (the state store needs the run) but not written.
"""

from __future__ import annotations

import json
import os
import time
from collections import Counter
from datetime import datetime, timezone
from typing import Iterable

from .sink import (ANSWER_COLS, CHANGE_COLS, JUDGE_COLS, LATEST_COLS, METRIC_COLS, PAIR_COLS, TASK_COLS,
                   answer_tuple, change_tuple, connect, judge_tuple, latency_hist, metrics_upsert_sql, pair_tuple,
                   quantiles, ts)

STAGING_TABLES = ("stg_changes", "stg_judge", "stg_answers", "stg_pairs", "stg_views", "stg_stats")
STG_JUDGE_COLS = JUDGE_COLS + ("data", "part", "n_facts", "ord")  # ord: row number in the partition
STG_PAIR_COLS = PAIR_COLS + ("src", "seq", "part")
STG_VIEW_COLS = ("batch_id", "part", "criterion_id", "facts_hash", "facts_z", "view_status", "n_facts", "ord")
STG_STAT_COLS = ("batch_id", "part", "counters", "kts", "sim_max", "n_rows", "n_changes", "n_judge", "n_pairs")
# live demo traces (rows of kind "trace", only for records sent by the demo controls). Schemas made before these
# tables existed simply have none: every use first checks that the tables are there.
TRACE_COLS = ("batch_id", "patient_id", "src", "seq", "event_id", "ts", "payload")
STG_TRACE_COLS = TRACE_COLS + ("part",)


def _has_traces(cur) -> bool:
    cur.execute("SELECT to_regclass('stg_traces') IS NOT NULL AND to_regclass('event_traces') IS NOT NULL")
    return bool(cur.fetchone()[0])


def _copy(cur, table: str, cols, tuples) -> None:
    with cur.copy(f"COPY {table} ({', '.join(cols)}) FROM STDIN") as cp:
        for t in tuples:
            cp.write_row(t)


CHUNK_ROWS = 5000


def stage_rows(conn, batch_id: int, part: int, rows: Iterable[dict], retry: bool = True,
               chunk_rows: int = CHUNK_ROWS) -> dict:
    """Write one partition's output rows into the staging tables (one transaction). Returns row counts.

    The rows are converted and COPYed in chunks of ``chunk_rows`` (a partition of a full-population batch has
    tens of thousands of rows; only one chunk is held in memory at a time).
    ``retry``: delete this partition's earlier rows first (a retried task; the staging tables are emptied
    before every batch, so a first attempt has nothing to delete)."""
    changes, judges, answers, pairs, views, traces = [], [], [], [], [], []
    c: Counter = Counter()
    kts: list[int] = []
    sim_max = None
    n = 0
    totals = Counter()
    pair_keys: set = set()
    import zlib

    def n_facts(data):
        try:
            return json.loads(zlib.decompress(data)).get("n_facts")
        except Exception:  # noqa: BLE001 - only a convenience column
            return None

    cur = conn.cursor()
    if retry:
        for t in STAGING_TABLES:
            cur.execute(f"DELETE FROM {t} WHERE batch_id = %s AND part = %s", (batch_id, part))

    def flush():
        for name, cols, buf in (("stg_changes", CHANGE_COLS + ("part",), changes), ("stg_judge", STG_JUDGE_COLS, judges),
                                ("stg_answers", ANSWER_COLS + ("part",), answers), ("stg_pairs", STG_PAIR_COLS, pairs),
                                ("stg_views", STG_VIEW_COLS, views)):
            if buf:
                _copy(cur, name, cols, buf)
                totals[name] += len(buf)
                buf.clear()

    for r in rows:
        if n and n % chunk_rows == 0:
            flush()
        n += 1
        k = r["kind"]
        if k == "change":
            changes.append(change_tuple(batch_id, r) + (part,))
        elif k == "judge":
            data = r.get("data")
            if data is not None and r.get("facts_hash") is not None:  # a fact view for judge_tasks
                data = bytes(data)
                judges.append(judge_tuple(batch_id, r) + (data, part, n_facts(data), n))
            else:
                judges.append(judge_tuple(batch_id, r) + (None, part, None, n))
        elif k == "pair":
            pairs.append(pair_tuple(batch_id, r) + (r["src"], int(r["seq"]), part))
            pair_keys.add((r["patient_id"], r["nct_id"]))
        elif k == "answer":
            answers.append(answer_tuple(batch_id, r) + (part,))
        elif k == "view":
            data = bytes(r["data"]) if r.get("data") is not None else None
            nf = n_facts(data) if data is not None else None
            views.append((batch_id, part, r["criterion_id"], r["facts_hash"], data, r.get("trigger"), nf, n))
        elif k == "stat":
            p = json.loads(r["payload"])
            c.update(p["c"])
            kts += p["kts"]
            if r.get("ts") is not None:
                sim_max = r["ts"] if sim_max is None else max(sim_max, r["ts"])
        elif k == "trace":
            traces.append((batch_id, r["patient_id"], r["src"], int(r["seq"]), r["event_id"], ts(r.get("ts")),
                           r["payload"], part))
    flush()
    if traces and _has_traces(cur):
        if retry:
            cur.execute("DELETE FROM stg_traces WHERE batch_id = %s AND part = %s", (batch_id, part))
        _copy(cur, "stg_traces", STG_TRACE_COLS, traces)
    # pairs: counted per key, as the old sink did
    _copy(cur, "stg_stats", STG_STAT_COLS, [(batch_id, part, json.dumps(dict(c), separators=(",", ":")), kts,
                                            sim_max, n, totals["stg_changes"], totals["stg_judge"], len(pair_keys))])
    cur.close()
    conn.commit()
    return {"rows": n, "changes": totals["stg_changes"], "judge": totals["stg_judge"], "pairs": totals["stg_pairs"]}


def partition_writer(dsn: str, schema: str, batch_id: int):
    """The function for ``df.foreachPartition``: stage this task's rows (runs in the Spark executor)."""
    def write(rows):
        from pyspark import TaskContext

        tc = TaskContext.get()
        part = tc.partitionId()
        mark = os.environ.get("CTM_SINK_PID_DIR")
        if mark:  # memory measurements: tell the sampler which Python workers are sink workers
            os.makedirs(mark, exist_ok=True)
            open(os.path.join(mark, str(os.getpid())), "w").close()
        conn = connect(dsn, schema)
        try:
            stage_rows(conn, int(batch_id), int(part), (r.asDict() for r in rows), retry=tc.attemptNumber() > 0)
        finally:
            conn.close()
    return write


def consume(rows) -> None:
    """For a batch merged already: run the plan (the state store needs it), write nothing."""
    for _ in rows:
        pass


def is_merged(conn, batch_id: int) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM sink_batches WHERE batch_id = %s", (batch_id,))
        hit = cur.fetchone() is not None
    conn.commit()
    return hit


def note_rerun(conn, batch_id: int) -> None:
    with conn.cursor() as cur:
        cur.execute("UPDATE sink_batches SET skipped_reruns = skipped_reruns + 1 WHERE batch_id = %s", (batch_id,))
    conn.commit()


def clear(conn) -> None:
    """Empty the staging tables (leftovers of a batch that was not merged, or of the batch just merged)."""
    with conn.cursor() as cur:
        cur.execute("TRUNCATE " + ", ".join(STAGING_TABLES + (("stg_traces",) if _has_traces(cur) else ())))
    conn.commit()


def _cols(cols) -> str:
    return ", ".join(cols)


def merge_sql(request_rows: bool) -> list[str]:
    """The statements of the merge transaction (parameter: the batch id, as %(b)s)."""
    out = [
        "DELETE FROM status_changes WHERE batch_id = %(b)s",
        "DELETE FROM judge_requests WHERE batch_id = %(b)s",
        "DELETE FROM judge_answers WHERE batch_id = %(b)s",
        f"INSERT INTO status_changes ({_cols(CHANGE_COLS)}) SELECT {_cols(CHANGE_COLS)} FROM stg_changes "
        f"WHERE batch_id = %(b)s",
        f"INSERT INTO judge_answers ({_cols(ANSWER_COLS)}) SELECT {_cols(ANSWER_COLS)} FROM stg_answers "
        f"WHERE batch_id = %(b)s",
    ]
    if request_rows:
        out.append(f"INSERT INTO judge_requests ({_cols(JUDGE_COLS)}) SELECT {_cols(JUDGE_COLS)} FROM stg_judge "
                   f"WHERE batch_id = %(b)s")
    upd = ", ".join(f"{c} = EXCLUDED.{c}" for c in LATEST_COLS if c not in ("patient_id", "criterion_id"))
    # newest async request per (patient, criterion) of the batch: highest (src, seq), src b < i < t
    out.append(
        f"INSERT INTO judge_latest ({_cols(LATEST_COLS)}) "
        f"SELECT DISTINCT ON (patient_id, criterion_id) {_cols(LATEST_COLS)} FROM stg_judge "
        f"WHERE batch_id = %(b)s AND request_id IS NOT NULL ORDER BY patient_id, criterion_id, src DESC, seq DESC "
        f"ON CONFLICT (patient_id, criterion_id) DO UPDATE SET {upd} "
        f"WHERE (judge_latest.batch_id, judge_latest.src, judge_latest.seq) <= "
        f"(EXCLUDED.batch_id, EXCLUDED.src, EXCLUDED.seq)")
    # fact views the drain asked for (first with a view wins), applied before this batch's new tasks (old order)
    out.append(
        "UPDATE judge_tasks t SET facts_z = coalesce(v.facts_z, t.facts_z), n_facts = coalesce(v.n_facts, t.n_facts), "
        "view_status = v.view_status FROM (SELECT DISTINCT ON (criterion_id, facts_hash) criterion_id, facts_hash, "
        "facts_z, view_status, n_facts FROM stg_views WHERE batch_id = %(b)s "
        "ORDER BY criterion_id, facts_hash, (facts_z IS NULL), part, ord) v "
        "WHERE t.criterion_id = v.criterion_id AND t.facts_hash = v.facts_hash "
        "AND (t.view_status IS NULL OR t.view_status <> 'current')")
    # tasks with a fact view (facts_view mode): the first request of the batch wins, existing tasks are kept
    out.append(
        f"INSERT INTO judge_tasks ({_cols(TASK_COLS)}) "
        f"SELECT DISTINCT ON (criterion_id, facts_hash) criterion_id, facts_hash, nct_id, criterion_kind, data, "
        f"n_facts, batch_id, ts FROM stg_judge WHERE batch_id = %(b)s AND data IS NOT NULL "
        f"AND facts_hash IS NOT NULL ORDER BY criterion_id, facts_hash, part, ord "
        f"ON CONFLICT (criterion_id, facts_hash) DO NOTHING")
    pupd = ", ".join(f"{c} = EXCLUDED.{c}" for c in PAIR_COLS
                     if c not in ("patient_id", "nct_id", "last_change_ts", "blocking"))
    # blocking: the row of a pair dropped at death has a count only if one of its changes fell in this batch;
    # otherwise it is empty and the stored count (from the batch of that change) is kept
    out.append(
        f"INSERT INTO pair_status ({_cols(PAIR_COLS)}) "
        f"SELECT DISTINCT ON (patient_id, nct_id) {_cols(PAIR_COLS)} FROM stg_pairs WHERE batch_id = %(b)s "
        f"ORDER BY patient_id, nct_id, src DESC, seq DESC "
        f"ON CONFLICT (patient_id, nct_id) DO UPDATE SET {pupd}, "
        f"blocking = COALESCE(EXCLUDED.blocking, pair_status.blocking), "
        f"last_change_ts = COALESCE(EXCLUDED.last_change_ts, pair_status.last_change_ts), updated_at = now() "
        f"WHERE pair_status.batch_id <= EXCLUDED.batch_id")
    return out


def merge_batch(conn, batch_id: int, *, request_rows: bool = True, query_name: str = "",
                started_at: float | None = None, collect_ms: int | None = None) -> dict | None:
    """Merge the staged batch (one transaction). None if the batch had been merged before (nothing written)."""
    t0 = time.perf_counter()
    b = int(batch_id)
    with conn.cursor() as cur:
        cur.execute("SELECT coalesce(sum(n_rows), 0) FROM stg_stats WHERE batch_id = %s", (b,))
        staged = int(cur.fetchone()[0])
        cur.execute("INSERT INTO sink_batches (batch_id, staged_rows) VALUES (%s, %s) ON CONFLICT DO NOTHING "
                    "RETURNING batch_id", (b, staged))
        if cur.fetchone() is None:
            conn.rollback()
            return None
        replaced = 0
        for i, sql in enumerate(merge_sql(request_rows)):
            cur.execute(sql, {"b": b})
            if i < 3:
                replaced += cur.rowcount
        if _has_traces(cur):  # live demo traces (usually none)
            cur.execute("DELETE FROM event_traces WHERE batch_id = %(b)s", {"b": b})
            cur.execute(f"INSERT INTO event_traces ({_cols(TRACE_COLS)}) SELECT {_cols(TRACE_COLS)} FROM stg_traces "
                        f"WHERE batch_id = %(b)s", {"b": b})
        cur.execute("SELECT counters, kts, sim_max, n_changes, n_judge, n_pairs FROM stg_stats WHERE batch_id = %s",
                    (b,))
        stats = cur.fetchall()
    conn.commit()
    commit = time.time()
    sink_ms = int((time.perf_counter() - t0) * 1000)
    c: Counter = Counter()
    kts: list[int] = []
    sim_max = None
    n_changes = n_judge = n_pairs = 0
    for cj, kk, sm, nc, nj, npr in stats:
        c.update(cj or {})
        kts += list(kk or [])
        if sm is not None:
            sim_max = sm if sim_max is None else max(sim_max, sm)
        n_changes += nc or 0
        n_judge += nj or 0
        n_pairs += npr or 0
    lat = [int(commit * 1000) - int(k) for k in kts]
    p50, p95, mx = quantiles(lat)
    m = {
        "batch_id": b, "query_name": query_name,
        "started_at": datetime.fromtimestamp(started_at, tz=timezone.utc) if started_at else None,
        "committed_at": datetime.fromtimestamp(commit, tz=timezone.utc),
        "input_rows": None,
        "events_applied": c.get("events_applied", 0), "bursts": c.get("bursts", 0), "keys": c.get("keys", 0),
        "timer_calls": c.get("timer_calls", 0),
        "evals_rule": c.get("evals_rule", 0), "evals_text": c.get("evals_text", 0),
        "evals_unobservable": c.get("evals_unobservable", 0), "evals_human": c.get("evals_human", 0),
        "judge_requests": n_judge, "status_changes": n_changes, "pair_rows": n_pairs,
        "timers_fired": c.get("timers_fired", 0), "late_bursts": c.get("late_bursts", 0),
        "duplicates": c.get("duplicates", 0), "pending_events": c.get("pending_events", 0),
        "sim_ts_max": ts(sim_max), "watermark": None,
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
    m["staged_rows"] = staged
    return m


SECONDARY_INDEXES = ("judge_latest_task", "status_changes_trial", "status_changes_patient", "status_changes_ts",
                     "pair_status_trial", "judge_requests_patient", "judge_requests_criterion", "judge_requests_task",
                     "judge_requests_pc")


def drop_secondary_indexes(conn) -> list[str]:
    """Bulk runs: drop the indexes the stream itself does not need (``ctm.store.apply`` recreates them)."""
    dropped = []
    with conn.cursor() as cur:
        for idx in SECONDARY_INDEXES:
            cur.execute(f"DROP INDEX IF EXISTS {idx}")
            dropped.append(idx)
    conn.commit()
    return dropped


__all__ = ["STAGING_TABLES", "SECONDARY_INDEXES", "clear", "consume", "drop_secondary_indexes", "is_merged",
           "merge_batch", "merge_sql", "note_rerun", "partition_writer", "stage_rows"]
