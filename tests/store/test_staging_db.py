"""Parallel sink (``ctm.store.staging``) against PostgreSQL: same tables as the driver sink, idempotent merge,
and exactly once through a crash before / after the merge commit. Throw-away schemas; skipped without a
database."""

from __future__ import annotations

import json
import os
import zlib

import pytest

psycopg = pytest.importorskip("psycopg")

from ctm.store import sink, staging  # noqa: E402
from ctm.store.apply import apply  # noqa: E402
from ctm.stream.config import pg_dsn  # noqa: E402

PID = os.getpid()
TABLES = {  # table -> ORDER BY (every column is compared)
    "status_changes": "batch_id, patient_id, src, seq, nct_id",
    "judge_requests": "batch_id, patient_id, src, seq, criterion_id",
    "judge_answers": "batch_id, patient_id, src, seq, criterion_id",
    "judge_latest": "patient_id, criterion_id",
    "judge_tasks": "criterion_id, facts_hash",
    "pair_status": "patient_id, nct_id",
}
SKIP = {"updated_at", "created_at", "id"}


def _pair(pid, nct, src, seq, status, blocking, t, extra=None):
    p = {"status": status, "blocking": blocking, "failed": 0, "pending": blocking, "to_confirm": 0,
         "opaque_pending": 0, "tracked": True, "breakdown": {"x": blocking},
         "pending_criteria": [f"{nct}:inc:1"], "last_change_ts": t, **(extra or {})}
    return {"kind": "pair", "patient_id": pid, "nct_id": nct, "src": src, "seq": seq, "cohort": "c", "ts": t,
            "payload": json.dumps(p)}


def _judge(pid, cid, src, seq, t, h, rid, view=None):
    r = {"kind": "judge", "patient_id": pid, "nct_id": cid.split(":")[0], "criterion_id": cid, "src": src,
         "seq": seq, "ts": t, "trigger": "event", "facts_hash": h}
    if rid is not None:  # as the operator: a payload only with a request id
        r["payload"] = json.dumps({"request_id": rid, "criterion_kind": "inclusion"})
    if view is not None:
        r["data"] = zlib.compress(json.dumps({"n_facts": view}).encode())
    return r


def batch_rows(b: int) -> list[list[dict]]:
    """Two partitions of one batch's output rows (keys can repeat across partitions only for tasks/views)."""
    t = 1_700_000_000 + b * 100
    p0 = [
        {"kind": "change", "patient_id": "p1", "src": "i", "seq": 1, "cohort": "c", "nct_id": "N1", "ts": t,
         "from_status": "possible", "to_status": "ineligible", "from_blocking": 1, "to_blocking": 0,
         "trigger": "event", "criteria": "N1:exc:1", "event_id": "e1", "event_kind": "dx", "event_code": "X"},
        _pair("p1", "N1", "b", 0, "possible", 2, t),
        _pair("p1", "N1", "i", 3, "ineligible", 0, t + 1),        # newest of p1/N1 (src i > b)
        _pair("p1", "N2", "t", 1, "possible", 1, t + 2),
        _pair("p1", "N2", "i", 9, "possible", 5, t + 1),           # older: t > i whatever the seq
        _judge("p1", "N1:inc:1", "i", 1, t, "h1", f"r{b}a", view=2),
        _judge("p1", "N1:inc:1", "i", 4, t + 1, "h2", f"r{b}b", view=3),  # newest of p1/N1:inc:1
        _judge("p1", "N2:inc:1", "b", 7, t, "h3", f"r{b}c"),
        {"kind": "answer", "patient_id": "p1", "nct_id": "N1", "criterion_id": "N1:inc:1", "src": "i", "seq": 2,
         "ts": t, "facts_hash": "h1", "trigger": "answer",
         "payload": json.dumps({"answer": {"request_id": f"r{b}a", "verdict": "met", "tier": "t1"},
                                "kts": t * 1000, "grp": 1, "off": 3, "after_bursts": 0})},
        {"kind": "view", "criterion_id": "N1:inc:1", "facts_hash": "h1", "trigger": "current",
         "data": zlib.compress(json.dumps({"n_facts": 2}).encode())},
        {"kind": "stat", "payload": json.dumps({"c": {"events_applied": 3, "bursts": 2}, "kts": [t * 1000]}),
         "ts": t + 2},
    ]
    p1 = [
        _pair("p2", "N1", "i", 2, "possible", 1, t + 3, {"pending_evidence": {"a": [1]}}),
        _judge("p2", "N1:inc:1", "t", 0, t + 3, "h1", f"r{b}d", view=2),   # same task as p1's first request
        _judge("p2", "N1:exc:2", "i", 5, t + 3, None, None),               # no request id: requests only
        {"kind": "stat", "payload": json.dumps({"c": {"events_applied": 4, "keys": 1}, "kts": [t * 1000 + 5]}),
         "ts": t + 3},
    ]
    return [p0, p1]


def dump(conn) -> dict:
    out = {}
    with conn.cursor() as cur:
        for tbl, order in TABLES.items():
            cur.execute(f"SELECT * FROM {tbl} ORDER BY {order}")
            names = [d.name for d in cur.description]
            out[tbl] = [tuple(v for n, v in zip(names, row) if n not in SKIP) for row in cur.fetchall()]
        cur.execute("SELECT batch_id, events_applied, bursts, keys, judge_requests, status_changes, pair_rows, "
                    "answers_applied, sim_ts_max FROM batch_metrics ORDER BY batch_id")
        out["batch_metrics"] = cur.fetchall()
    conn.commit()
    return out


@pytest.fixture()
def schemas():
    try:
        c0 = psycopg.connect(pg_dsn(), connect_timeout=3)
    except Exception:  # noqa: BLE001
        pytest.skip("no PostgreSQL")
    names = [f"test_stg_{PID}_a", f"test_stg_{PID}_b"]
    for s in names:
        apply(c0, s, reset=True)
    conns = [sink.connect(pg_dsn(), s) for s in names]
    yield conns
    for c in conns:
        c.close()
    with c0.cursor() as cur:
        for s in names:
            cur.execute(f"DROP SCHEMA {s} CASCADE")
    c0.commit()
    c0.close()


def driver_write(conn, b):
    rows = [r for part in batch_rows(b) for r in part]
    sink.write_batch(conn, b, rows, query_name="q")


def staged_write(conn, b, *, merge=True):
    staging.clear(conn)
    for i, part in enumerate(batch_rows(b)):
        staging.stage_rows(conn, b, i, part, retry=False)
    if merge:
        m = staging.merge_batch(conn, b, query_name="q")
        staging.clear(conn)
        return m
    return None


def test_same_tables_as_driver_sink(schemas):
    a, b = schemas
    for bid in (0, 1):
        driver_write(a, bid)
        m = staged_write(b, bid)
        assert m is not None and m["staged_rows"] == 15
    da, db = dump(a), dump(b)
    for k in da:
        assert da[k] == db[k], k
    assert len(db["judge_latest"]) == 3 and len(db["pair_status"]) == 3
    with b.cursor() as cur:
        cur.execute("SELECT status, blocking FROM pair_status WHERE patient_id = 'p1' ORDER BY nct_id")
        assert cur.fetchall() == [("ineligible", 0), ("possible", 1)]
        cur.execute("SELECT request_id FROM judge_latest WHERE patient_id = 'p1' AND criterion_id = 'N1:inc:1'")
        assert cur.fetchone() == ("r1b",)
        cur.execute("SELECT count(*) FROM stg_pairs")
        assert cur.fetchone() == (0,)
    b.commit()


def test_crash_before_merge_commit_then_rerun(schemas):
    _, b = schemas
    staged_write(b, 0)
    before = dump(b)
    # batch 1: staging written, then the process dies before the merge commits
    staged_write(b, 1, merge=False)
    with b.cursor() as cur:
        cur.execute("SELECT count(*) FROM stg_stats")
        assert cur.fetchone() == (2,)
    b.commit()
    assert dump(b) == before                      # nothing of batch 1 in the real tables
    assert not staging.is_merged(b, 1)
    # Spark runs batch 1 again: leftovers are cleared, staged again, merged once
    staged_write(b, 1)
    ref_conn = schemas[0]
    for bid in (0, 1):
        staged_write(ref_conn, bid)
    assert dump(b) == dump(ref_conn)


def test_crash_after_merge_commit_is_skipped(schemas):
    a, b = schemas
    for bid in (0, 1):
        staged_write(a, bid)
        staged_write(b, bid)
    # Spark's checkpoint was not committed: batch 1 runs again; the sink sees it merged and writes nothing
    assert staging.is_merged(b, 1)
    staging.note_rerun(b, 1)
    # even a merge attempt does nothing (batch id recorded in the same transaction as the rows)
    staging.clear(b)
    for i, part in enumerate(batch_rows(1)):
        staging.stage_rows(b, 1, i, part, retry=False)
    assert staging.merge_batch(b, 1) is None
    staging.clear(b)
    assert dump(a) == dump(b)
    with b.cursor() as cur:
        cur.execute("SELECT skipped_reruns FROM sink_batches WHERE batch_id = 1")
        assert cur.fetchone() == (1,)
    b.commit()


def test_retried_task_replaces_its_rows(schemas):
    a, b = schemas
    staged_write(a, 0)
    staging.clear(b)
    parts = batch_rows(0)
    staging.stage_rows(b, 0, 0, parts[0], retry=False)
    staging.stage_rows(b, 0, 0, parts[0], retry=True)   # a second attempt of task 0
    staging.stage_rows(b, 0, 1, parts[1], retry=True)
    assert staging.merge_batch(b, 0, query_name="q") is not None
    assert dump(a) == dump(b)


def test_small_chunks_same_tables(schemas):
    a, b = schemas
    for bid in (0, 1):
        staged_write(a, bid)
        staging.clear(b)
        for i, part in enumerate(batch_rows(bid)):
            staging.stage_rows(b, bid, i, part, retry=False, chunk_rows=2)  # many COPYs per table
        assert staging.merge_batch(b, bid, query_name="q") is not None
        staging.clear(b)
    assert dump(a) == dump(b)


def test_drop_and_rebuild_indexes(schemas):
    _, b = schemas
    staging.drop_secondary_indexes(b)
    with b.cursor() as cur:
        cur.execute("SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema() AND indexname = ANY(%s)",
                    (list(staging.SECONDARY_INDEXES),))
        assert cur.fetchone() == (0,)
    b.commit()
    schema = f"test_stg_{PID}_b"
    with psycopg.connect(pg_dsn()) as c:
        apply(c, schema)
    with b.cursor() as cur:
        cur.execute("SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema() AND indexname = ANY(%s)",
                    (list(staging.SECONDARY_INDEXES),))
        assert cur.fetchone() == (len(staging.SECONDARY_INDEXES),)
    b.commit()
