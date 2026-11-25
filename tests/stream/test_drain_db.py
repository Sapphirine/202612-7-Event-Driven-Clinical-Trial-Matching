"""Batch-drain selection and dry run against PostgreSQL (a throw-away schema; skipped without a database).

Items left = pair_status.blocking (all kinds), round 1 of the round mode = distinct tasks, and the
with-facts / zero-facts split once the fact views are known."""

from __future__ import annotations

import os

import pytest

psycopg = pytest.importorskip("psycopg")

from ctm.store import sink  # noqa: E402
from ctm.store.apply import apply  # noqa: E402
from ctm.stream.config import pg_dsn  # noqa: E402
from ctm.stream.drain import BatchDrain  # noqa: E402

SCHEMA = f"test_drain_{os.getpid()}"


@pytest.fixture(scope="module")
def conn():
    try:
        c0 = psycopg.connect(pg_dsn(), connect_timeout=3)
    except Exception:  # noqa: BLE001
        pytest.skip("no PostgreSQL")
    apply(c0, SCHEMA, reset=True)
    c = sink.connect(pg_dsn(), SCHEMA)
    pairs = [  # patient, trial, status, blocking (all kinds), to_confirm (human + unobservable only)
        ("p1", "N1", "possible", 1, 0),
        ("p1", "N2", "possible", 4, 3),
        ("p2", "N1", "possible", 2, 0),
        ("p2", "N3", "ineligible", 1, 0),
    ]
    latest = [  # patient, criterion, trial, hash, kind
        ("p1", "N1:inc:1", "N1", "h1", "inclusion"),
        ("p1", "N2:inc:1", "N2", "h2", "inclusion"),
        ("p1", "N2:exc:1", "N2", "h3", "exclusion"),
        ("p2", "N1:inc:1", "N1", "hE", "inclusion"),
        ("p2", "N1:exc:2", "N1", "h5", "exclusion"),
        ("p2", "N3:inc:1", "N3", "h6", "inclusion"),   # ruled-out pair: never selected
    ]
    with c.cursor() as cur:
        for p, n, st, b, tc in pairs:
            cur.execute("INSERT INTO pair_status (patient_id, nct_id, status, blocking, to_confirm, tracked, batch_id) "
                        "VALUES (%s, %s, %s, %s, %s, true, 0)", (p, n, st, b, tc))
        for i, (p, cid, n, h, k) in enumerate(latest):
            cur.execute("INSERT INTO judge_latest (patient_id, criterion_id, nct_id, facts_hash, request_id, "
                        "criterion_kind, ts, trigger, batch_id, src, seq) VALUES (%s, %s, %s, %s, %s, %s, "
                        "to_timestamp(1700000000), 'event', 0, 'i', %s)", (p, cid, n, h, f"r{i}", k, i))
    c.commit()
    yield c
    c.close()
    with c0.cursor() as cur:
        cur.execute(f"DROP SCHEMA {SCHEMA} CASCADE")
    c0.commit()
    c0.close()


def drain(conn, **kw):
    return BatchDrain(conn, None, "t", lambda r: [], **kw)


def test_items_left_is_blocking_all_kinds(conn):
    rows = drain(conn, max_to_confirm=2).select()
    # p1/N1 (blocking 1) and p2/N1 (blocking 2) qualify; p1/N2 has blocking 4 although its to_confirm is 3
    assert {(r[0], r[2]) for r in rows} == {("p1", "N1"), ("p2", "N1")}
    assert all(r[7] <= 2 for r in rows)
    rows = drain(conn, max_to_confirm=0).select()
    assert rows == []  # to_confirm would have taken p1/N1 and p2/N1 (to_confirm 0)
    # priority order: fewest items left first
    rows = drain(conn).select()
    assert [r[7] for r in rows] == sorted(r[7] for r in rows)
    out = drain(conn).dry_run()
    assert out["by_items_left"] == {"1": 1, "2": 2, "3+": 2}
    assert out["requests_to_send"] == 5 and out["paid_requests"] is None
    assert out["facts"].startswith("unknown until views are fetched")


def test_round1_counts_distinct_tasks_and_honours_first(conn):
    d = drain(conn)
    g = d.dry_run(one_per_pair=True, first="given")
    assert g["pairs"] == 3 and g["requests_to_send"] == 3
    rows = d.select()
    chosen = {(r[0], r[2]): r[1] for r in BatchDrain.round1(rows, "given")}
    assert chosen[("p1", "N2")] == "N2:inc:1" and chosen[("p2", "N1")] == "N1:inc:1"
    # with the fact counts known, likely-rule-out puts the exclusion with facts first
    with conn.cursor() as cur:
        for cid, h, n in (("N1:inc:1", "h1", 3), ("N2:inc:1", "h2", 2), ("N2:exc:1", "h3", 5),
                          ("N1:inc:1", "hE", 0), ("N1:exc:2", "h5", 1)):
            cur.execute("INSERT INTO judge_tasks (criterion_id, facts_hash, n_facts, view_status) "
                        "VALUES (%s, %s, %s, 'current')", (cid, h, n))
    conn.commit()
    rows = d.select()
    lr = {(r[0], r[2]): r[1] for r in BatchDrain.round1(rows, "likely-rule-out")}
    assert lr[("p1", "N2")] == "N2:exc:1" and lr[("p2", "N1")] == "N1:exc:2"
    out = d.dry_run(one_per_pair=True, first="likely-rule-out")
    assert out["requests_to_send"] == 3 and out["paid_requests"] == 3 and "round1_order_note" not in out
    # everything at once: the split is known now; one zero-facts task is not paid
    out = d.dry_run()
    assert out["facts"]["with_facts"] == 4 and out["facts"]["zero_facts"] == 1 and out["paid_requests"] == 4


def test_two_pairs_sharing_a_task_count_once(conn):
    with conn.cursor() as cur:
        cur.execute("INSERT INTO pair_status (patient_id, nct_id, status, blocking, to_confirm, tracked, batch_id) "
                    "VALUES ('p3', 'N1', 'possible', 1, 0, true, 0)")
        cur.execute("INSERT INTO judge_latest (patient_id, criterion_id, nct_id, facts_hash, request_id, "
                    "criterion_kind, ts, trigger, batch_id, src, seq) VALUES ('p3', 'N1:inc:1', 'N1', 'hE', 'r9', "
                    "'inclusion', to_timestamp(1700000000), 'event', 0, 'i', 9)")
    conn.commit()
    out = drain(conn).dry_run(one_per_pair=True, first="given")
    assert out["pairs"] == 4 and out["requests_to_send"] == 3  # p2/N1 and p3/N1 both pick (N1:inc:1, hE)
