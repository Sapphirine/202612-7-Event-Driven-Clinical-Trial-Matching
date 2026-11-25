"""Sink SQL generation and row shaping (no database)."""

from __future__ import annotations

import json
from datetime import datetime, timezone

from ctm.store import apply, sink


def test_schema_statements_parse():
    stmts = apply.statements(apply.SCHEMA_FILE.read_text(encoding="utf-8"))
    tables = [s.split()[5] for s in stmts if s.startswith("CREATE TABLE")]
    assert set(tables) >= {"trials", "criteria", "patients", "pair_status", "status_changes", "judge_requests",
                           "batch_metrics", "schema_version"}
    assert all("IF NOT EXISTS" in s for s in stmts)


def test_schema_name_checked():
    assert apply.check_name("stream_perf") == "stream_perf"
    for bad in ("Stream", "a;drop", "1x", ""):
        try:
            apply.check_name(bad)
        except ValueError:
            continue
        raise AssertionError(bad)


def test_columns_exist_in_schema():
    sql = apply.SCHEMA_FILE.read_text(encoding="utf-8")
    for table, cols in (("status_changes", sink.CHANGE_COLS), ("judge_requests", sink.JUDGE_COLS),
                        ("pair_status", sink.PAIR_COLS), ("batch_metrics", sink.METRIC_COLS)):
        body = sql.split(f"CREATE TABLE IF NOT EXISTS {table} (")[1].split(");")[0]
        names = {ln.split()[0] for ln in body.splitlines() if ln.strip() and not ln.strip().startswith(("--", "PRIMARY"))}
        assert set(cols) <= names, (table, set(cols) - names)


def test_sql_generation():
    assert sink.copy_sql("t", ["a", "b"]) == "COPY t (a, b) FROM STDIN"
    assert sink.delete_batch_sql("status_changes") == "DELETE FROM status_changes WHERE batch_id = %s"
    up = sink.pair_upsert_sql()
    assert up.startswith("INSERT INTO pair_status (patient_id, nct_id,")
    assert "ON CONFLICT (patient_id, nct_id) DO UPDATE SET" in up
    assert "WHERE pair_status.batch_id <= EXCLUDED.batch_id" in up
    assert "last_change_ts = COALESCE(EXCLUDED.last_change_ts, pair_status.last_change_ts)" in up
    assert "patient_id = EXCLUDED" not in up
    m = sink.metrics_upsert_sql(["batch_id", "x", "y"])
    assert m == ("INSERT INTO batch_metrics (batch_id, x, y) VALUES (%s, %s, %s) "
                 "ON CONFLICT (batch_id) DO UPDATE SET x = EXCLUDED.x, y = EXCLUDED.y, "
                 "attempts = batch_metrics.attempts + 1, replaced_rows = batch_metrics.replaced_rows + %s")


def test_quantiles():
    assert sink.quantiles([]) == (None, None, None)
    assert sink.quantiles([5]) == (5, 5, 5)
    v = list(range(1, 101))
    assert sink.quantiles(v) == (50, 95, 100)
    assert sink.quantiles(list(reversed(v))) == (50, 95, 100)


def test_latency_histogram_and_quantiles():
    h = sink.latency_hist([5, 99, 100, 149, 1234, 98765])
    assert h == {"5": 1, "99": 1, "100": 1, "140": 1, "1200": 1, "98000": 1}
    merged = {}
    for part in (sink.latency_hist(list(range(1, 51))), sink.latency_hist(list(range(51, 101)))):
        for k, n in part.items():
            merged[k] = merged.get(k, 0) + n
    q = sink.hist_quantiles(merged)
    assert q["n"] == 100 and q["p50"] == 50 and q["p95"] == 95 and q["max"] == 100
    assert sink.hist_quantiles({}) == {"n": 0, "max": None}


def test_split_rows_keeps_newest_pair_row_and_sums_counters():
    rows = [
        {"kind": "pair", "patient_id": "p", "nct_id": "N", "src": "t", "seq": 0, "payload": json.dumps({"status": "b"})},
        {"kind": "pair", "patient_id": "p", "nct_id": "N", "src": "i", "seq": 9, "payload": json.dumps({"status": "a"})},
        {"kind": "change", "patient_id": "p", "src": "i", "seq": 0},
        {"kind": "judge", "patient_id": "p", "src": "i", "seq": 1},
        {"kind": "stat", "patient_id": "p", "src": "i", "seq": 10, "ts": 100,
         "payload": json.dumps({"c": {"events_in": 3}, "kts": [1, 2]})},
        {"kind": "stat", "patient_id": "q", "src": "t", "seq": 0, "ts": 200,
         "payload": json.dumps({"c": {"events_in": 1, "timer_calls": 1}, "kts": [3]})},
    ]
    changes, judges, pairs, c, kts, sim_max = sink.split_rows(rows)
    assert len(changes) == 1 and len(judges) == 1
    assert len(pairs) == 1 and json.loads(pairs[0]["payload"])["status"] == "b"  # timer call came after input
    assert c == {"events_in": 4, "timer_calls": 1}
    assert kts == [1, 2, 3] and sim_max == 200


def test_tuples():
    r = {"patient_id": "p", "src": "i", "seq": 3, "cohort": "base", "nct_id": "N", "ts": 0, "from_status": None,
         "to_status": "possible", "from_blocking": None, "to_blocking": 2.0, "to_confirm": float("nan"),
         "trigger": "event", "criteria": None, "event_id": "e", "event_kind": "observation", "event_code": "L:1"}
    t = sink.change_tuple(7, r)
    assert t[0] == 7 and t[6] == datetime(1970, 1, 1, tzinfo=timezone.utc)
    assert t[10] == 2 and t[11] is None and t[13] == ""
    p = {"patient_id": "p", "nct_id": "N", "cohort": "base", "ts": 86400,
         "payload": json.dumps({"status": "ineligible", "blocking": 1, "tracked": False, "deceased": True,
                                "breakdown": {"text": 1}, "last_change_ts": 60})}
    pt = sink.pair_tuple(7, p)
    assert pt[3] == "ineligible" and pt[10] is False and pt[11] == '{"text":1}' and pt[-1] == 7
    assert pt[-3] == datetime(1970, 1, 2, tzinfo=timezone.utc) and pt[-2].second == 0 and pt[-2].minute == 1
