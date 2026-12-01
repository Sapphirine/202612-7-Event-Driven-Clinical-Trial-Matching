"""The consumer against PostgreSQL (``store.PgStore``): same results as the in-memory store, a re-run batch
id writes nothing. Throw-away schema; skipped without a database."""

from __future__ import annotations

import json
import os

import pytest

psycopg = pytest.importorskip("psycopg")

from ctm.stream.config import pg_dsn  # noqa: E402
from ctm.trialupd import store  # noqa: E402
from ctm.trialupd.consumer import Consumer  # noqa: E402
from ctm.trialupd.match import TrialEvaluator  # noqa: E402

from .conftest import AS_OF, CODE_SETS, TEXTS, WINDOW, message, study  # noqa: E402

SCHEMA = f"test_trialupd_{os.getpid()}"


@pytest.fixture
def conn():
    try:
        c = store.connect(pg_dsn(), SCHEMA, connect_timeout=3)
    except Exception:  # noqa: BLE001
        pytest.skip("no PostgreSQL")
    yield c
    c.rollback()
    with c.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
    c.commit()
    c.close()


def _rows(msgs, start=0):
    return [{"value": json.dumps(m), "partition": 0, "offset": start + i, "kafka_ts": 1_700_000_000_000}
            for i, m in enumerate(msgs)]


def _run(db, resolver, states):
    def evaluate(bundles):
        ev = TrialEvaluator(bundles, CODE_SETS, AS_OF, WINDOW)
        return [r for st in states for r in ev.evaluate(st)]

    c = Consumer(resolver, evaluate, db, as_of=AS_OF, log=lambda *_: None)
    seq = [[message(study())], [message(study(exc=[TEXTS["exc2"], TEXTS["new"]]))],
           [message(study("NCT00000002", conditions=["Hypertension"]))],
           [message(study(exc=[TEXTS["exc2"], TEXTS["new"]]))]]
    off = 0
    out = []
    for b, msgs in enumerate(seq):
        out.append(c.process(b, _rows(msgs, off)))
        off += len(msgs)
    out.append(c.process(3, _rows(seq[-1], off)))   # same batch id again
    return out


def test_pg_store_equals_memory_store(conn, resolver, states):
    pg = store.PgStore(conn)
    mem = store.MemoryStore()
    res_pg = _run(pg, resolver, states)
    _run(mem, resolver, states)
    assert res_pg[-1]["skipped"] and res_pg[3]["info"]["outcomes"] == {"unchanged": 1}
    with conn.cursor() as cur:
        cur.execute("SELECT patient_id, nct_id, version, status, blocking, failed, pending, to_confirm, unconverted,"
                    " batch_id FROM pair_status")
        got = {(r[0], r[1]): r[2:] for r in cur.fetchall()}
        cur.execute("SELECT batch_id, nct_id, patient_id, change FROM pair_changes")
        changes = sorted(cur.fetchall())
        cur.execute("SELECT count(*) FROM tu_batches")
        assert cur.fetchone()[0] == 4
        cur.execute("SELECT outcome, count(*) FROM update_log GROUP BY 1")
        assert dict(cur.fetchall()) == {"same_as_base": 1, "changed": 1, "new": 1, "unchanged": 1}
    want = {k: (v["version"], v["status"], v["blocking"], v["failed"], v["pending"], v["to_confirm"],
                v["unconverted"], v["batch_id"]) for k, v in mem.pairs.items()}
    assert got == want
    assert changes == sorted((b, n, p, c["change"]) for (b, n, p), c in mem.changes.items())
