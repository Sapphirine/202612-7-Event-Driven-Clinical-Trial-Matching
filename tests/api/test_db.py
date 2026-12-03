"""The API against the real PostgreSQL snapshot (schema ``web_dev`` by default).

Skipped cleanly when PostgreSQL is not reachable or the schema has no stream tables.
Set ``CTM_WEB_TEST_SCHEMA`` to test another schema (read-only either way).
"""

from __future__ import annotations

import os
import re
import time

import pytest

psycopg = pytest.importorskip("psycopg")

from ctm.api.settings import Settings, load_env, pg_dsn  # noqa: E402

SCHEMA = os.getenv("CTM_WEB_TEST_SCHEMA", "web_dev")


def _reachable() -> str | None:
    load_env()
    try:
        with psycopg.connect(pg_dsn(), connect_timeout=2) as c:
            n = c.execute("SELECT count(*) FROM information_schema.tables WHERE table_schema = %s "
                          "AND table_name IN ('pair_status','status_changes','batch_metrics','patients','trials',"
                          "'criteria','judge_requests')", (SCHEMA,)).fetchone()[0]
            return None if n == 7 else f"schema {SCHEMA} has no stream tables (run scripts/web_snapshot.py)"
    except Exception as e:  # noqa: BLE001
        return f"PostgreSQL not reachable ({type(e).__name__})"


_why = _reachable()
pytestmark = pytest.mark.skipif(_why is not None, reason=_why or "")


@pytest.fixture(scope="module")
def client():
    from fastapi.testclient import TestClient

    from ctm.api.app import create_app

    app = create_app(Settings(schema=SCHEMA, events_schema=os.getenv("CTM_WEB_TEST_EVENTS_SCHEMA", "web_dev")))
    with TestClient(app) as c:     # runs the lifespan (loads the reference files)
        yield c


def _get(client, url):
    t0 = time.perf_counter()
    r = client.get(url)
    assert r.status_code == 200, (url, r.text[:300])
    return r.json(), (time.perf_counter() - t0) * 1000


def test_dashboard(client):
    d, _ = _get(client, "/api/dashboard")
    p = d["pairs"]
    assert p["pairs"] == p["ruled_out"] + p["candidates"]
    assert sum(p["candidates_by_items_left"].values()) == p["candidates"]
    assert d["judge"]["requests"] >= 0 and d["events_processed"] >= 0
    for c in d["feed"]:
        assert c["to"] == "Ruled out" or c["to"].startswith("Candidate — ")
        assert c["change"] != "reasons_changed"      # the feed hides ruled-out -> ruled-out rows
    assert not re.search(r'"[^"]*\beligible[^"]*"\s*[,}]', str(d["feed"]))
    m = d["last_month"]
    if m:   # the initial state is not a change of the last month (it would show as tens of thousands of new candidates)
        assert "initial load" not in m["by_trigger"]
        with psycopg.connect(pg_dsn()) as c:
            n = c.execute(
                f"SELECT count(*) FROM {SCHEMA}.status_changes WHERE ts >= %s AND trigger IS DISTINCT FROM 'initial_load' "
                f"AND batch_id >= (SELECT coalesce(min(batch_id), -1) FROM {SCHEMA}.batch_metrics WHERE sim_ts_max >= %s)",
                (m["from"], m["from"])).fetchone()[0]
        assert m["changes"] == n


def test_patient_flow(client):
    lst, _ = _get(client, "/api/patients")
    if not lst["patients"]:
        pytest.skip("no featured patient in this run")
    pid = lst["patients"][0]["patient_id"]
    d, _ = _get(client, f"/api/patients/{pid}")
    assert d["patient"]["patient_id"] == pid
    assert d["counts"]["candidates"] == len(d["candidates"])
    for p in d["candidates"]:
        assert p["state"] == "candidate" and p["label"].startswith(f"Candidate — {p['pending']} item")
    for p in d["ruled_out"]:
        assert p["label"] == "Ruled out"
        assert p["failed_ids"] or p["deceased"]
    # the details of a pair come separately
    for p in d["candidates"][:3] + d["ruled_out"][:3]:
        x, _ = _get(client, f"/api/patients/{pid}/pairs/{p['nct_id']}")
        assert x["nct_id"] == p["nct_id"] and x["label"] == p["label"] and x["pending"] == p["pending"]
        if x["state"] == "candidate":
            assert sum(len(g["items"]) for g in x["pending_groups"]) == x["pending"]
        else:
            assert x["failed"] or x["deceased"]
    assert client.get(f"/api/patients/{pid}/pairs/NCT99999999").status_code == 404
    ev, _ = _get(client, f"/api/patients/{pid}/events?limit=20")
    if ev["available"]:
        assert len(ev["events"]) <= 20
        ts = [e["ts"] for e in ev["events"]]
        assert ts == sorted(ts, reverse=True)
    s, _ = _get(client, f"/api/patients/{pid}/event_summary")
    assert "available" in s
    q, _ = _get(client, f"/api/patients?q={pid[:4]}")
    assert any(x["patient_id"] == pid for x in q["patients"])
    assert client.get("/api/patients/ffffffff-0000-0000-0000-000000000000").status_code == 404


def test_trial_flow(client):
    t, _ = _get(client, "/api/trials")
    nct = t["trials"][0]["nct_id"]
    d, _ = _get(client, f"/api/trials/{nct}")
    assert d["trial"]["nct_id"] == nct
    pend = [c["pending"] for c in d["candidates"]]
    assert pend == sorted(pend)                       # fewest items left first
    assert d["criteria"] and all(c["status_label"] for c in d["criteria"])
    if d["monthly"]:
        last = d["monthly"][-1]
        assert last["candidates"] == d["counts"]["candidates"]
    assert client.get("/api/trials/NCT99999999").status_code == 404


def test_registry(client):
    d, _ = _get(client, "/api/registry")
    assert "registry" in d and "population" in d


def test_read_only(client):
    store = client.app.state.store
    with store.pool.connection() as conn:
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            conn.execute(f"CREATE TABLE {SCHEMA}.should_not_exist (x int)")


def test_answers_and_stub_flags(client):
    m, _ = _get(client, "/api/meta")
    d, _ = _get(client, "/api/dashboard")
    j = d["judge"]
    if j.get("answered") is None:
        pytest.skip("this schema has no answers")
    assert j["answered"] == j["applied"] + j["stale"] or j["source"] != "batch_metrics"
    assert m["answers"]["all_stub"] == j["all_stub"]
    if m["answers"]["any_stub"]:
        for c in d["feed"]:
            if c["event"] and c["event"]["kind"] == "answer" and c["event"]["stub"] is not None:
                assert c["event"]["stub"] is True
