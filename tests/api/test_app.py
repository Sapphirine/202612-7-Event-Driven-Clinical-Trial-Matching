"""Routes, pages and error handling of the web app, with a fake store (no database)."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from ctm.api.app import NOTICE, create_app
from ctm.api.db import DatabaseUnavailable
from ctm.api.queries import NotFound, Store
from ctm.api.settings import Settings


class FakeStore:
    calls: list

    def __init__(self, down=False):
        self.down = down
        self.calls = []

    def _hit(self, name, *a):
        self.calls.append((name, a))
        if self.down:
            raise DatabaseUnavailable("PostgreSQL is not reachable")

    def health(self):
        self._hit("health")
        return {"db": True}

    def meta(self):
        self._hit("meta")
        return {"schema": "web_dev", "answers": {"models": ["stub-v1"], "any_stub": True, "all_stub": True}}

    def dashboard(self):
        self._hit("dashboard")
        return {"clock": "2026-10-31T00:00:00Z", "pairs": {"candidates": 1}}

    def patients(self, q, limit):
        self._hit("patients", q, limit)
        return {"patients": []}

    def patient(self, pid):
        self._hit("patient", pid)
        if pid == "missing":
            raise NotFound(pid)
        return {"patient": {"patient_id": pid}}

    def patient_pair(self, pid, nct):
        self._hit("pair", pid, nct)
        return {"nct_id": nct}

    def patient_events(self, *a):
        self._hit("events", *a)
        return {"events": []}

    def patient_event_summary(self, pid):
        self._hit("summary", pid)
        return {"available": False}

    def trials(self):
        self._hit("trials")
        return {"trials": []}

    def trial(self, nct, limit):
        self._hit("trial", nct, limit)
        return {"trial": {"nct_id": nct}}

    def registry(self):
        self._hit("registry")
        return {"registry": {}}


@pytest.fixture
def client():
    store = FakeStore()
    c = TestClient(create_app(Settings(), store=store))
    c.store = store
    return c


def test_pages_are_served(client):
    for path, title in (("/", "Live - Trial matching"), ("/patient", "Patients - Trial matching"),
                        ("/query", "Trials - Trial matching"), ("/how", "How it works - Trial matching")):
        r = client.get(path)
        assert r.status_code == 200 and title in r.text
    assert client.get("/static/common.js").status_code == 200
    assert client.get("/static/app.css").headers["cache-control"] == "no-cache"


def test_api_routes_and_notice(client):
    r = client.get("/api/dashboard")
    assert r.status_code == 200
    assert r.json()["notice"] == NOTICE
    assert r.headers["cache-control"] == "no-store"
    assert "app;dur=" in r.headers["server-timing"]
    assert client.get("/api/patients?q=ab").json() == {"patients": []}
    assert client.get("/api/patients/abc-123").json()["patient"]["patient_id"] == "abc-123"
    assert client.get("/api/patients/abc-123/events?phase=all&limit=5").status_code == 200
    assert client.get("/api/patients/abc-123/event_summary").status_code == 200
    assert client.get("/api/patients/abc-123/pairs/NCT00000001").json() == {"nct_id": "NCT00000001"}
    assert client.get("/api/patients/abc-123/pairs/DROP").status_code == 404
    assert client.get("/api/trials").status_code == 200
    assert client.get("/api/trials/NCT00000001").json()["trial"]["nct_id"] == "NCT00000001"
    assert client.get("/api/registry").status_code == 200
    assert client.get("/api/meta").json()["answers"]["all_stub"] is True
    assert ("events", ("abc-123", "all", None, None, 5, False)) in client.store.calls


def test_bad_input_is_rejected(client):
    assert client.get("/api/patients/missing").status_code == 404
    assert client.get("/api/patients/a%27%3Bdrop").status_code == 404
    assert client.get("/api/trials/DROP").status_code == 404
    assert client.get("/api/patients/abc/events?phase=bogus").status_code == 422
    assert client.get("/api/patients?limit=100000").status_code == 422


def test_database_down_gives_503():
    c = TestClient(create_app(Settings(), store=FakeStore(down=True)))
    r = c.get("/api/dashboard")
    assert r.status_code == 503
    assert "not reachable" in r.json()["detail"]
    assert c.get("/").status_code == 200   # pages still load and show the error themselves


def test_version_cache():
    s = Store(pool=None, settings=Settings(), ref=None)
    made = []

    def make():
        made.append(1)
        return len(made)

    assert s._cached("x", (1, 5), make) == 1
    assert s._cached("x", (1, 5), make) == 1      # same newest batch: no recomputation
    assert s._cached("x", (2, 6), make) == 2      # a new batch arrived
    assert len(made) == 2
