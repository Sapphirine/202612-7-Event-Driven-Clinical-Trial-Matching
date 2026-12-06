"""Live demo routes (ctm.api.demo): the demo-controls flag, scenarios, sending a record, trace assembly,
GET /api/pipeline. No database, Kafka or stream: a store without a pool and fakes."""

from __future__ import annotations

import json
import time

import pytest
from fastapi.testclient import TestClient

from ctm.api.app import create_app
from ctm.api.demo import assemble_trace, consequence
from ctm.api.settings import Settings
from ctm.stream.scenarios import Scenario


class NoDbStore:
    """A store without a database: the pipeline then reports what it cannot read as null."""

    def health(self):
        return {"db": False}


def client(tmp_path, **kw) -> TestClient:
    s = Settings(demo_dir=tmp_path, **kw)
    return TestClient(create_app(s, store=NoDbStore(), web_dir=tmp_path))


def scenario(**kw) -> Scenario:
    base = dict(id="rule_out-abc123", kind="rule_out", title="Rule-out: new diagnosis for patient p1",
                description="Sends a new diagnosis ...", patient_id="p1", nct_id="NCT1",
                record={"kind": "condition_onset", "system": "SNOMED", "code": "1", "display": "x", "value_num": None,
                        "value_text": None, "unit": None},
                expect={"kind": "rule_out", "nct_id": "NCT1", "from_status": "possible", "to_status": "ineligible"},
                found_at=1500000000)
    base.update(kw)
    return Scenario(**base)


def test_demo_routes_do_not_exist_without_the_flag(tmp_path):
    c = client(tmp_path)
    assert c.get("/api/demo/scenarios").status_code == 404
    assert c.post("/api/demo/events", json={"scenario_id": "x"}).status_code == 404
    assert c.get("/api/trace/demo-0123").status_code == 404
    routes = c.get("/api/capabilities").json()["routes"]
    assert "/api/pipeline" in routes and not any(r.startswith(("/api/demo", "/api/trace")) for r in routes)
    # no route of the service writes when the flag is off
    app = c.app
    assert all(m in ("GET", "HEAD") for r in app.routes for m in (getattr(r, "methods", None) or {"GET"}))


def test_pipeline_is_always_there_and_says_what_it_cannot_read(tmp_path):
    p = client(tmp_path).get("/api/pipeline")
    assert p.status_code == 200
    d = p.json()
    assert d["mode"] == "stored" and d["kafka"] is None and d["stream"] is None
    assert d["judge"]["mode"] == "off" and d["judge"]["spent_usd"] == 0.0


def test_pipeline_reports_the_judge_worker(tmp_path):
    (tmp_path / "judge_status.json").write_text(json.dumps(
        {"wall": time.time(), "mode": "stub", "model": "stub-live-v1", "pending": 12, "spent_usd": 0.0,
         "stopped": False, "max_usd": 0.5, "model_calls": 3}))
    j = client(tmp_path).get("/api/pipeline").json()["judge"]
    assert (j["mode"], j["model"], j["pending"], j["running"]) == ("stub", "stub-live-v1", 12, True)
    # stopped at a cap: still shown, with the reason
    (tmp_path / "judge_status.json").write_text(json.dumps(
        {"wall": time.time() - 3600, "mode": "live", "model": "claude-haiku-5-5", "spent_usd": 0.4991, "stopped": True,
         "stop_reason": "max_usd: ..."}))
    j = client(tmp_path).get("/api/pipeline").json()["judge"]
    assert j["mode"] == "live" and j["spent_usd"] == 0.4991 and j["running"] is False and "max_usd" in j["stop_reason"]
    assert j["stopped_at"].endswith("Z") and j["model"] == "claude-haiku-5-5"
    # spent keeps six decimals
    (tmp_path / "judge_status.json").write_text(json.dumps(
        {"wall": time.time() - 60, "mode": "live", "model": "claude-haiku-5-5", "spent_usd": 0.0044127,
         "stopped": True, "stopped_at": "2026-12-04T20:30:00.123+00:00"}))
    j = client(tmp_path).get("/api/pipeline").json()["judge"]
    assert j["spent_usd"] == 0.004413 and j["stopped_at"] == "2026-12-04T20:30:00.123Z"
    # a worker that died without saying so: the last run is still described, not running
    (tmp_path / "judge_status.json").write_text(json.dumps({"wall": time.time() - 3600, "mode": "stub",
                                                            "model": "stub-live-v1", "stopped": False}))
    j = client(tmp_path).get("/api/pipeline").json()["judge"]
    assert (j["mode"], j["model"], j["running"]) == ("stub", "stub-live-v1", False)
    assert j["stopped_at"].endswith("Z") and j["stop_reason"] == "the worker stopped answering"
    # no worker ever started: off
    (tmp_path / "judge_status.json").unlink()
    j = client(tmp_path).get("/api/pipeline").json()["judge"]
    assert (j["mode"], j["running"], j["stopped_at"]) == ("off", False, None)


def test_pipeline_tells_the_demo_reserve_from_a_stopped_worker_and_shows_errors(tmp_path):
    (tmp_path / "judge_status.json").write_text(json.dumps(
        {"wall": time.time(), "mode": "live", "model": "claude-haiku-5-5", "spent_usd": 0.05, "stopped": False,
         "phase": "demo_only", "background_done": True, "demo_reserve_requests": 40, "demo_reserve_usd": 0.05,
         "errors": 3, "last_error": {"class": "OverloadedError", "message": "HTTP 529: Overloaded", "kind": "transient",
                                     "demo": False, "at": "2026-12-11T15:00:00.000+00:00", "extra": "dropped"}}))
    j = client(tmp_path).get("/api/pipeline").json()["judge"]
    assert (j["running"], j["phase"], j["demo_reserve_requests"], j["errors"]) == (True, "demo_only", 40, 3)
    assert j["last_error"] == {"class": "OverloadedError", "message": "HTTP 529: Overloaded", "demo": False,
                               "at": "2026-12-11T15:00:00.000Z"}
    # the same status from a worker that is gone: stopped, whatever phase it last wrote
    (tmp_path / "judge_status.json").write_text(json.dumps(
        {"wall": time.time() - 3600, "mode": "live", "phase": "demo_only", "stopped": False}))
    j = client(tmp_path).get("/api/pipeline").json()["judge"]
    assert (j["running"], j["phase"], j["errors"], j["last_error"]) == (False, "stopped", 0, None)
    # an older status file without the new fields: answering, no errors
    (tmp_path / "judge_status.json").write_text(json.dumps({"wall": time.time(), "mode": "stub", "stopped": False}))
    j = client(tmp_path).get("/api/pipeline").json()["judge"]
    assert (j["phase"], j["errors"]) == ("answering", 0)


def test_scenarios_and_sending_one(tmp_path, monkeypatch):
    c = client(tmp_path, demo_controls=True, topic="patient-events-live")
    d = c.app.state.demo
    r = c.get("/api/demo/scenarios")                                # still being computed: "preparing"
    assert r.status_code == 202 and r.json() == [] and r.headers["Retry-After"] == "2"
    d.scenarios_info = {"status": "failed", "error": "RuntimeError: x"}
    assert c.get("/api/demo/scenarios").status_code == 503          # a real failure stays an error
    d.scenarios = [scenario()]
    d.scenarios_info = {"status": "ready"}
    got = c.get("/api/demo/scenarios").json()
    assert [s["id"] for s in got] == ["rule_out-abc123"]
    assert {"id", "title", "description", "patient_id", "nct_id"} <= set(got[0])

    class Finder:
        ok = True
        stats = {}

        def verify(self, sc, until, demo):
            return self.ok, {"checked_at_sim": "x", "probe_ms": 3.0}

    d.finder = Finder()
    (tmp_path / "producer_heartbeat.json").write_text(json.dumps({"wall": time.time(), "last_ts": 1500000000,
                                                                  "stopped": False}))
    import ctm.stream.demo_inject as di

    def fake_request(paths, pid, record, eid, timeout_s=8.0):
        return {"event_id": eid, "patient_id": pid, "ts": 1500000000, "ts_iso": "2017-07-14T02:40:00Z", "offset": 777,
                "partition": 0, "kafka_ts_ms": 1, "produced_at": "2026-12-03T10:00:00.000Z", "via": "producer"}

    monkeypatch.setattr(di, "request_injection", fake_request)
    r = c.post("/api/demo/events", json={"scenario_id": "rule_out-abc123"})
    assert r.status_code == 200, r.text
    out = r.json()
    assert out["offset"] == 777 and out["event_id"].startswith("demo-") and out["produced_at"]
    log = [json.loads(x) for x in (tmp_path / "injections.jsonl").read_text().splitlines()]
    assert log[0]["event_id"] == out["event_id"] and log[0]["expect"]["kind"] == "rule_out"
    # a model-question record: the facts hash of the promised question at the record's real second is logged
    d.scenarios.append(scenario(id="model_question-abc123", kind="model_question",
                                expect={"kind": "model_question", "nct_id": "NCT1", "criterion_id": "NCT1:inc:2",
                                        "facts_hash": "at-check"}))
    d.finder.promised_hash = lambda sc, ts, demo, eid: f"at-{ts}"
    r = c.post("/api/demo/events", json={"scenario_id": "model_question-abc123"})
    assert r.status_code == 200, r.text
    log = [json.loads(x) for x in (tmp_path / "injections.jsonl").read_text().splitlines()]
    assert log[-1]["expect"]["facts_hash"] == "at-1500000000" and log[-1]["expect"]["criterion_id"] == "NCT1:inc:2"
    d.scenarios = d.scenarios[:1]
    # unknown or malformed ids; a scenario that no longer holds
    assert c.post("/api/demo/events", json={"scenario_id": "nope"}).status_code == 404
    assert c.post("/api/demo/events", json={"scenario_id": "a b;"}).status_code == 422
    # the record stopped working: another record of the same kind for the patient is sent instead
    d.finder.ok = False
    d.candidates_of = lambda pid: {"NCT1": {"status": "possible", "blocking": 2}}
    d.finder.find_one = lambda pid, kind, db, until, demo: scenario(record={**scenario().record, "code": "2"})
    r = c.post("/api/demo/events", json={"scenario_id": "rule_out-abc123"})
    assert r.status_code == 200 and r.json()["replaced"] is True
    assert d.scenarios[0].record["code"] == "2" and d.scenarios[0].id == "rule_out-abc123"
    # ... and when there is none, the scenario is refused and leaves the list
    d.finder.find_one = lambda pid, kind, db, until, demo: None
    assert c.post("/api/demo/events", json={"scenario_id": "rule_out-abc123"}).status_code == 409
    assert d.scenarios == []
    # the trace of an event that is not a demo event is not looked up
    assert c.get("/api/trace/not-a-demo").status_code == 404
    assert c.get("/api/trace/demo-ffff").status_code == 404           # unknown demo event


def test_trace_assembly():
    inj = {"event_id": "demo-1", "scenario_id": "s", "patient_id": "p1", "nct_id": "NCT1", "offset": 10,
           "produced_at": "2026-12-03T10:00:00.000Z", "ts_iso": "2017-01-01T00:00:00Z", "topic": "t",
           "expect": {"kind": "rule_out", "nct_id": "NCT1"}}
    payload = {"at": 1796292002.5, "rules_total": 27331, "selected_index": 120, "selected_tracked": 14,
               "evaluations": 9, "step_us": 4200,
               "changes": [{"nct_id": "NCT1", "from_status": "possible", "to_status": "ineligible",
                            "from_blocking": 2, "to_blocking": 3}],
               "requests": [{"nct_id": "NCT2", "criterion_id": "NCT2:inc:1", "facts_hash": "h", "request_id": "r1"}]}
    batch = {"started_at": "2026-12-03T10:00:01.000Z", "committed_at": "2026-12-03T10:00:04.500Z", "events_applied": 600,
             "progress": {"sources": [{"startOffset": {"t": {"0": 5}}, "endOffset": {"t": {"0": 605}}}]}}
    qs = [{"nct_id": "NCT2", "criterion_id": "NCT2:inc:1", "request_id": "r1", "asked_at": "2026-12-03T10:00:06.000Z",
           "answered_at": "2026-12-03T10:00:06.100Z", "applied_at": "2026-12-03T10:00:09.500Z", "applied_batch": 8,
           "outcome": "applied", "verdict": "met", "model": "stub-live-v1", "tier": "stub"}]
    t = assemble_trace(inj, {"batch_id": 7, "payload": json.dumps(payload)}, batch, [], qs)
    assert [s["name"] for s in t["stages"]] == ["produced", "read by Spark", "evaluated", "committed", "model asked",
                                                "model answered", "answer applied"]
    assert "batch 7" in t["stages"][1]["detail"] and "offsets 5-604" in t["stages"][1]["detail"]
    assert (t["rules_checked"], t["rules_total"], t["evaluations"]) == (14, 27331, 9)
    assert t["timings"]["produced_to_committed_ms"] == 4500
    assert t["timings"]["question_asked_to_answer_applied_ms"] == [3500]
    assert t["timings"]["question_raised_to_answer_applied_ms"] == [5000]
    assert t["consequence"]["happened"] is True
    # not read yet
    t0 = assemble_trace(inj, None, None, [], [])
    assert [s["name"] for s in t0["stages"]] == ["produced", "read by Spark"] and t0["stages"][1]["at"] is None
    assert t0["consequence"]["happened"] is None and t0["timings"]["produced_to_committed_ms"] is None


def test_trace_shape_for_the_page():
    """Criteria are lists of ids everywhere, every time is ISO 8601 UTC with ``Z`` and milliseconds, and the
    numbers the page shows are plain fields."""
    import re

    inj = {"event_id": "demo-1", "scenario_id": "s", "patient_id": "p1", "nct_id": "NCT1", "offset": 10,
           "produced_at": "2026-12-03T10:00:00.123456+00:00", "ts": 1483228800, "ts_iso": "2017-01-01T00:00:00Z",
           "topic": "t",
           "expect": {"kind": "rule_out", "nct_id": "NCT1", "criteria": ["NCT1:exc:3"]}}
    payload = {"at": 1796292002.5, "rules_total": 27331, "selected_index": 120, "selected_tracked": 14,
               "evaluations": 9, "step_us": 4250,
               "changes": [{"nct_id": "NCT1", "from_status": "possible", "to_status": "ineligible",
                            "from_blocking": 2, "to_blocking": 3, "criteria": "NCT1:exc:3|NCT1:inc:1"}],
               "requests": []}
    batch = {"started_at": "2026-12-03T10:00:01+00:00", "committed_at": "2026-12-03T10:00:04.500Z",
             "events_applied": 600,
             "progress": {"sources": [{"startOffset": {"t": {"0": 5}}, "endOffset": {"t": {"0": 605}}}]}}
    t = assemble_trace(inj, {"batch_id": 7, "payload": payload}, batch, [], [])
    assert t["status_changes"][0]["criteria"] == ["NCT1:exc:3", "NCT1:inc:1"]
    assert t["status_changes"][0]["ts"] == "2017-01-01T00:00:00.000Z"          # the record's simulated second
    assert t["consequence"]["detail"]["criteria"] == ["NCT1:exc:3", "NCT1:inc:1"]
    assert t["consequence"]["promised"]["criteria"] == ["NCT1:exc:3"]
    z = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")
    assert all(z.match(s["at"]) for s in t["stages"]), [s["at"] for s in t["stages"]]
    assert t["stages"][0]["at"] == "2026-12-03T10:00:00.123Z"
    assert (t["batch_id"], t["batch_events"], t["offset_first"], t["offset_last"], t["step_ms"],
            t["rules_selected_tracked"], t["n_status_changes"], t["n_model_questions"]) == (7, 600, 5, 604, 4.2, 14, 1, 0)
    # a change read from the status_changes table (no trace payload changes) is normalised the same way
    t2 = assemble_trace(inj, {"batch_id": 7, "payload": dict(payload, changes=[])}, batch,
                        [{"nct_id": "NCT1", "to_status": "ineligible", "criteria": "NCT1:exc:3", "ts": 1483228800}], [])
    assert t2["status_changes"][0]["criteria"] == ["NCT1:exc:3"] and t2["consequence"]["detail"]["criteria"] == ["NCT1:exc:3"]
    assert t2["status_changes"][0]["ts"] == "2017-01-01T00:00:00.000Z"          # simulated time, same format


def test_trace_model_questions_carry_the_answer_and_the_promise():
    inj = {"event_id": "demo-2", "patient_id": "p1", "nct_id": "NCT2", "offset": 1, "ts": 1483228800,
           "produced_at": "2026-12-03T10:00:00.000Z", "topic": "t",
           "expect": {"kind": "model_question", "nct_id": "NCT2", "criterion_id": "NCT2:inc:1", "facts_hash": "h"}}
    qs = [{"nct_id": "NCT2", "criterion_id": "NCT2:inc:7", "request_id": "r7"},
          {"nct_id": "NCT2", "criterion_id": "NCT2:inc:1", "request_id": "r1", "verdict": "met", "confidence": 0.9,
           "evidence": "Creatinine 1.1 mg/dL on the latest panel.", "criterion_text": "Stable renal function",
           "asked_at": "2026-12-03T10:00:06+00:00", "applied_at": "2026-12-03T10:00:12.5Z"}]
    t = assemble_trace(inj, None, None, [], qs)
    a, b = t["model_questions"]
    for q in (a, b):
        assert {"verdict", "confidence", "evidence", "criterion_text", "promised"} <= set(q)
    assert (a["promised"], b["promised"]) == (False, True)
    assert (b["evidence"], b["confidence"], b["criterion_text"]) == ("Creatinine 1.1 mg/dL on the latest panel.", 0.9,
                                                                     "Stable renal function")
    assert a["evidence"] is None and b["asked_at"] == "2026-12-03T10:00:06.000Z"
    # a record of another kind promised no question
    t = assemble_trace({**inj, "expect": {"kind": "rule_out", "nct_id": "NCT2"}}, None, None, [], qs)
    assert not any(q["promised"] for q in t["model_questions"])


def test_scenario_labels_come_from_the_vocabulary():
    from ctm.stream.scenarios import named, public_record

    rec = {"kind": "condition_onset", "system": "SNOMED", "code": "129574000", "display": "129574000",
           "value_num": None, "value_text": None, "unit": None}
    names = {("condition_onset", "SNOMED", "129574000"): "Postoperative myocardial infarction (disorder)"}
    assert public_record(named(rec, names))["label"] == "Postoperative myocardial infarction"
    assert public_record(rec)["label"] is None                       # no name anywhere: the page shows the code
    assert public_record(named(dict(rec, display="Myocardial infarction"), names))["label"] == "Myocardial infarction"


def test_scenario_public_view():
    sc = scenario(record={"kind": "observation", "system": "LOINC", "code": "2160-0",
                          "display": "Creatinine (serum) or Creatinine [Mass/volume] or eGFR", "value_num": 2.5,
                          "value_text": None, "unit": "mg/dL"},
                  expect={"kind": "rule_out", "nct_id": "NCT1", "from_status": "possible", "to_status": "ineligible",
                          "from_blocking": 2, "to_blocking": 2, "criteria": ["NCT1:exc:3"]},
                  criterion_id="NCT1:exc:3", criterion_text="Serum creatinine above 2 mg/dL")
    p = sc.public()
    assert set(p) == {"id", "kind", "patient_id", "nct_id", "title", "description", "record", "expect",
                      "checked_at_sim"}
    assert p["record"] == {"type": "lab", "label": "Creatinine", "code_system": "LOINC", "code": "2160-0",
                           "value": 2.5, "unit": "mg/dL"}
    assert p["expect"] == {"from_status": "possible", "to_status": "ineligible", "from_items_left": 2,
                           "to_items_left": 2, "criterion_id": "NCT1:exc:3",
                           "criterion_text": "Serum creatinine above 2 mg/dL"}
    assert p["checked_at_sim"].endswith(".000Z")


def test_scenario_prose_uses_the_page_words():
    from ctm.stream.scenarios import _describe

    rec = {"kind": "condition_onset", "system": "SNOMED", "code": "44054006", "display": "Diabetes type 2 or T2DM",
           "value_num": None, "value_text": None, "unit": None}
    for kind, exp in [("rule_out", {"nct_id": "N", "from_status": "possible", "to_status": "ineligible"}),
                      ("fewer_items", {"nct_id": "N", "from_status": "possible", "to_status": "possible",
                                       "from_blocking": 3, "to_blocking": 2})]:
        title, desc = _describe(kind, "p1", rec, exp, "some criterion")
        text = (title + " " + desc).lower()
        assert "possible" not in text and "ineligible" not in text and "diabetes type 2 or" not in text
    assert "Candidate to Ruled out" in _describe("rule_out", "p1", rec, {"nct_id": "N", "from_status": "possible"},
                                                 None)[1]


@pytest.mark.parametrize("kind,trace,ok", [
    ("fewer_items", {"changes": [{"nct_id": "N", "to_status": "possible", "from_blocking": 3, "to_blocking": 2}]}, True),
    ("fewer_items", {"changes": [{"nct_id": "N", "to_status": "possible", "from_blocking": 3, "to_blocking": 3}]}, False),
    ("rule_out", {"changes": [{"nct_id": "M", "to_status": "ineligible"}]}, False),
    ("model_question", {"requests": [{"criterion_id": "N:inc:2"}]}, True),
    ("model_question", {"requests": [{"criterion_id": "N:inc:9"}]}, False),
])
def test_consequence(kind, trace, ok):
    exp = {"kind": kind, "nct_id": "N", "criterion_id": "N:inc:2"}
    assert consequence(exp, trace, [])["happened"] is ok
