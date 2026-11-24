"""Smoke test on real producer output: data/processed/events_sample.jsonl.

Feeds the replay sample written by jobs/04_build_patient_events.py through both
engines with hand-written rules that use real Synthea codes (see
data/synthea/scale_5000/vocab/). Skips cleanly when the file is missing.
Set CTM_EVENTS_SAMPLE to point at another JSONL file in the same format.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from ctm.match import MET, IncrementalEngine, RecheckAllEngine
from ctm.rules import parse_criteria
from ctm.rules.keys import EVENT_KINDS

REPO = Path(__file__).resolve().parents[2]
SAMPLE = Path(os.environ.get("CTM_EVENTS_SAMPLE", REPO / "data" / "processed" / "events_sample.jsonl"))
MAX_EVENTS = int(os.environ.get("CTM_SMOKE_MAX_EVENTS", "20000"))

CONTRACT_FIELDS = {"event_id", "patient_id", "ts", "kind", "system", "code", "display",
                   "value_num", "value_text", "unit", "encounter_id", "phase"}

T2D = ["SNOMED:44054006", "SNOMED:90781000119102", "SNOMED:157141000119108", "SNOMED:368581000119106"]
EGFR_UNITS = ["mL/min/{1.73_m2}", "mL/min"]

RULES = [
    # Type 2 diabetes trial
    {"criterion_id": "NCT90000001:inc:1", "text": "Type 2 diabetes", "status": "rule",
     "expr": {"type": "condition", "concept": "Type 2 diabetes", "codes": T2D}},
    {"criterion_id": "NCT90000001:inc:2", "text": "HbA1c 7-10% in the past 6 months", "status": "rule",
     "expr": {"type": "lab", "concept": "HbA1c", "codes": ["LOINC:4548-4"], "min": 7, "max": 10, "unit": "%",
              "lookback_days": 180}},
    {"criterion_id": "NCT90000001:inc:3", "text": "Age 18-75", "status": "rule",
     "expr": {"type": "age", "min": 18, "max": 75}},
    {"criterion_id": "NCT90000001:exc:1", "text": "Insulin therapy", "status": "rule",
     "expr": {"type": "medication", "concept": "Insulin", "codes": ["RXNORM:106892", "RXNORM:311034"]}},
    {"criterion_id": "NCT90000001:exc:2", "text": "eGFR < 30", "status": "rule",
     "expr": {"type": "not", "item": {"type": "lab", "concept": "eGFR", "codes": ["LOINC:33914-3"], "min": 30,
                                      "unit": EGFR_UNITS, "lookback_days": 365}}},
    # Hypertension trial
    {"criterion_id": "NCT90000002:inc:1", "text": "Essential hypertension", "status": "rule",
     "expr": {"type": "condition", "concept": "Hypertension", "codes": ["SNOMED:59621000"]}},
    {"criterion_id": "NCT90000002:inc:2", "text": "Systolic BP <= 160 mmHg at the last visit", "status": "rule",
     "expr": {"type": "lab", "concept": "Systolic BP", "codes": ["LOINC:8480-6"], "max": 160, "unit": "mm[Hg]",
              "lookback_days": 365}},
    {"criterion_id": "NCT90000002:exc:1", "text": "Dialysis in the past 90 days", "status": "rule",
     "expr": {"type": "procedure", "concept": "Dialysis", "codes": ["SNOMED:265764009"], "lookback_days": 90}},
    {"criterion_id": "NCT90000002:exc:2", "text": "Current daily smoker", "status": "rule",
     "expr": {"type": "lab", "concept": "Smoking status", "codes": ["LOINC:72166-2"],
              "text_in": ["Smokes tobacco daily (finding)"]}},
    {"criterion_id": "NCT90000002:exc:3", "text": "Serious illness per investigator", "status": "text",
     "text_depends_on": ["cond:*"]},
    {"criterion_id": "NCT90000002:exc:4", "text": "ECOG performance status > 1", "status": "unobservable"},
    # CKD trial
    {"criterion_id": "NCT90000003:inc:1", "text": "eGFR 15-59", "status": "rule",
     "expr": {"type": "lab", "concept": "eGFR", "codes": ["LOINC:33914-3"], "min": 15, "max": 59,
              "unit": EGFR_UNITS, "lookback_days": 365}},
    {"criterion_id": "NCT90000003:exc:1", "text": "On metformin for at least 90 days", "status": "rule",
     "expr": {"type": "medication", "concept": "Metformin", "codes": ["RXNORM:860975"], "min_duration_days": 90}},
]


def load_events():
    if not SAMPLE.is_file():
        pytest.skip(f"{SAMPLE} not found (written by jobs/04_build_patient_events.py)")
    out = []
    with SAMPLE.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                out.append(json.loads(line))
            if len(out) >= MAX_EVENTS:
                break
    if not out:
        pytest.skip(f"{SAMPLE} is empty")
    return out


def test_sample_follows_the_contract():
    events = load_events()
    for e in events:
        assert CONTRACT_FIELDS <= set(e), set(CONTRACT_FIELDS - set(e))
        assert e["kind"] in EVENT_KINDS
        assert isinstance(e["ts"], str) and e["ts"].endswith("Z") and len(e["ts"]) == 20
        assert e["phase"] in ("history", "replay")
        if e["kind"] != "death":
            assert e["system"] and e["system"] == e["system"].upper() and e["code"]


def test_real_events_through_both_engines():
    events = load_events()
    crits = parse_criteria(RULES)
    inc, rca = IncrementalEngine(crits), RecheckAllEngine(crits)
    batch = 500
    for eng in (inc, rca):
        for i in range(0, len(events), batch):
            eng.process_batch(events[i:i + batch])
        eng.advance_time(eng.clock)
        assert eng.full_recompute().diff(eng.snapshot()) == []
    assert inc.snapshot() == rca.snapshot()
    ci, cr = inc.counters, rca.counters
    assert ci.events_received == cr.events_received == len(events)
    assert ci.criterion_evaluations < cr.criterion_evaluations
    assert ci.judge_calls < cr.judge_calls
    met = {cid for res in inc.results.values() for cid, r in res.items() if r.status == MET}
    assert met & {"NCT90000002:inc:2", "NCT90000001:inc:2", "NCT90000003:inc:1"}, "no lab criterion was ever met"
