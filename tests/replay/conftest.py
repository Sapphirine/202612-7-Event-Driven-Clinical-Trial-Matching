"""Synthetic patients and events in the producer's Parquet layout, for replay tests.

The events use real codes from the hand-written rule fixture, so every kind of
criterion (time windows, minimum durations, ages, text, unobservable) gets
exercised: visits are bursts (several events with one timestamp), diagnoses
start and resolve, drugs start and stop, some patients die (with records
after death), some die before the replay window, and some are diagnosed only
during the replay (so the candidate gate opens mid-replay).
"""

from __future__ import annotations

import json
import random
from datetime import date
from pathlib import Path

import pytest

from ctm.replay.partition import ReplayConfig
from ctm.replay.source import write_events_dataset
from ctm.state import DAY, to_epoch

FIXTURES = Path(__file__).parent / "fixtures"
RULES = FIXTURES / "handwritten_rules.jsonl"
TRIALS = FIXTURES / "handwritten_trials.json"

CODE_SETS = {
    "type2_diabetes": [["SNOMED", "44054006"], ["SNOMED", "127013003"], ["SNOMED", "90781000119102"]],
    "hypertension": [["SNOMED", "59621000"]],
    "ckd": [["SNOMED", "431855005"], ["SNOMED", "431856006"], ["SNOMED", "433144002"],
            ["SNOMED", "431857002"], ["SNOMED", "46177005"]],
    "asthma": [["SNOMED", "233678006"], ["SNOMED", "195967001"]],
    "copd": [["SNOMED", "87433001"], ["SNOMED", "185086009"]],
}

W0 = to_epoch("2016-11-01")
W1 = to_epoch("2026-11-01")


def make_events(n: int, seed: int) -> tuple[list[dict], list[dict]]:
    rng = random.Random(seed)
    patients, events = [], []
    for i in range(n):
        pid = f"p{i:03d}"
        birth = date(rng.randint(1935, 2008), rng.randint(1, 12), rng.randint(1, 28))
        patients.append({"patient_id": pid, "birth_date": birth, "death_date": None,
                         "sex": rng.choice("MF"), "race": "white", "ethnicity": "nonhispanic",
                         "cohort": "enriched" if i % 4 == 3 else "base"})
        k = 0

        def ev(kind, ts, system=None, code=None, **kw):
            nonlocal k
            k += 1
            events.append({"event_id": f"{pid}-{k:05d}", "patient_id": pid, "ts": ts, "kind": kind,
                           "system": system, "code": code, "display": f"{system}:{code}" if code else "Death",
                           "value_num": kw.get("value_num"), "value_text": kw.get("value_text"),
                           "unit": kw.get("unit"), "encounter_id": None})

        start = to_epoch("2010-01-01") + rng.randint(0, 2000) * DAY
        # some patients die before the window, some during, most survive
        fate = rng.random()
        death = None
        if fate < 0.1:
            death = to_epoch("2015-06-01") + rng.randint(0, 400) * DAY
        elif fate < 0.3:
            death = W0 + rng.randint(200, 3400) * DAY
        t = start
        diseases = rng.sample(sorted(CODE_SETS), k=rng.randint(0, 3))
        onset_at = {d: start + rng.randint(0, 4500) * DAY for d in diseases}
        onset_done: dict[str, list] = {}
        meds_on: dict[str, int] = {}
        while t < W1 and (death is None or t < death):
            t += rng.randint(20, 200) * DAY + rng.randint(0, 86399)
            if t >= W1 or (death is not None and t >= death):
                break
            ev("encounter", t, "SNOMED", "185349003")
            ev("observation", t, "LOINC", "8480-6", value_num=float(rng.randint(100, 190)), unit="mm[Hg]")
            if rng.random() < 0.5:
                ev("observation", t, "LOINC", "4548-4", value_num=round(rng.uniform(5, 11), 1), unit="%")
            if rng.random() < 0.3:
                ev("observation", t, "LOINC", "33914-3", value_num=round(rng.uniform(10, 90), 1),
                   unit="mL/min/{1.73_m2}")
            if rng.random() < 0.2:
                ev("observation", t, "LOINC", "72166-2",
                   value_text=rng.choice(["Never smoked tobacco (finding)", "Ex-smoker (finding)",
                                          "Smokes tobacco daily (finding)"]))
            if rng.random() < 0.15:
                ev("observation", t, "LOINC", "39156-5", value_num=round(rng.uniform(18, 45), 1), unit="kg/m2")
            if rng.random() < 0.1:
                ev("procedure", t, "SNOMED", rng.choice(["265764009", "127783003"]))
            for d in diseases:
                if d not in onset_done and t >= onset_at[d]:
                    sys_, code = rng.choice(CODE_SETS[d])
                    ev("condition_onset", t, sys_, code)
                    onset_done[d] = [sys_, code]
                elif d in onset_done and rng.random() < 0.03:
                    ev("condition_resolved", t + 1, *onset_done[d])
                    del onset_done[d]
                    diseases = [x for x in diseases if x != d]
                    break
            for med in ("860975", "106892", "314076", "896209", "245314", "312617"):
                if med in meds_on and rng.random() < 0.25:
                    ev("medication_stop", t + 1, "RXNORM", med)
                    del meds_on[med]
                elif med not in meds_on and rng.random() < 0.08:
                    ev("medication_start", t, "RXNORM", med)
                    meds_on[med] = t
            if rng.random() < 0.05:
                ev("condition_onset", t, "SNOMED", rng.choice(["22298006", "230690007", "88805009"]))
            if rng.random() < 0.05:
                ev("observation", t, "LOINC", "82810-3", value_text="Pregnant")
        if death is not None:
            ev("death", death)
            ev("encounter", death + 7 * DAY, "SNOMED", "308646001")
            ev("observation", death + 7 * DAY, "LOINC", "69453-9", value_text="Cause of death")
    return patients, events


def write_dataset(root: Path, n: int = 16, seed: int = 7) -> Path:
    patients, events = make_events(n, seed)
    write_events_dataset(root, patients, events)
    manifest = {"focus_code_sets": {k: [[s, c, "x", 1] for s, c in v] for k, v in CODE_SETS.items()}}
    (root / "events" / "_MANIFEST.json").write_text(json.dumps(manifest), encoding="utf-8")
    return root


@pytest.fixture(scope="session")
def dataset(tmp_path_factory) -> Path:
    return write_dataset(tmp_path_factory.mktemp("replay_ds"), n=16, seed=7)


@pytest.fixture
def make_cfg(dataset):
    def mk(**kw) -> ReplayConfig:
        base = dict(events_dir=str(dataset / "events"), rules=str(RULES), trials=str(TRIALS),
                    manifest=str(dataset / "events" / "_MANIFEST.json"), checkpoint_months=6,
                    consistency_fraction=1.0, record_status_changes=False)
        base.update(kw)
        return ReplayConfig(**base)
    return mk
