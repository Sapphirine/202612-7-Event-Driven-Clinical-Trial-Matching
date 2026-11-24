"""Counted == executed on real producer output (skips when data/processed is missing).

The full proof on 300 patients is in data/processed/replay/<run>/metrics.json
(``baseline_verification``), written by ``jobs/06_local_replay.py --verify-baselines 300``.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from ctm.replay.partition import ReplayConfig
from ctm.replay.rulesets import load_ruleset
from ctm.replay.source import load_patients, sample_patients
from ctm.replay.verify import compare

from .conftest import RULES, TRIALS

REPO = Path(__file__).resolve().parents[2]
EVENTS = REPO / "data" / "processed" / "events"
PATIENTS = REPO / "data" / "processed" / "patients"


@pytest.mark.skipif(not (EVENTS / "_MANIFEST.json").is_file() or not PATIENTS.is_dir(),
                    reason="data/processed not built")
def test_counted_equals_executed_on_real_patients():
    cfg = ReplayConfig(events_dir=str(EVENTS), rules=str(RULES), trials=str(TRIALS),
                       manifest=str(EVENTS / "_MANIFEST.json"), consistency_fraction=0.0,
                       record_status_changes=False)
    rs = load_ruleset(cfg.rules, cfg.trials, cfg.manifest)
    pts = sample_patients(load_patients(PATIENTS), 15, seed=11)
    v = compare(cfg, rs, pts)
    assert v["events"] > 3000
    assert v["identical"], v["table"]
