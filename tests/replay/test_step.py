"""The pure per-patient step (JSON blob in, JSON blob out) equals the long-running replay."""

from __future__ import annotations

import json
from collections import Counter

import pytest

from ctm.replay.partition import Partition
from ctm.replay.rulesets import load_ruleset
from ctm.replay.source import iter_bursts, iter_events, load_patients
from ctm.replay.step import StepContext, new_patient, next_wakeup, patient_step
from ctm.state import to_epoch


@pytest.mark.parametrize("gate,lazy,untrack", [("window", False, False), ("now", False, True), ("now", True, True)])
def test_blob_by_blob_equals_partition(make_cfg, dataset, gate, lazy, untrack):
    cfg = make_cfg(gate=gate, record_status_changes=True, consistency_fraction=0.0, lazy_text=lazy,
                   untrack_at_death=untrack)
    rs = load_ruleset(cfg.rules, cfg.trials, cfg.manifest)
    patients = load_patients(dataset / "patients")
    part = Partition(cfg, rs, patients)
    part.run()
    expected = Counter((r[0], r[2], r[3], r[4], r[5], r[6], r[7]) for r in part.rows)
    if lazy:
        assert part.eng_b.counters.judge_calls_avoided > 0

    w0, w1 = to_epoch(cfg.window_start), to_epoch(cfg.window_end)
    ctx = StepContext.from_ruleset(rs, gate, (w0, w1), lazy_text=lazy, untrack_at_death=untrack)
    history: dict[str, list] = {p["patient_id"]: [] for p in patients}
    for _, rows in iter_events(cfg.events_dir, "history"):
        for r in rows:
            history[r["patient_id"]].append(r)
    blobs, got = {}, Counter()
    for p in patients:
        blob, ch = new_patient(ctx, p, history[p["patient_id"]], w0)
        blobs[p["patient_id"]] = json.dumps(blob)
        got.update((c.patient_id, c.nct_id, c.ts, c.old_status, c.new_status, c.old_blocking, c.new_blocking)
                   for c in ch)
    for _, rows in iter_events(cfg.events_dir, "replay"):
        for ts, pid, evs in iter_bursts(rows):
            blob, ch = patient_step(ctx, json.loads(blobs[pid]), evs)
            blobs[pid] = json.dumps(blob)
            got.update((c.patient_id, c.nct_id, c.ts, c.old_status, c.new_status, c.old_blocking, c.new_blocking)
                       for c in ch)
    for pid in sorted(blobs):
        blob = json.loads(blobs[pid])
        wake = next_wakeup(blob)
        assert wake is None or wake > blob["clock"]
        blob, ch = patient_step(ctx, blob, None, until=w1)
        got.update((c.patient_id, c.nct_id, c.ts, c.old_status, c.new_status, c.old_blocking, c.new_blocking)
                   for c in ch)
        mine = part.eng_b.export_patient(pid)
        assert blob["engine"]["tracked"] == mine["tracked"], pid
        assert {k: v["status"] for k, v in blob["engine"]["results"].items()} == \
            {k: v["status"] for k, v in mine["results"].items()}, pid
        assert blob["engine"]["trials"] == mine["trials"], pid
        assert blob["engine"]["timers"] == mine["timers"], pid
        assert blob["engine"].get("stale") == mine.get("stale"), pid
    assert got == expected
    assert sum(expected.values()) > 50
