"""ctm.replay.step with the new engine options: the JSON blob round-trips the cascade
bookkeeping (stale text criteria) and untrack_at_death, and stepping blob by blob equals
a long-running engine per patient (the blob's clock is per patient)."""

from __future__ import annotations

import json
import random
from collections import Counter
from itertools import groupby

import pytest

from ctm.match import DependencyIndex, IncrementalEngine
from ctm.replay.gate import CandidateGate
from ctm.replay.rulesets import TrialMeta
from ctm.replay.step import StepContext, new_patient, next_wakeup, patient_step
from ctm.state import DAY, to_epoch

from .test_equivalence import START, hash_judge, rand_patients, rand_stream, text_heavy_rules


class JudgingContext(StepContext):
    """StepContext whose engines use the deterministic fake judge."""

    def engine(self) -> IncrementalEngine:
        e = super().engine()
        e.judge = hash_judge
        return e


def _key(c):
    return (c.patient_id, c.nct_id, c.ts, c.old_status, c.new_status, c.old_blocking, c.new_blocking)


@pytest.mark.parametrize("lazy,drop", [(True, False), (True, True), (False, True)])
def test_blob_steps_equal_long_running_engines(lazy, drop):
    rnd = random.Random(41)
    crits = text_heavy_rules(rnd)
    patients = rand_patients(rnd, 12)
    stream = rand_stream(rnd, patients, 1500)
    stream.sort(key=lambda e: (e["patient_id"], to_epoch(e["ts"]), e["event_id"]))
    end = max(to_epoch(e["ts"]) for e in stream) + 400 * DAY
    trials = {nct: TrialMeta(nct) for nct in {c.nct_id for c in crits}}
    index = DependencyIndex(crits)
    ctx = JudgingContext(index, CandidateGate(trials, "none", (START, end)),
                         lazy_text=lazy, untrack_at_death=drop)

    got, want = [], []
    blobs, refs = {}, {}
    for p in patients:
        blob, ch = new_patient(ctx, p, [], START)
        blobs[p["patient_id"]] = json.dumps(blob)
        got += ch
        ref = IncrementalEngine(index, judge=hash_judge, ignore_after_death=True,
                                lazy_text=lazy, untrack_at_death=drop)
        want += ref.add_patient(p, as_of=START)
        refs[p["patient_id"]] = ref
    for (pid, ts), burst in groupby(stream, key=lambda e: (e["patient_id"], to_epoch(e["ts"]))):
        burst = list(burst)
        blob, ch = patient_step(ctx, json.loads(blobs[pid]), burst)
        blobs[pid] = json.dumps(blob)
        got += ch
        ref = refs[pid]
        d = ref.states[pid].death_ts
        applied = [e for e in burst if d is None or ts <= d]
        if applied:  # like patient_step: a burst entirely after death does nothing
            want += ref.process_burst(applied)
    for pid in sorted(blobs):
        blob, ch = patient_step(ctx, json.loads(blobs[pid]), None, until=end)
        blobs[pid] = json.dumps(blob)
        got += ch
        want += refs[pid].advance_time(end)
    assert Counter(map(_key, got)) == Counter(map(_key, want))
    stale_seen = dropped_seen = False
    for pid, raw in blobs.items():
        blob = json.loads(raw)
        mine = refs[pid].export_patient(pid)
        assert blob["engine"]["tracked"] == mine["tracked"]
        assert blob["engine"]["trials"] == mine["trials"]
        assert blob["engine"].get("stale", []) == mine.get("stale", [])
        assert blob["engine"]["timers"] == mine["timers"]
        assert {k: v["status"] for k, v in blob["engine"]["results"].items()} == \
            {k: v["status"] for k, v in mine["results"].items()}
        wake = next_wakeup(blob)
        assert wake is None or wake > blob["clock"]
        stale_seen |= bool(blob["engine"].get("stale"))
        dropped_seen |= refs[pid].states[pid].death_ts is not None and not blob["engine"]["tracked"]
    assert stale_seen == lazy
    assert dropped_seen == drop
