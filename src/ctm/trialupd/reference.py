"""The correctness reference: trial versions evaluated from scratch on the host.

Independent of the consumer's path (Spark snapshot, gate view, ``track``): patient
states are rebuilt from the event Parquet files with pyarrow, every patient is
added to a fresh ``IncrementalEngine`` whose candidate gate is the gate of the
stream (mode ``now``) at ``as_of`` (as ``IncrementalEngine.add_trial`` admits a new
trial), and every tracked pair is recomputed with ``full_recompute`` and, criterion
by criterion, with ``evaluate_criterion`` + ``trial_status``. Both must agree.

Patients are processed in chunks so that only one chunk's states are in memory.
"""

from __future__ import annotations

from typing import Any, Iterable, Iterator, Mapping

from ctm.match import IncrementalEngine, evaluate_criterion, trial_status
from ctm.match.trial import PENDING, criterion_outcome
from ctm.replay.gate import CandidateGate
from ctm.replay.rulesets import trial_meta
from ctm.rules import parse_criteria
from ctm.state import PatientState
from ctm.state.timeutil import to_epoch

from .resolve import is_unconverted


def states_at(patients: list[Mapping[str, Any]], events_dir: str, as_of) -> dict[str, PatientState]:
    """States of these patients at ``as_of`` (events of both phases up to then, none after death)."""
    from ctm.replay.source import iter_events

    t = to_epoch(as_of)
    states = {str(p["patient_id"]): PatientState(p) for p in patients}
    ids = list(states)
    for phase in ("history", "replay"):
        for _, rows in iter_events(events_dir, phase, ids):
            for e in rows:
                if e["ts"] > t:
                    continue
                st = states[e["patient_id"]]
                d = st.death_ts
                if d is not None and e["ts"] > d:
                    continue
                st.apply(e)
    return states


def evaluate_from_scratch(bundles: list[Mapping[str, Any]], states: Iterable[PatientState],
                          code_sets: Mapping[str, frozenset[str]], as_of, window: tuple[Any, Any]
                          ) -> Iterator[dict]:
    """Pair rows (same fields as the consumer's) of bundles with distinct trial ids."""
    t = to_epoch(as_of)
    w = (to_epoch(window[0]), to_epoch(window[1]))
    crits = []
    metas = {}
    unconv = {}
    for b in bundles:
        crits += parse_criteria(b["criteria"])
        metas[b["nct_id"]] = trial_meta({**b["trial"], "nct_id": b["nct_id"]}, code_sets)
        unconv[b["nct_id"]] = {c["criterion_id"] for c in b["criteria"] if is_unconverted(c)}
    if len(metas) != len(bundles):
        raise ValueError("bundles must have distinct trial ids")
    by_trial: dict[str, list] = {}
    for c in crits:
        by_trial.setdefault(c.nct_id, []).append(c)
    hashes = {b["nct_id"]: b["hash"] for b in bundles}
    gate = CandidateGate(metas, "now", w)
    for st in states:
        eng = IncrementalEngine(crits, gate=lambda s, nct: gate.admits(s, nct, t), ignore_after_death=True,
                                untrack_at_death=True)
        eng.add_patient(st, as_of=t)
        pid = st.patient_id
        snap = eng.full_recompute(as_of=t, patients=[pid])
        for nct in sorted(eng.tracked[pid]):
            res = [(c, evaluate_criterion(c, st, t)) for c in by_trial[nct]]
            ts = trial_status([(c, r.status, r) for c, r in res], st.death_ts is not None and st.death_ts <= t)
            if snap.trials[(pid, nct)] != (ts.status, ts.blocking):
                raise AssertionError(f"full_recompute and evaluate_criterion disagree on {pid} {nct}")
            n_unconv = sum(1 for c, r in res if c.criterion_id in unconv[nct]
                           and criterion_outcome(c, r.status) == PENDING)
            yield {"patient_id": pid, "nct_id": nct, "version": hashes[nct], "cohort": st.record.get("cohort"),
                   "status": ts.status, "blocking": ts.blocking, "failed": ts.failed, "pending": ts.pending,
                   "to_confirm": ts.to_confirm, "opaque_pending": ts.opaque_pending, "unconverted": n_unconv}


def reference_pairs(bundles: list[Mapping[str, Any]], patients: list[Mapping[str, Any]], events_dir: str,
                    code_sets, as_of, window, chunk: int = 2000, log=print) -> Iterator[dict]:
    patients = sorted(patients, key=lambda p: p["patient_id"])
    for i in range(0, len(patients), chunk):
        part = patients[i:i + chunk]
        states = states_at(part, events_dir, as_of)
        log(f"[reference] patients {i + 1}-{i + len(part)} of {len(patients)}: states built")
        yield from evaluate_from_scratch(bundles, states.values(), code_sets, as_of, window)
        del states
