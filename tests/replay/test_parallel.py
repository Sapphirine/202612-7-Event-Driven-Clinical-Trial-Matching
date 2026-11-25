"""Splitting patients over partitions / processes does not change any result."""

from __future__ import annotations

import json

import pyarrow.parquet as pq

from ctm.replay.rulesets import load_ruleset
from ctm.replay.runner import (build_metrics, merge, patient_weights, run_and_merge, run_partitions,
                               split_balanced, split_patients, write_outputs)
from ctm.replay.source import load_patients

VOLATILE = ("wall_time_s", "throughput", "partitions", "config", "files")


def run(make_cfg, patients, tmp, workers, parts, balance=False, streaming=False):
    cfg = make_cfg(out_dir=str(tmp), record_status_changes=True, consistency_fraction=0.5)
    rs = load_ruleset(cfg.rules, cfg.trials, cfg.manifest)
    if streaming:  # merge each partition as it arrives (what the job does)
        m = run_and_merge(cfg, patients, workers=workers, parts=parts, balance=balance)
    else:
        m = merge(run_partitions(cfg, patients, workers=workers, parts=parts, balance=balance))
    met = build_metrics(m, rs, cfg, run_name="x", n_patients=len(patients), workers=workers, wall_s=1.0)
    write_outputs(tmp, m, met, rs, cfg)
    met = json.loads((tmp / "metrics.json").read_text(encoding="utf-8"))
    for k in VOLATILE:
        met.pop(k, None)
    met["engines"]["ours_event"].pop("patients_added", None)
    rows = sorted((tuple(r.values()) for r in pq.read_table(tmp / "status_changes.parquet").to_pylist()),
                  key=lambda r: tuple("" if v is None else str(v) for v in r))
    ts = (tmp / "timeseries_monthly.csv").read_text(encoding="utf-8")
    sc = (tmp / "trial_status_counts_monthly.csv").read_text(encoding="utf-8")
    keys = (tmp / "trigger_by_key.csv").read_text(encoding="utf-8")
    return met, rows, ts, sc, keys


def test_split_is_deterministic_and_complete(dataset):
    patients = load_patients(dataset / "patients")
    parts = split_patients(patients, 3)
    assert sorted(p["patient_id"] for ch in parts for p in ch) == sorted(p["patient_id"] for p in patients)
    assert parts == split_patients(list(reversed(patients)), 3)


def test_one_process_equals_many(make_cfg, dataset, tmp_path):
    patients = load_patients(dataset / "patients")
    single = run(make_cfg, patients, tmp_path / "single", workers=1, parts=1)
    split = run(make_cfg, patients, tmp_path / "split", workers=1, parts=5)
    procs = run(make_cfg, patients, tmp_path / "procs", workers=2, parts=4)
    bal = run(make_cfg, patients, tmp_path / "bal", workers=2, parts=3, balance=True, streaming=True)
    assert single[1], "status-change table is empty"
    for other in (split, procs, bal):
        assert other[0] == single[0]
        assert other[1] == single[1]
        assert other[2:] == single[2:]


def test_balanced_split_is_complete_and_heaviest_first(dataset):
    patients = load_patients(dataset / "patients")
    w = patient_weights(dataset / "events")
    assert sum(w.values()) > 0
    parts = split_balanced(patients, 4, w)
    assert sorted(p["patient_id"] for ch in parts for p in ch) == sorted(p["patient_id"] for p in patients)
    loads = [sum(w.get(p["patient_id"], 0) + 1 for p in ch) for ch in parts]
    assert loads == sorted(loads, reverse=True)
    assert parts == split_balanced(list(reversed(patients)), 4, w)
