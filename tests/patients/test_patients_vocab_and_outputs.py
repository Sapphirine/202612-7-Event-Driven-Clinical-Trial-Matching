"""Vocabulary finishing (pure pandas) + contract checks on the written output (skipped if absent)."""
import json
import re
from pathlib import Path

import pandas as pd
import pytest

from ctm.patients import codes as C
from ctm.patients.vocab import VOCAB_COLUMNS, finish_vocab

PROCESSED = Path(__file__).resolve().parents[2] / "data" / "processed"


def _base_rows():
    rows = [
        ("cond", "SNOMED", "44054006", "Diabetes mellitus type 2 (disorder)", 10, 12, 2010, 2026),
        ("cond", "SNOMED", "160903007", "Full-time employment (finding)", 50, 70, 2016, 2026),
        ("cond", "ICD10", "Z13.84", "Encounter for screening for dental disorders", 2, 2, 2020, 2021),
        ("lab", "LOINC", "4548-4", "Hemoglobin A1c", 9, 40, 2016, 2026),
        ("med", "RXNORM", "860975", "24 HR Metformin hydrochloride 500 MG Extended Release Oral Tablet", 5, 5,
         2017, 2026),
        ("proc", "SNOMED", "430193006", "Medication reconciliation (procedure)", 30, 90, 2016, 2026),
        ("enc", "SNOMED", "185349003", "Encounter for check up", 40, 300, 2016, 2026),
    ]
    df = pd.DataFrame(rows, columns=["kind_group", "system", "code", "display", "n_patients", "n_events",
                                     "first_year", "last_year"])
    for c in ("value_type", "n_numeric", "n_text", "unit", "p1", "p50", "p99"):
        df[c] = None
    df.loc[df.kind_group == "lab", ["value_type", "n_numeric", "n_text", "unit", "p1", "p50", "p99"]] = \
        ["numeric", 40, 0, "%", 4.5, 5.8, 9.9]
    return df


def test_finish_vocab_columns_and_helpers():
    v = finish_vocab(_base_rows())
    assert list(v.columns) == VOCAB_COLUMNS
    assert list(v.kind_group.unique()) == ["cond", "lab", "med", "proc", "enc"]
    cond = v[v.kind_group == "cond"].set_index("code")
    assert bool(cond.loc["44054006", "is_disorder"]) is True
    assert bool(cond.loc["160903007", "is_disorder"]) is False
    assert bool(cond.loc["Z13.84", "is_disorder"]) is False
    assert cond.loc["44054006", "focus"] == ["type2_diabetes"]
    assert cond.loc["160903007", "semantic_tag"] == "finding"
    med = v[v.kind_group == "med"].iloc[0]
    assert med.ingredients == ["metformin"] and med.ingredient_parse == "ok"
    assert pd.isna(v[v.kind_group == "lab"].iloc[0]["is_disorder"])


# ----------------------------------------------------------------------------- written output
needs_output = pytest.mark.skipif(not (PROCESSED / "events").exists(), reason="data/processed not built")


@needs_output
def test_events_schema_and_layout():
    import pyarrow.dataset as ds
    d = ds.dataset(PROCESSED / "events", format="parquet", partitioning="hive")
    names = set(d.schema.names)
    assert set(C.EVENT_COLUMNS) <= names
    one = sorted((PROCESSED / "events" / "phase=replay").glob("ym=*/*.parquet"))[0]
    import pyarrow.parquet as pq
    t = pq.read_table(one)
    assert str(t.schema.field("ts").type) == "timestamp[us, tz=UTC]"
    assert str(t.schema.field("value_num").type) == "double"


@needs_output
def test_sample_jsonl_format():
    lines = (PROCESSED / "events_sample.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2000
    prev = None
    for ln in lines:
        r = json.loads(ln)
        assert list(r) == list(C.EVENT_COLUMNS)
        assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", r["ts"])
        assert r["phase"] == "replay" and r["ts"] >= C.HISTORY_CUTOFF
        assert r["kind"] in C.KINDS
        key = (r["ts"], r["patient_id"], r["event_id"])
        assert prev is None or prev < key
        prev = key


@needs_output
def test_manifest_checks_passed():
    m = json.loads((PROCESSED / "events" / "_MANIFEST.json").read_text(encoding="utf-8"))
    assert m["checks"]["columns"]["orphan_patients"] == 0
    assert m["checks"]["columns"]["events"] == m["checks"]["columns"]["distinct_event_ids"]
    for k, v in m["checks"]["counts"].items():
        assert v["events"] + v["dropped_at_end"] == v["source_rows"], k
