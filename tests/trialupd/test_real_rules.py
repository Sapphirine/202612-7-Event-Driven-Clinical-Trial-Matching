"""On the real rule set (skipped when the files are absent): a criterion taken from the conversion cache is
the same record as the one in the base rule set, so reusing a conversion never changes a rule."""

from __future__ import annotations

from pathlib import Path

import pytest

from ctm.trialupd.resolve import ConversionCache, assemble_record, criterion_key, load_jsonl

ROOT = Path(__file__).resolve().parents[2]
RULES = ROOT / "data/processed/rules/full_a/criteria_rules.jsonl"
CONVERTED = ROOT / "data/processed/rules/full_a/converted.jsonl"

pytestmark = pytest.mark.skipif(not (RULES.is_file() and CONVERTED.is_file()), reason="rule set not present")


def test_cache_reproduces_every_base_record():
    cache = ConversionCache.load(CONVERTED)
    n = 0
    for rec in load_jsonl(RULES):
        h = rec["meta"]["text_hash"]
        conv = cache.get(h)
        assert conv is not None, rec["criterion_id"]
        row = {"criterion_id": rec["criterion_id"], "nct_id": rec["nct_id"], "polarity": rec["polarity"],
               "text": rec["text"], "text_hash": h}
        got = assemble_record(row, conv)
        assert criterion_key(got) == criterion_key(rec), rec["criterion_id"]
        n += 1
    assert n > 20_000
