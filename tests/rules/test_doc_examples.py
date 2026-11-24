"""Every JSON example in docs/design/rule_format.md must pass the validator."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from ctm.rules import parse_criterion, parse_expr

DOC = Path(__file__).resolve().parents[2] / "docs" / "design" / "rule_format.md"


def examples():
    if not DOC.is_file():
        return []
    blocks = re.findall(r"```json\n(.*?)```", DOC.read_text(encoding="utf-8"), flags=re.S)
    out = []
    dec = json.JSONDecoder()
    for b in blocks:  # a block may hold several objects one after another
        i = 0
        while (i := len(b) - len(b[i:].lstrip())) < len(b):
            obj, i = dec.raw_decode(b, i)
            out.append(obj)
            b, i = b[i:], 0
    return out


@pytest.mark.parametrize("obj", examples() or [pytest.param(None, marks=pytest.mark.skip("doc missing"))])
def test_doc_example_is_valid(obj):
    if "criterion_id" in obj:
        parse_criterion(obj)
    else:
        parse_expr(obj)


def test_doc_has_examples():
    if DOC.is_file():
        assert len(examples()) >= 10
