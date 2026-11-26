"""Pure parts of scripts/data_archive.py (no network, no ssh, no tar)."""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

_SPEC = importlib.util.spec_from_file_location(
    "data_archive", Path(__file__).resolve().parents[1] / "scripts" / "data_archive.py")
da = importlib.util.module_from_spec(_SPEC)
sys.modules["data_archive"] = da  # dataclasses look the module up while the class is built
_SPEC.loader.exec_module(da)

H1, H2 = "a" * 64, "b" * 64


def test_parse_manifest_accepts_text_and_binary_markers():
    text = f"{H1}  full_base/csv/a b.csv\n{H2} *full_base/csv/c.csv\r\n\n"
    assert da.parse_manifest(text) == {"full_base/csv/a b.csv": H1, "full_base/csv/c.csv": H2}


def test_parse_manifest_rejects_garbage_and_duplicates():
    with pytest.raises(ValueError):
        da.parse_manifest("not-a-hash  x\n")
    with pytest.raises(ValueError):
        da.parse_manifest(f"{H1}  x\n{H2}  x\n")


def test_format_then_parse_round_trips():
    entries = {"z.csv": H1, "a/b.csv": H2}
    text = da.format_manifest(entries)
    assert text.splitlines()[0].endswith("a/b.csv")
    assert da.parse_manifest(text) == entries


def test_compare_manifests():
    assert da.compare_manifests({"a": H1}, {"a": H1}) == []
    probs = da.compare_manifests({"a": H1, "b": H1}, {"a": H2, "c": H1})
    assert "missing: b" in probs and "extra: c" in probs and "sha256 differs: a" in probs
    assert da.compare_manifests({}, {})  # nothing to verify is not a pass


def test_item_table_is_consistent():
    assert "ctgov_zip" in da.ITEMS
    for name, item in da.ITEMS.items():
        assert name == item.name
        assert item.base.startswith("data/") and not item.rel.startswith("/")
        assert not item.base.startswith("data/processed")
        assert item.remote_path("/r/") == f"/r/{item.base}/{item.rel}"


def test_resolve_remote_env_then_file(tmp_path):
    cfg = tmp_path / "remote.json"
    assert da.resolve_remote({"CTM_ARCHIVE_HOST": "h", "CTM_ARCHIVE_DIR": "/x"}, cfg) == ("h", "/x")
    cfg.write_text(json.dumps({"host": "fh", "dir": "/fd"}), encoding="utf-8")
    assert da.resolve_remote({}, cfg) == ("fh", "/fd")
    with pytest.raises(SystemExit):
        da.resolve_remote({}, tmp_path / "missing.json")
    with pytest.raises(SystemExit):
        da.resolve_remote({"CTM_ARCHIVE_HOST": "h", "CTM_ARCHIVE_DIR": "relative"}, tmp_path / "missing.json")
