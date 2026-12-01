"""Pure parts of scripts/demo_bundle.py: manifest, checksums, verification, safety checks, commands, filtering.

No database, no docker: the export/import commands themselves are run by hand on the machines involved.
"""

from __future__ import annotations

import importlib.util
import io
import json
import sys
from pathlib import Path

import pytest

_SPEC = importlib.util.spec_from_file_location(
    "demo_bundle", Path(__file__).resolve().parents[1] / "scripts" / "demo_bundle.py")
db = importlib.util.module_from_spec(_SPEC)
sys.modules["demo_bundle"] = db
_SPEC.loader.exec_module(db)


def _bundle(tmp_path: Path) -> tuple[Path, dict]:
    b = tmp_path / "b"
    (b / "db").mkdir(parents=True)
    (b / "files" / "data" / "x").mkdir(parents=True)
    (b / "db" / "s.dump").write_bytes(b"PGDMP" + bytes(range(256)) * 10)
    (b / "files" / "data" / "x" / "a.json").write_text('{"a": 1}\n', encoding="utf-8")
    db_meta = [{"name": "s", "file": "db/s.dump", "schema": "s", "tables": [], "whole_schema": True,
                "row_counts": {"s.t": 3}}]
    m = db.build_manifest(b, ["db/s.dump", "files/data/x/a.json", "db/s.dump"], db_meta, {"live": {"sample": 2}})
    db.write_manifest(b, m)
    return b, m


def test_manifest_lists_each_file_once_with_size_and_sha256(tmp_path):
    b, m = _bundle(tmp_path)
    assert [f["path"] for f in m["files"]] == ["db/s.dump", "files/data/x/a.json"]
    import hashlib
    dump = (b / "db" / "s.dump").read_bytes()
    assert m["files"][0] == {"path": "db/s.dump", "bytes": len(dump), "sha256": hashlib.sha256(dump).hexdigest()}
    assert m["total_bytes"] == sum(f["bytes"] for f in m["files"])
    assert db.read_manifest(b) == json.loads(json.dumps(m))


def test_sha256_file_streams_large_files(tmp_path):
    p = tmp_path / "big"
    p.write_bytes(b"x" * (3 * db.CHUNK + 5))
    import hashlib
    assert db.sha256_file(p) == hashlib.sha256(p.read_bytes()).hexdigest()


def test_verify_ok_then_detects_tamper_size_and_missing(tmp_path):
    b, m = _bundle(tmp_path)
    assert db.verify_files(b, m) == []
    a = b / "files" / "data" / "x" / "a.json"
    a.write_text('{"a": 2}\n', encoding="utf-8")          # same size, other content
    assert db.verify_files(b, m) == ["checksum differs: files/data/x/a.json"]
    a.write_text('{"a": 22}\n', encoding="utf-8")
    assert db.verify_files(b, m)[0].startswith("size differs: files/data/x/a.json")
    a.unlink()
    assert db.verify_files(b, m) == ["missing: files/data/x/a.json"]


def test_cli_verify_exit_codes(tmp_path, capsys):
    b, _ = _bundle(tmp_path)
    assert db.main(["verify", str(b)]) == 0
    (b / "db" / "s.dump").write_bytes(b"broken")
    assert db.main(["verify", str(b)]) == 1
    assert "FAILED" in capsys.readouterr().out


@pytest.mark.parametrize("bad", ["../x", "/abs/x", "a/../../x", "C:/x", "a\\b", "", "a//b"])
def test_safe_rel_rejects_escaping_paths(bad):
    with pytest.raises(ValueError):
        db.safe_rel(bad)


def test_read_manifest_rejects_other_format_and_bad_paths(tmp_path):
    (tmp_path / "manifest.json").write_text(json.dumps({"format": "x"}), encoding="utf-8")
    with pytest.raises(ValueError):
        db.read_manifest(tmp_path)
    (tmp_path / "manifest.json").write_text(json.dumps({"format": db.FORMAT, "files": [
        {"path": "../evil", "bytes": 1, "sha256": "0" * 64}]}), encoding="utf-8")
    with pytest.raises(ValueError):
        db.read_manifest(tmp_path)


def test_compare_counts():
    assert db.compare_counts({"s.a": 3, "s.b": 0}, {"s.a": 3, "s.b": 0}) == []
    assert db.compare_counts({"s.a": 3, "s.b": 1}, {"s.a": 4}) == ["row count differs: s.a (4 != 3)",
                                                                   "table missing: s.b"]


def test_replace_plan_protects_schemas_in_use():
    assert db.replace_plan(["stream_judge_1000"], {"public"}, False, False) == []
    with pytest.raises(SystemExit, match="already exist"):
        db.replace_plan(["stream_judge_1000"], {"stream_judge_1000"}, False, False)
    with pytest.raises(SystemExit, match="refusing"):
        db.replace_plan(["stream_judge_1000"], {"stream_judge_1000"}, True, False)
    assert db.replace_plan(["stream_judge_1000"], {"stream_judge_1000"}, True, True) == ["stream_judge_1000"]
    assert db.replace_plan(["demo_x"], {"demo_x"}, True, False) == ["demo_x"]


@pytest.mark.parametrize("schema", ["stream", "stream_demo_async", "web_dev", "stream_judge_1000", "stream_fpop",
                                    "stream_p1000", "stream_trialupd", "stream_trialupd_2"])
def test_protected_list(schema):
    assert db.is_protected(schema)


def test_not_protected():
    assert not db.is_protected("stream_live") and not db.is_protected("web_demo")


def test_dump_and_restore_commands():
    whole = db.DbPart("s1000", "stream_judge_1000")
    part = db.DbPart("ev", "web_dev", ("events",))
    c = db.dump_cmd(whole, "docker", "ctm", "ctm")
    assert c[:3] == ["docker", "exec", db.PG_CONTAINER] and c[3] == "pg_dump"
    assert "-Fc" in c and c[-2:] == ["-n", "stream_judge_1000"]
    c = db.dump_cmd(part, "local", "ctm", "ctm", "127.0.0.1", "5434")
    assert c[:5] == ["pg_dump", "-h", "127.0.0.1", "-p", "5434"] and c[-2:] == ["-t", "web_dev.events"]
    r = db.restore_cmd("docker", "ctm", "ctm")
    assert r[:4] == ["docker", "exec", "-i", db.PG_CONTAINER] and "--exit-on-error" in r and "--no-owner" in r
    assert db.restore_cmd("local", "u", "d", "h", "1")[:5] == ["pg_restore", "-h", "h", "-p", "1"]
    with pytest.raises(ValueError):
        db.dump_cmd(whole, "ssh", "u", "d")
    # the password never appears in a command line
    assert not any("ctm_dev" in x for x in db.dump_cmd(whole, "local", "ctm", "ctm") + r)


def test_dsn_parts():
    assert db.dsn_parts("host=h port=5434 dbname=ctm user=u password=p=q") == {
        "host": "h", "port": "5434", "dbname": "ctm", "user": "u", "password": "p=q"}


def test_fmt_bytes():
    assert db.fmt_bytes(512) == "512 B"
    assert db.fmt_bytes(1_500_000) == "1.5 MB"
    assert db.fmt_bytes(2.5e9) == "2.5 GB"


def test_filter_events_keeps_layout_and_only_chosen_patients(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    src = tmp_path / "events"
    for phase, ym, pids in (("history", "1990-01", ["a", "b", "c"]), ("replay", "2016-11", ["b", "d"])):
        d = src / f"phase={phase}" / f"ym={ym}"
        d.mkdir(parents=True)
        t = pa.table({"event_id": [f"{phase}{i}" for i in range(len(pids) * 2)],
                      "patient_id": pids * 2, "value_num": [1.0] * (len(pids) * 2)})
        pq.write_table(t, d / "part-0.parquet", row_group_size=2)
    dst = tmp_path / "out"
    written, kept = db.filter_events(src, dst, {"b", "d"}, log=lambda *_: None)
    assert written == ["phase=history/ym=1990-01/part-0.parquet", "phase=replay/ym=2016-11/part-0.parquet"]
    assert kept == 2 + 4
    h = pq.read_table(dst / written[0])
    assert set(h["patient_id"].to_pylist()) == {"b"} and h.schema == pq.read_schema(src / written[0])
    assert sorted(pq.read_table(dst / written[1])["patient_id"].to_pylist()) == ["b", "b", "d", "d"]


def test_install_files_copies_skips_and_overwrites(tmp_path, monkeypatch):
    b, m = _bundle(tmp_path)
    repo = tmp_path / "repo"
    monkeypatch.setattr(db, "REPO", repo)
    assert db.install_files(b, m, overwrite=False) == (1, [])
    assert (repo / "data" / "x" / "a.json").read_text(encoding="utf-8") == '{"a": 1}\n'
    assert db.install_files(b, m, overwrite=False) == (0, [])           # identical: nothing to do
    (repo / "data" / "x" / "a.json").write_text("local edit\n", encoding="utf-8")
    assert db.install_files(b, m, overwrite=False) == (0, ["data/x/a.json"])
    assert (repo / "data" / "x" / "a.json").read_text(encoding="utf-8") == "local edit\n"
    assert db.install_files(b, m, overwrite=True) == (1, [])
    assert not (repo / "db").exists()                                    # dumps are not copied into the repo


def test_print_plan_totals():
    plan = {"db": [{"name": "s", "schema": "s", "tables": [
                {"table": "s.a", "heap": 1_000_000_000, "index": 200_000_000, "rows_est": 10}]}],
            "files": [{"path": "f", "bytes": 10_000_000}, {"path": "g", "bytes": -1}],
            "dirs": [],
            "events": {"path": "e", "bytes_all": 2_000_000_000, "patients": 1000, "patients_all": 20000,
                       "bytes_est": 100_000_000}}
    out = io.StringIO()
    t = db.print_plan(plan, out)
    assert t["files"] == 10_000_000 and t["events_est"] == 100_000_000
    assert t["total_low"] == pytest.approx(1e9 * db.DUMP_RATIO_LOW + 110_000_000)
    assert "MISSING" in out.getvalue()


def test_default_spec_paths_are_relative_and_portable():
    s = db.DEFAULT_SPEC
    for p in (*s.files, *s.dirs, s.events_dir):
        db.safe_rel(p)
    assert all(db.is_protected(d.schema) for d in s.db)  # importing onto the source machine is refused by default
