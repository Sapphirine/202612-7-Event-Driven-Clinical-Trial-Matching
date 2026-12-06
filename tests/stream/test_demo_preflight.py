"""``scripts/demo_live.py preflight``: one line per precondition of ``start``, OK or the fix; nothing is started.

Docker, PostgreSQL and the file system are replaced by fakes."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


@pytest.fixture()
def dl(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("demo_live_preflight_t", REPO / "scripts" / "demo_live.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    for p in m.DATA_FILES:
        (tmp_path / p).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / p).write_text("x")
    for p in m.DATA_DIRS:
        (tmp_path / p).mkdir(parents=True, exist_ok=True)
        (tmp_path / p / "part").write_text("x")
    monkeypatch.setattr(m, "REPO", tmp_path)
    world = {"docker": True, "kafka": "running healthy", "postgres": "running healthy", "image": True,
             "spark": [], "vm_gib": 14.0, "host_gib": 16.0, "events": True, "schema": False, "port_free": True,
             "disk": 120.0}

    def fake_run(cmd, timeout=None, check=False):
        ok = 0
        out = ""
        if cmd[:2] == ["docker", "info"]:
            ok, out = (0, "29.0") if world["docker"] else (1, "")
        elif cmd[:3] == ["docker", "image", "inspect"]:
            ok = 0 if world["image"] else 1
        elif cmd[:2] == ["docker", "inspect"]:
            s = world["kafka" if cmd[-1] == "ctm-kafka" else "postgres"]
            ok, out = (0, s) if s else (1, "")
        return subprocess.CompletedProcess(cmd, ok, out, "")

    class Conn:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, sql, params=()):
            v = world["events"] if "web_dev.events" in sql else world["schema"]
            return type("R", (), {"fetchone": lambda self: (v,)})()

    monkeypatch.setattr(m, "run", fake_run)
    monkeypatch.setattr(m, "spark_containers", lambda: list(world["spark"]))
    monkeypatch.setattr(m, "container_running", lambda name: name in world["spark"])
    monkeypatch.setattr(m, "vm_available_gib", lambda: world["vm_gib"])
    monkeypatch.setattr(m, "host_available_gib", lambda: world["host_gib"])
    monkeypatch.setattr(m, "pg", lambda: Conn())
    monkeypatch.setattr(m, "port_free", lambda port: world["port_free"])
    monkeypatch.setattr(m, "disk_free_gib", lambda: world["disk"])
    monkeypatch.setattr(m, "ours", lambda pid, marker: False)
    monkeypatch.setattr(m, "load_state", lambda: {})
    m.world = world
    return m


def test_all_ok_on_a_ready_machine(dl, capsys):
    rows = dl.preflight(8893, {})
    assert all(ok for ok, _, _ in rows)
    assert [i for _, i, _ in rows] == ["docker", "ctm-kafka", "ctm-postgres", "spark image", "spark jobs",
                                       "docker vm memory", "host memory", "data files", "patient records", "schema",
                                       "checkpoint", "port", "disk"]
    assert dl.cmd_preflight(type("A", (), {"port": 8893})()) == 0
    assert capsys.readouterr().out.count("OK  ") == len(rows)


@pytest.mark.parametrize("change,item,fix", [
    ({"docker": False}, "docker", "start Docker Desktop"),
    ({"kafka": "running unhealthy"}, "ctm-kafka", "docker compose up -d kafka"),
    ({"postgres": None}, "ctm-postgres", "docker compose up -d postgres"),
    ({"image": False}, "spark image", "docker compose build spark"),
    ({"spark": ["ctm-spark-run-1"]}, "spark jobs", "one at a time"),
    ({"vm_gib": 6.5}, "docker vm memory", "needs 11"),
    ({"host_gib": 7.7}, "host memory", "close other programs; 7.7 GiB available, needs 11"),
    ({"events": False}, "patient records", "web_dev.events missing"),
    ({"schema": True}, "schema", "demo_live.py reset"),
    ({"port_free": False}, "port", "use --port"),
    ({"disk": 40.0}, "disk", "needs 90"),
])
def test_each_failure_names_its_fix(dl, capsys, change, item, fix):
    dl.world.update(change)
    rows = {i: (ok, d) for ok, i, d in dl.preflight(8893, {})}
    assert rows[item][0] is False and fix in rows[item][1]
    assert dl.cmd_preflight(type("A", (), {"port": 8893})()) == 1
    assert f"FAIL {item}" in capsys.readouterr().out


def test_missing_data_files_are_named(dl):
    (dl.REPO / dl.DATA_FILES[0]).unlink()
    ((ok, d),) = [(ok, d) for ok, i, d in dl.preflight(8893, {}) if i == "data files"]
    assert not ok and dl.DATA_FILES[0] in d


def test_what_start_made_itself_is_not_a_failure(dl):
    dl.world.update(schema=True, spark=[dl.CONTAINER], vm_gib=2.0, host_gib=1.0)   # the demo's own stream runs
    rows = {i: (ok, d) for ok, i, d in dl.preflight(8893, {"init_done": True})}
    assert rows["schema"][0] and rows["docker vm memory"][0] and rows["spark jobs"][0] and rows["host memory"][0]


def test_the_host_line_reproduces_the_case_the_vm_line_missed(dl):
    """The Docker VM had 13.5 GiB available, the Windows host 7.7 GiB: the VM line passes, the host line fails."""
    dl.world.update(vm_gib=13.5, host_gib=7.7)
    rows = {i: (ok, d) for ok, i, d in dl.preflight(8893, {})}
    assert rows["docker vm memory"][0] is True
    assert rows["host memory"] == (False, "close other programs; 7.7 GiB available, needs 11 (the stream takes it "
                                          "from the host through the Docker VM)")
    for prof in dl.PROFILES.values():                      # one need per profile, for both lines
        assert prof.min_available_gib == 11.0
    dl.world.update(host_gib=11.0)
    assert {i: ok for ok, i, _ in dl.preflight(8893, {})}["host memory"] is True


def test_memory_the_vm_already_holds_is_no_credit(dl):
    """Measured: 9.7 GiB available on the host while the VM held 5.8 GiB, and the stream still took about
    8.6 GiB from the host within five minutes. The line asks for the full 11 GiB whatever the VM holds."""
    assert not hasattr(dl, "vm_claim_gib")
    dl.world.update(vm_gib=14.5, host_gib=9.7)
    rows = {i: (ok, d) for ok, i, d in dl.preflight(8893, {})}
    assert rows["host memory"] == (False, "close other programs; 9.7 GiB available, needs 11 (the stream takes it "
                                          "from the host through the Docker VM)")


def test_the_host_line_is_skipped_where_it_is_not_measured(dl):
    dl.world.update(host_gib=None, docker=False)            # e.g. macOS; also without Docker
    ((ok, d),) = [(ok, d) for ok, i, d in dl.preflight(8893, {}) if i == "host memory"]
    assert ok and d.startswith("skipped")


def test_host_memory_is_read_without_extra_packages(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("demo_live_hostmem_t", REPO / "scripts" / "demo_live.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    mi = tmp_path / "meminfo"
    mi.write_text("MemTotal:       32000000 kB\nMemFree:         1000000 kB\nMemAvailable:    8388608 kB\n")
    assert m.meminfo_available_gib(mi) == pytest.approx(8.0)
    assert m.meminfo_available_gib(tmp_path / "missing") is None
    got = m.host_available_gib()                            # the real machine: a number on Windows and Linux
    if sys.platform == "win32" or sys.platform.startswith("linux"):
        assert got is not None and 0 < got < 4096
    monkeypatch.setattr(m.os, "name", "posix")
    monkeypatch.setattr(m.sys, "platform", "darwin")
    assert m.host_available_gib() is None


def test_start_refuses_when_preflight_fails(dl, capsys, monkeypatch):
    dl.world.update(port_free=False)
    a = type("A", (), {"port": 8893, "adopt_schema": False, "schema": None, "topic": None, "name": None,
                       "judge": "stub", "max_usd": None, "max_requests": None, "max_minutes": None})()
    assert dl.cmd_start(a) == 2
    out = capsys.readouterr().out
    assert "FAIL port" in out and "refused" in out


def test_start_refuses_a_profile_whose_partitions_differ_from_the_checkpoint(dl, capsys, monkeypatch):
    """The live checkpoint made before the profiles has 48 state partitions; the light profile uses 16."""
    legacy = {"init_done": True, "stream_started_at": "2026-12-06T22:39:30+00:00", "created": {"schema": "stream_live"}}
    monkeypatch.setattr(dl, "load_state", lambda: dict(legacy))
    dl.world.update(schema=True)
    base = {"port": 8893, "adopt_schema": False, "schema": None, "topic": None, "name": None, "judge": "stub",
            "max_usd": None, "max_requests": None, "max_minutes": None}
    assert dl.cmd_start(type("A", (), dict(base, profile="light"))()) == 2
    out = capsys.readouterr().out
    assert "FAIL checkpoint" in out and "demo_live.py reset" in out and "--shuffle-partitions 48" in out
    rows = {i: ok for ok, i, _ in dl.preflight(8893, dict(legacy), profile=dl.PROFILES["full"])}
    assert rows["checkpoint"] is True
    keep = dl.resolve_profile(type("A", (), dict(base, profile="light", shuffle_partitions=48))())
    assert {i: ok for ok, i, _ in dl.preflight(8893, dict(legacy), profile=keep)}["checkpoint"] is True
