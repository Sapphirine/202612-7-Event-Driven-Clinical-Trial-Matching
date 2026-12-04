"""``scripts/demo_live.py preflight``: one line per precondition of ``start``, OK or the fix; nothing is started.

Docker, PostgreSQL and the file system are replaced by fakes."""

from __future__ import annotations

import importlib.util
import subprocess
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
             "spark": [], "vm_gib": 14.0, "events": True, "schema": False, "port_free": True, "disk": 120.0}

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
                                       "docker vm memory", "data files", "patient records", "schema", "port", "disk"]
    assert dl.cmd_preflight(type("A", (), {"port": 8893})()) == 0
    assert capsys.readouterr().out.count("OK  ") == len(rows)


@pytest.mark.parametrize("change,item,fix", [
    ({"docker": False}, "docker", "start Docker Desktop"),
    ({"kafka": "running unhealthy"}, "ctm-kafka", "docker compose up -d kafka"),
    ({"postgres": None}, "ctm-postgres", "docker compose up -d postgres"),
    ({"image": False}, "spark image", "docker compose build spark"),
    ({"spark": ["ctm-spark-run-1"]}, "spark jobs", "one at a time"),
    ({"vm_gib": 6.5}, "docker vm memory", "needs 11"),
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
    dl.world.update(schema=True, spark=[dl.CONTAINER], vm_gib=2.0)   # the demo's own stream is running
    rows = {i: (ok, d) for ok, i, d in dl.preflight(8893, {"init_done": True})}
    assert rows["schema"][0] and rows["docker vm memory"][0] and rows["spark jobs"][0]


def test_start_refuses_when_preflight_fails(dl, capsys, monkeypatch):
    dl.world.update(port_free=False)
    a = type("A", (), {"port": 8893, "adopt_schema": False, "schema": None, "topic": None, "name": None,
                       "judge": "stub", "max_usd": None, "max_requests": None, "max_minutes": None})()
    assert dl.cmd_start(a) == 2
    out = capsys.readouterr().out
    assert "FAIL port" in out and "refused" in out
