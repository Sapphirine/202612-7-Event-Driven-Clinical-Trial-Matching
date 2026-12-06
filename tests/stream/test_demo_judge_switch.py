"""``demo_live.py start --judge live`` and ``demo_live.py judge --mode ...``: the judge worker of the live demo is
started or switched with its caps checked first. Processes, Docker and the model client are fakes; nothing is
started and no model is called."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

from ctm.judge.live import HARD_MAX_USD, cap_line, make_asker

REPO = Path(__file__).resolve().parents[2]


@pytest.fixture()
def dl(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("demo_live_judge_switch_t", REPO / "scripts" / "demo_live.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    demo = tmp_path / "demo_live"
    demo.mkdir()
    monkeypatch.setattr(m, "DEMO_DIR", demo)
    monkeypatch.setattr(m, "JUDGE_STATUS", demo / "judge_status.json")
    monkeypatch.setattr(m, "JUDGE_STOP", demo / "judge.stop")
    world = {"alive": set(), "spawned": [], "killed": [], "stack": True, "next_pid": 100,
             "state": {"init_done": True, "pids": {}}}

    def spawn(name, cmd):
        world["next_pid"] += 1
        pid = world["next_pid"]
        world["spawned"].append((name, cmd))
        world["alive"].add(pid)
        mode = cmd[cmd.index("--mode") + 1]
        (demo / "judge_status.json").write_text(json.dumps({"mode": mode}), encoding="utf-8")
        return pid

    def ours(pid, marker):
        if pid in world["alive"] and (demo / "judge.stop").exists():
            world["alive"].discard(pid)                      # the worker sees the stop file and exits
        return pid in world["alive"]

    monkeypatch.setattr(m, "spawn", spawn)
    monkeypatch.setattr(m, "ours", ours)
    monkeypatch.setattr(m, "kill_tree", lambda pid: world["killed"].append(pid))
    monkeypatch.setattr(m, "container_running", lambda name: world["stack"])
    monkeypatch.setattr(m, "load_state", lambda: world["state"])
    monkeypatch.setattr(m, "save_state", lambda st: None)
    monkeypatch.setattr(m, "preflight", lambda *a, **k: pytest.fail("preflight must not run after a refusal"))
    m.world = world
    return m


def args(dl, argv):
    """Parse like ``main`` does, without running the command."""
    seen = {}
    real = dl.cmd_judge, dl.cmd_start
    dl.cmd_judge = dl.cmd_start = lambda a: seen.setdefault("a", a) and 0
    try:
        dl.main(argv)
    finally:
        dl.cmd_judge, dl.cmd_start = real
    return seen["a"]


@pytest.mark.parametrize("argv,why", [
    (["start", "--judge", "live"], "--max-usd is required"),
    (["start", "--judge", "live", "--max-usd", "2.0"], "hard limit"),
    (["start", "--judge", "live", "--max-usd", "0.5", "--max-requests", "-1"], "max_requests"),
    (["start", "--judge", "live", "--max-usd", "0.5", "--max-minutes", "0"], "--max-minutes"),
    (["start", "--judge", "stub", "--max-usd", "0.5"], "live only"),
    (["start", "--judge", "stub", "--demo-reserve", "10"], "live only"),
    (["start", "--judge", "live", "--max-usd", "0.5", "--max-requests", "30", "--demo-reserve", "31"], "reserve"),
    (["start", "--judge", "live", "--max-usd", "0.5", "--background-per-min", "0"], "background_per_min"),
])
def test_start_refuses_live_without_a_valid_cap_before_anything_starts(dl, capsys, argv, why):
    a = args(dl, argv)
    assert dl.cmd_start(a) == 2
    assert why in capsys.readouterr().out
    assert dl.world["spawned"] == []


def test_live_defaults_to_240_calls_and_passes_every_cap_to_the_worker(dl):
    a = args(dl, ["judge", "--mode", "live", "--max-usd", "0.4"])
    assert dl.check_judge_args(a) is None and a.max_requests == 240
    assert dl.judge_args(a) == ["--mode", "live", "--max-usd", "0.40", "--max-requests", "240"]
    a = args(dl, ["judge", "--mode", "live", "--max-usd", "0.4", "--max-requests", "50", "--max-minutes", "10"])
    assert dl.check_judge_args(a) is None
    assert dl.judge_args(a)[-4:] == ["--max-requests", "50", "--max-minutes", "10"]
    a = args(dl, ["judge", "--mode", "live", "--max-usd", str(HARD_MAX_USD)])
    assert dl.check_judge_args(a) is None                    # the hard limit itself is allowed
    a = args(dl, ["judge", "--mode", "live", "--max-usd", "0.4", "--demo-reserve", "60", "--background-per-min", "4"])
    assert dl.check_judge_args(a) is None
    assert dl.judge_args(a)[-4:] == ["--demo-reserve", "60", "--background-per-min", "4"]


def test_the_worker_script_defaults_keep_a_reserve_and_pace_the_background_in_live_mode_only():
    spec = importlib.util.spec_from_file_location("demo_live_judge_t", REPO / "scripts" / "demo_live_judge.py")
    w = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(w)
    a = w.parse(["--mode", "live", "--max-usd", "0.50", "--max-requests", "240"])
    assert (a.demo_reserve, a.demo_reserve_usd, a.background_per_min) == (40, 0.05, 6.0)
    a = w.parse(["--mode", "live", "--max-usd", "0.02", "--max-requests", "10"])
    assert (a.demo_reserve, a.demo_reserve_usd) == (10, 0.02)   # a small cap: everything kept for sent records
    a = w.parse(["--mode", "stub", "--max-requests", "100000"])
    assert (a.demo_reserve, a.demo_reserve_usd, a.background_per_min) == (0, 0.0, None)
    a = w.parse(["--mode", "live", "--max-usd", "0.5", "--demo-reserve", "5", "--background-per-min", "12"])
    assert (a.demo_reserve, a.background_per_min) == (5, 12.0)


def test_judge_switches_the_running_worker_cleanly(dl, capsys):
    st = dl.world["state"]
    assert dl.cmd_judge(args(dl, ["judge", "--mode", "stub"])) == 0
    stub_pid = st["pids"]["judge"]
    assert dl.cmd_judge(args(dl, ["judge", "--mode", "live", "--max-usd", "0.3"])) == 0
    (_, stub_cmd), (_, live_cmd) = dl.world["spawned"]
    assert stub_cmd[-4:] == ["--mode", "stub", "--max-requests", "100000"]
    assert live_cmd[-6:] == ["--mode", "live", "--max-usd", "0.30", "--max-requests", "240"]
    assert stub_pid not in dl.world["alive"] and dl.world["killed"] == []   # stopped by the stop file, not killed
    assert not dl.JUDGE_STOP.exists()                       # the new worker is not stopped by a stale file
    assert st["pids"]["judge"] in dl.world["alive"] and st["judge_mode"] == "live"
    assert "live judge started: cap US$0.30, at most 240 calls" in capsys.readouterr().out
    assert dl.cmd_judge(args(dl, ["judge", "--mode", "off"])) == 0
    assert not dl.world["alive"]


def test_a_second_stub_start_keeps_the_running_stub(dl):
    dl.cmd_judge(args(dl, ["judge", "--mode", "stub"]))
    dl.cmd_judge(args(dl, ["judge", "--mode", "stub"]))
    assert len(dl.world["spawned"]) == 1


def test_judge_refuses_without_a_running_stack_or_a_cap(dl, capsys):
    assert dl.cmd_judge(args(dl, ["judge", "--mode", "live"])) == 2
    assert "--max-usd is required" in capsys.readouterr().out
    dl.world["stack"] = False
    assert dl.cmd_judge(args(dl, ["judge", "--mode", "stub"])) == 2
    assert "not running" in capsys.readouterr().out
    assert dl.world["spawned"] == []


def test_a_live_run_names_its_cap_and_the_ledger_before_the_first_call(tmp_path):
    ledger = tmp_path / "ledger.jsonl"
    ledger.write_text(json.dumps({"usd": 0.0123}) + "\n" + json.dumps({"usd": 0.0021}) + "\n", encoding="utf-8")
    calls = []
    asker = make_asker("live", 0.25, ledger=ledger, client_factory=lambda: calls.append(1))
    line = cap_line(asker, 0.25, 240)
    assert line == "[live-judge] cap US$0.25 / 240 calls this run; ledger US$0.0144, stops at US$0.2644"
    assert calls == []                                       # building the asker calls nothing
    assert "(of which 40 calls / US$0.05 kept for sent records)" in cap_line(asker, 0.25, 240, 40, 0.05)
