"""Platform dispatch of ctm.memcap: Job Object on Windows, RLIMIT_AS on Linux, warning only on macOS.

These tests mock the platform, so they run on every host; the real Job Object tests are in test_memcap.py.
"""

from __future__ import annotations

import io
import subprocess
import sys
import types

import pytest

from ctm import memcap


@pytest.mark.parametrize("plat,mode", [("win32", memcap.MODE_JOB), ("linux", memcap.MODE_RLIMIT),
                                       ("linux2", memcap.MODE_RLIMIT), ("darwin", memcap.MODE_NONE),
                                       ("freebsd14", memcap.MODE_NONE)])
def test_cap_mode_by_platform(plat, mode):
    assert memcap.cap_mode(plat) == mode


def test_cap_mode_defaults_to_this_host():
    assert memcap.cap_mode() == memcap.cap_mode(sys.platform)


def test_posix_mode_falls_back_when_the_hard_limit_is_lower(monkeypatch):
    monkeypatch.setattr(memcap, "_rlimit_allows", lambda b: False)
    assert memcap.posix_mode(memcap.GB, "linux") == memcap.MODE_NONE
    monkeypatch.setattr(memcap, "_rlimit_allows", lambda b: True)
    assert memcap.posix_mode(memcap.GB, "linux") == memcap.MODE_RLIMIT
    assert memcap.posix_mode(memcap.GB, "darwin") == memcap.MODE_NONE


def _fake_call(calls, rc=0):
    def call(cmd, **kw):
        calls.append((cmd, kw))
        return rc
    return call


def test_macos_runs_unlimited_with_one_warning_line(monkeypatch):
    calls = []
    monkeypatch.setattr(memcap.subprocess, "call", _fake_call(calls, rc=3))
    monkeypatch.setattr(memcap, "_children_peak_rss", lambda platform=None: 123 * 1024 ** 2)
    out = io.StringIO()
    res = memcap._run_posix(["x"], 4, 4 * memcap.GB, out, 0.0, platform="darwin")
    assert calls == [(["x"], {})]  # no preexec_fn: nothing can fail between fork and exec
    lines = out.getvalue().strip().splitlines()
    assert len(lines) == 1 and "no hard memory cap is enforced on darwin" in lines[0]
    assert res.returncode == 3 and not res.killed_at_cap and res.mode == memcap.MODE_NONE
    assert res.peak_bytes == 123 * 1024 ** 2
    assert "NOT ENFORCED" in res.summary()


def test_linux_sets_rlimit_as_in_the_child(monkeypatch):
    calls, limits = [], []
    monkeypatch.setattr(memcap.subprocess, "call", _fake_call(calls))
    monkeypatch.setattr(memcap, "_rlimit_allows", lambda b: True)
    monkeypatch.setattr(memcap, "_set_rlimit_as", lambda b: limits.append(b) or True)
    monkeypatch.setattr(memcap, "_children_peak_rss", lambda platform=None: None)
    out = io.StringIO()
    res = memcap._run_posix(["x"], 2, 2 * memcap.GB, out, 0.0, platform="linux")
    (cmd, kw), = calls
    assert cmd == ["x"] and callable(kw["preexec_fn"])
    kw["preexec_fn"]()
    assert limits == [2 * memcap.GB]
    assert out.getvalue() == "" and res.mode == memcap.MODE_RLIMIT
    assert "per process" in res.summary() and "not measured" in res.summary()


def test_linux_preexec_never_raises(monkeypatch):
    calls = []
    monkeypatch.setattr(memcap.subprocess, "call", _fake_call(calls))
    monkeypatch.setattr(memcap, "_rlimit_allows", lambda b: True)
    monkeypatch.setitem(sys.modules, "resource", None)  # import fails -> setrlimit is skipped quietly
    memcap._run_posix(["x"], 1, memcap.GB, io.StringIO(), 0.0, platform="linux")
    calls[0][1]["preexec_fn"]()


def test_set_and_allow_without_resource_module(monkeypatch):
    monkeypatch.setitem(sys.modules, "resource", None)
    assert memcap._set_rlimit_as(memcap.GB) is False
    assert memcap._rlimit_allows(memcap.GB) is False
    assert memcap._children_peak_rss("linux") is None


def test_rlimit_allows_against_hard_limit(monkeypatch):
    fake = types.SimpleNamespace(RLIMIT_AS=9, RLIM_INFINITY=-1, getrlimit=lambda r: (-1, 2 * memcap.GB))
    monkeypatch.setitem(sys.modules, "resource", fake)
    assert memcap._rlimit_allows(memcap.GB)
    assert not memcap._rlimit_allows(3 * memcap.GB)
    fake.getrlimit = lambda r: (-1, -1)
    assert memcap._rlimit_allows(64 * memcap.GB)


def test_peak_rss_units(monkeypatch):
    usage = types.SimpleNamespace(ru_maxrss=2048)
    fake = types.SimpleNamespace(RUSAGE_CHILDREN=-1, getrusage=lambda who: usage)
    monkeypatch.setitem(sys.modules, "resource", fake)
    assert memcap._children_peak_rss("linux") == 2048 * 1024   # KiB on Linux
    assert memcap._children_peak_rss("darwin") == 2048         # bytes on macOS


def test_run_capped_dispatches_to_posix_off_windows(monkeypatch):
    seen = {}

    def fake_posix(cmd, max_gb, max_bytes, out, t0, platform=None):
        seen.update(cmd=cmd, max_bytes=max_bytes)
        return memcap.CappedResult(0, False, None, 0.0, max_bytes, memcap.MODE_NONE)

    monkeypatch.setattr(memcap, "cap_mode", lambda platform=None: memcap.MODE_NONE)
    monkeypatch.setattr(memcap, "_run_posix", fake_posix)
    res = memcap.run_capped(["y"], 0.5)
    assert seen == {"cmd": ["y"], "max_bytes": memcap.GB // 2} and res.mode == memcap.MODE_NONE


def test_cap_self_reports_false_and_warns_where_not_enforced(monkeypatch, capsys):
    monkeypatch.setattr(memcap, "cap_mode", lambda platform=None: memcap.MODE_NONE)
    assert memcap.cap_self(1) is False
    assert "cap_self: WARNING" in capsys.readouterr().err


def test_cap_self_uses_rlimit_on_linux(monkeypatch):
    limits = []
    monkeypatch.setattr(memcap, "cap_mode", lambda platform=None: memcap.MODE_RLIMIT)
    monkeypatch.setattr(memcap, "_rlimit_allows", lambda b: True)
    monkeypatch.setattr(memcap, "_set_rlimit_as", lambda b: limits.append(b) or True)
    assert memcap.cap_self(1) is True and limits == [memcap.GB]


def test_unlimited_path_really_runs_a_command():
    """The no-cap path starts a real child on any host (it uses no POSIX-only call)."""
    out = io.StringIO()
    res = memcap._run_posix([sys.executable, "-c", "import sys; sys.exit(7)"], 1, memcap.GB, out, 0.0,
                            platform="darwin")
    assert res.returncode == 7 and "WARNING" in out.getvalue()


def test_cli_json_has_mode(tmp_path):
    from pathlib import Path
    import json
    repo = Path(__file__).resolve().parents[1]
    js = tmp_path / "cap.json"
    r = subprocess.run([sys.executable, str(repo / "scripts" / "run_capped.py"), "--max-gb", "1", "--json", str(js),
                        "--", sys.executable, "-c", "print('ok')"], capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    assert json.loads(js.read_text())["mode"] == memcap.cap_mode()
