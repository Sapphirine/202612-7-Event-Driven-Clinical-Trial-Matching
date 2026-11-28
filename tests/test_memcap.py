"""The hard memory cap (ctm.memcap, scripts/run_capped.py): a child past the cap dies, the caller survives."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from ctm import memcap

pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="Job Objects are Windows only")

REPO = Path(__file__).resolve().parents[1]
GROW = ("import sys\nb = []\nfor i in range(200):\n    b.append(bytearray(32 * 1024 * 1024))\n"
        "    print(len(b) * 32, 'MB', flush=True)\nprint('SURVIVED', flush=True)\n")


def test_child_past_the_cap_is_killed_and_caller_survives(capfd):
    res = memcap.run_capped([sys.executable, "-c", GROW], 0.25)
    out, err = capfd.readouterr()
    assert res.killed_at_cap and res.returncode == memcap.KILLED_EXIT_CODE
    assert "SURVIVED" not in out and "KILLED" in err
    assert res.peak_bytes is not None and res.peak_bytes >= 0.2 * memcap.GB


def test_grandchild_counts_against_the_cap(capfd):
    code = f"import subprocess, sys\nsys.exit(subprocess.call([sys.executable, '-c', {GROW!r}]))\n"
    res = memcap.run_capped([sys.executable, "-c", code], 0.25)
    out, _ = capfd.readouterr()
    assert res.killed_at_cap and "SURVIVED" not in out


def test_under_the_cap_runs_normally():
    res = memcap.run_capped([sys.executable, "-c", "x = bytearray(50 * 1024 * 1024); print('ok')"], 0.5)
    assert res.returncode == 0 and not res.killed_at_cap
    assert 0.04 * memcap.GB < res.peak_bytes < 0.5 * memcap.GB


def test_cap_self_turns_runaway_growth_into_memory_error():
    code = ("import sys; sys.path.insert(0, sys.argv[1])\nfrom ctm import memcap\nassert memcap.cap_self(0.25)\n"
            "try:\n    b = [bytearray(32 * 1024 * 1024) for _ in range(100)]\n    print('SURVIVED')\n"
            "except MemoryError:\n    print('MEMORYERROR', round(memcap.self_peak_bytes() / memcap.GB, 2))\n")
    r = subprocess.run([sys.executable, "-c", code, str(REPO / "src")], capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    assert r.stdout.startswith("MEMORYERROR")


def test_cli_writes_json(tmp_path):
    js = tmp_path / "cap.json"
    r = subprocess.run([sys.executable, str(REPO / "scripts" / "run_capped.py"), "--max-gb", "0.25", "--json", str(js),
                        "--", sys.executable, "-c", GROW], capture_output=True, text=True, timeout=60)
    assert r.returncode == memcap.KILLED_EXIT_CODE
    assert "KILLED" in r.stderr
    d = json.loads(js.read_text())
    assert d["killed_at_cap"] and d["max_gb"] == 0.25
