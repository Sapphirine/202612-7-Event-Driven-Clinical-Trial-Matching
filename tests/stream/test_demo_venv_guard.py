"""``scripts/demo_live.py`` re-runs itself with ``.venv``'s Python when started with another one.

No Docker and no real re-run of a demo command: interpreters, files and processes are faked, except one
subprocess that runs the script with ``--help`` from a missing-.venv copy of its guard."""

from __future__ import annotations

import ast
import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "demo_live.py"


@pytest.fixture(scope="module")
def dl():
    spec = importlib.util.spec_from_file_location("demo_live_guard_t", SCRIPT)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)  # imported, not run: the guard does nothing on import
    return m


def test_venv_python_per_platform(dl, tmp_path):
    assert dl.venv_python(tmp_path, "win32") == tmp_path / ".venv" / "Scripts" / "python.exe"
    assert dl.venv_python(tmp_path, "linux") == tmp_path / ".venv" / "bin" / "python"
    assert dl.venv_python(tmp_path, "darwin") == tmp_path / ".venv" / "bin" / "python"


@pytest.mark.parametrize("platform", ["win32", "linux", "darwin"])
def test_rerun_with_the_venv_python(dl, tmp_path, platform):
    act = dl.guard_action(["start", "--port", "8896"], {"PATH": "x"}, "/usr", tmp_path, platform,
                          is_file=lambda p: True)
    assert act[0] == "rerun"
    cmd, env = act[1], act[2]
    assert cmd == [str(dl.venv_python(tmp_path, platform)), str(tmp_path / "scripts" / "demo_live.py"),
                   "start", "--port", "8896"]
    assert env == {"PATH": "x", dl.NO_VENV_ENV: "1"}  # the re-run sees the variable, so it cannot loop
    again = dl.guard_action(cmd[2:], env, "/usr", tmp_path, platform, is_file=lambda p: True)
    assert again == ("here", ["start", "--port", "8896"])


def test_nothing_to_do_inside_the_venv(dl, tmp_path):
    (tmp_path / ".venv").mkdir()
    act = dl.guard_action(["status"], {}, str(tmp_path / ".venv"), tmp_path, "linux", is_file=lambda p: True)
    assert act == ("here", ["status"])


def test_escape_flag_and_variable(dl, tmp_path):
    never = lambda p: pytest.fail("the escape must not look for .venv")  # noqa: E731
    assert dl.guard_action(["preflight", "--no-venv"], {}, "/usr", tmp_path, "linux", is_file=never) == \
        ("here", ["preflight"])
    assert dl.guard_action(["preflight"], {dl.NO_VENV_ENV: "1"}, "/usr", tmp_path, "win32", is_file=never) == \
        ("here", ["preflight"])


def test_missing_venv(dl, tmp_path):
    act = dl.guard_action(["start"], {}, "/usr", tmp_path, "linux", is_file=lambda p: False)
    assert act[0] == "missing" and "python scripts/bootstrap.py" in act[1]
    assert len(act[1].splitlines()) == 1


def test_missing_venv_from_a_real_run(tmp_path):
    # a copy of the script in a repository without .venv, run with this interpreter: one line, exit 1
    (tmp_path / "scripts").mkdir()
    (tmp_path / "scripts" / "demo_live.py").write_text(SCRIPT.read_text(encoding="utf-8"), encoding="utf-8")
    p = subprocess.run([sys.executable, str(tmp_path / "scripts" / "demo_live.py"), "status"], cwd=tmp_path,
                       capture_output=True, text=True, timeout=60, env={k: v for k, v in os.environ.items() if k != "CTM_DEMO_NO_VENV"})
    assert p.returncode == 1 and not p.stdout
    assert p.stderr.strip().splitlines() == [p.stderr.strip()] and "python scripts/bootstrap.py" in p.stderr


class FakeChild:
    def __init__(self, code, interrupts=0):
        self.code, self.interrupts, self.waits = code, interrupts, 0

    def wait(self):
        self.waits += 1
        if self.interrupts:
            self.interrupts -= 1
            raise KeyboardInterrupt
        return self.code


def test_windows_passes_the_exit_status_through(dl):
    seen = {}

    def popen(cmd, env):
        seen.update(cmd=cmd, env=env)
        return child

    child = FakeChild(3)
    assert dl.rerun(["py", "demo_live.py", "status"], {"A": "1"}, "win32", popen=popen) == 3
    assert seen == {"cmd": ["py", "demo_live.py", "status"], "env": {"A": "1"}}  # streams inherited: no pipes
    child = FakeChild(0, interrupts=2)  # Ctrl+C: the child gets it from the console; the parent waits for it
    assert dl.rerun(["py"], {}, "win32", popen=popen) == 0 and child.waits == 3


def test_posix_replaces_the_process(dl):
    calls = []

    def execve(path, args, env):
        calls.append((path, args, env))
        raise SystemExit(0)  # a real exec never returns

    with pytest.raises(SystemExit):
        dl.rerun(["/r/.venv/bin/python", "demo_live.py", "start"], {"A": "1"}, "linux", execve=execve,
                 popen=lambda *a, **k: pytest.fail("no child process on POSIX"))
    assert calls == [("/r/.venv/bin/python", ["/r/.venv/bin/python", "demo_live.py", "start"], {"A": "1"})]


def test_children_use_the_venv_python(dl):
    vpy = dl.venv_python(dl.REPO)
    assert dl.PY == (str(vpy) if vpy.is_file() else sys.executable)
    assert dl.CAPPED[0] == dl.PY


def test_old_grammar_up_to_the_guard():
    # an older interpreter must parse the file and reach the guard, so no newer syntax may come before it
    src = SCRIPT.read_text(encoding="utf-8")
    head = src.split("# --- end of the .venv block")[0]
    ast.parse(head, feature_version=(3, 7))
    ast.parse(src, feature_version=(3, 7))
