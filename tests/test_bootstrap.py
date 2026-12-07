"""scripts/bootstrap.py: decisions, platform paths and failure messages, with a faked subprocess runner.

No test here creates a virtual environment, calls pip or touches the repository's own .venv: every command
goes to ``FakeRunner`` and the repository is a temporary folder.
"""

from __future__ import annotations

import ast
import argparse
import importlib.util
import json
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "bootstrap.py"


@pytest.fixture(scope="module")
def bs():
    spec = importlib.util.spec_from_file_location("bootstrap", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeRunner:
    """Answers commands by what they contain; records every call. ``-m venv`` makes a fake venv folder."""

    def __init__(self, bs, platform="linux", base="3.13.5", base_ok=True, venv_version="3.13.5", ctm_file=None,
                 fail=None):
        self.bs, self.platform, self.calls = bs, platform, []
        self.base, self.base_ok, self.venv_version, self.ctm_file = base, base_ok, venv_version, ctm_file
        self.fail = fail or {}  # substring of the command -> (returncode, lines)

    def __call__(self, cmd, cwd, stream=False):
        cmd = [str(c) for c in cmd]
        line = " ".join(cmd)
        self.calls.append(line)
        for key, (rc, lines) in self.fail.items():
            if key in line:
                return self.bs.Result(rc, list(lines))
        if line.endswith(self.bs.BASE_PROBE):
            return self.bs.Result(0 if self.base_ok else 1,
                                  [self.base] + ([] if self.base_ok else ["ModuleNotFoundError: No module named 'ensurepip'"]))
        if "-m venv" in line:
            venv = Path(cmd[-1])
            py = self.bs.venv_python_path(venv, self.platform)
            py.parent.mkdir(parents=True, exist_ok=True)
            py.write_text("")
            (venv / "pyvenv.cfg").write_text("home = somewhere\n")
            return self.bs.Result(0, [])
        if line.endswith(self.bs.VENV_PROBE):
            return self.bs.Result(0, [self.venv_version])
        if line.endswith(self.bs.CTM_PROBE):
            return self.bs.Result(0, [self.ctm_file]) if self.ctm_file else \
                self.bs.Result(1, ["ModuleNotFoundError: No module named 'ctm'"])
        return self.bs.Result(0, ["ok"])

    def ran(self, part):
        return [c for c in self.calls if part in c]


def make_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    (repo / "src" / "ctm").mkdir(parents=True)
    (repo / "src" / "ctm" / "__init__.py").write_text("")
    (repo / "requirements.txt").write_text("pytest==9.2.0\n")
    (repo / "pyproject.toml").write_text("[project]\nname = 'ctm'\n")
    return repo


def args(**kw):
    return argparse.Namespace(**{"no_tests": False, "python": None, "recreate": False, **kw})


def boot(bs, repo, runner, platform="linux", env=None, prefix="/usr", **kw):
    return bs.Bootstrap(repo, args(**kw), runner, platform=platform, env=env or {}, running_prefix=prefix)


# --- arguments, platform, formatting ---------------------------------------------------------------------------


def test_arguments(bs):
    a = bs.parse_args([])
    assert (a.no_tests, a.python, a.recreate) == (False, None, False)
    a = bs.parse_args(["--no-tests", "--python", "/usr/bin/python3.13", "--recreate"])
    assert (a.no_tests, a.python, a.recreate) == (True, "/usr/bin/python3.13", True)
    with pytest.raises(SystemExit):
        bs.parse_args(["--bogus"])


def test_parses_with_old_grammar(bs):
    # the version check must be reachable on older interpreters, so the file may not use newer syntax
    ast.parse(SCRIPT.read_text(encoding="utf-8"), feature_version=(3, 7))


def test_venv_python_path(bs):
    v = Path("r") / ".venv"
    assert bs.venv_python_path(v, "win32") == v / "Scripts" / "python.exe"
    assert bs.venv_python_path(v, "linux") == v / "bin" / "python"
    assert bs.venv_python_path(v, "darwin") == v / "bin" / "python"


def test_shell_command_per_shell(bs):
    parts = ["VENV_PY", "scripts/demo_live.py", "start"]
    assert bs.shell_command(parts, "win32", {}) == ".venv\\Scripts\\python scripts\\demo_live.py start"
    assert bs.shell_command(parts, "win32", {"MSYSTEM": "MINGW64"}) == ".venv/Scripts/python scripts/demo_live.py start"
    assert bs.shell_command(parts, "linux", {}) == ".venv/bin/python scripts/demo_live.py start"
    assert bs.shell_command(parts, "darwin", {}) == ".venv/bin/python scripts/demo_live.py start"
    assert bs.shell_command(["VENV_PY", "-m", "pytest", "-q"], "win32", {}) == ".venv\\Scripts\\python -m pytest -q"


def test_show_cmd_quotes_spaces(bs):
    assert bs.show_cmd(["C:/Program Files/py.exe", "-m", "pip"], "win32") == '"C:/Program Files/py.exe" -m pip'
    assert bs.show_cmd(["/opt/my py/python", "-c", "x"], "linux") == "'/opt/my py/python' -c x"


def test_fmt_secs_and_versions(bs):
    assert bs.fmt_secs(4.25) == "4.2 s" or bs.fmt_secs(4.25) == "4.3 s"
    assert bs.fmt_secs(125) == "2 min 05 s"
    assert bs.parse_version("3.13.5\n") == (3, 13, 5)
    assert bs.parse_version("Traceback (most recent call last):") is None


# --- decisions -------------------------------------------------------------------------------------------------


def test_decide_venv(bs):
    V = bs.VenvInfo
    ok = V(True, True, True, (3, 13, 5), True)
    assert bs.decide_venv(V(False), False, False)[0] == "create"
    assert bs.decide_venv(ok, False, False) == ("reuse", "Python 3.13.5")
    assert bs.decide_venv(ok, True, False)[0] == "recreate"
    cases = [
        (V(True), False, False, "not a virtual environment"),
        (V(True), True, False, "not a virtual environment"),  # never deletes a folder it did not make
        (ok, True, True, "cannot delete"),
        (V(True, True, False), False, False, "another operating system"),
        (V(True, True, True, None, False, "error"), False, False, "moved, upgraded or uninstalled"),
        (V(True, True, True, (3, 11, 9), True), False, False, "Python 3.11.9"),
        (V(True, True, True, (3, 13, 5), False), False, False, "no pip"),
    ]
    for info, recreate, inside, words in cases:
        with pytest.raises(bs.StepFailed) as e:
            bs.decide_venv(info, recreate, inside)
        assert words in e.value.what, (info, words)
        assert e.value.fix


def test_install_needed(bs, tmp_path):
    repo = make_repo(tmp_path)
    now = bs.current_stamp(repo, (3, 13, 5))
    inside = str(repo / "src" / "ctm" / "__init__.py")
    assert bs.install_needed(None, now, inside, repo)[0] is True
    assert bs.install_needed(dict(now), now, inside, repo) == (False, "up to date")
    assert bs.install_needed(dict(now, python="3.12.1"), now, inside, repo) == \
        (True, "changed since the last install: python")
    assert bs.install_needed(dict(now), now, None, repo)[0] is True
    assert bs.install_needed(dict(now), now, str(tmp_path / "other" / "ctm" / "__init__.py"), repo) == \
        (True, "ctm imports from another checkout")
    (repo / "requirements.txt").write_text("pytest==9.3.0\n")
    assert bs.current_stamp(repo, (3, 13, 5))["requirements.txt"] != now["requirements.txt"]


def test_diagnose(bs):
    d = bs.diagnose
    assert "python3.12-venv" in d("venv", ["The virtual environment was not created successfully because "
                                           "ensurepip is not available."], {"xy": "3.12"})
    assert "could not reach the package index" in d("packages", [
        "WARNING: Retrying ... NewConnectionError('Failed to establish a new connection')",
        "ERROR: No matching distribution found for pytest==9.2.0"])
    assert "no release for Python 3.14" in d("packages", ["ERROR: No matching distribution found for x==1"],
                                             {"xy": "3.14"})
    assert "compiled" in d("packages", ["error: subprocess-exited-with-error"], {"xy": "3.14"})
    assert "disk is full" in d("packages", ["OSError: [Errno 28] No space left on device"])
    assert "locked" in d("packages", ["ERROR: [WinError 32] The process cannot access the file"])
    assert "-x" in d("tests", ["FAILED tests/x.py::test_y - Permission denied"], {"vpy": ".venv/bin/python"})
    assert "--recreate" in d("tests", ["No module named pytest"])
    assert "quickstart" in d("quickstart", ["boom"])
    assert d("packages", ["something else"]).startswith("read pip's message")


# --- whole runs with the fake runner ---------------------------------------------------------------------------


def test_first_run_then_rerun_skips_install(bs, tmp_path, capsys):
    repo = make_repo(tmp_path)
    r1 = FakeRunner(bs)
    assert boot(bs, repo, r1).run() == 0
    assert len(r1.ran("-m venv")) == 1
    assert [c.split(" -m pip install ")[1] for c in r1.ran("-m pip install")] == ["-r requirements.txt", "-e .[dev]"]
    assert len(r1.ran("-m pytest -q")) == 1 and len(r1.ran("scripts/quickstart.py")) == 1
    stamp = json.loads((repo / ".venv" / bs.STAMP_NAME).read_text())
    assert stamp["python"] == "3.13.5"
    out = capsys.readouterr().out
    for n in range(1, 6):
        assert f"[{n}/5]" in out
    assert "created, Python 3.13.5" in out and "installed" in out and "Set up in" in out
    assert "  python scripts/demo_live.py preflight " in out  # the script finds .venv itself

    # second run: .venv reused, nothing installed, tests and quickstart run again
    r2 = FakeRunner(bs, ctm_file=str(repo / "src" / "ctm" / "__init__.py"))
    assert boot(bs, repo, r2).run() == 0
    assert not r2.ran("-m venv") and not r2.ran("pip install")
    assert len(r2.ran("-m pytest")) == 1
    assert "reused, Python 3.13.5" in capsys.readouterr().out

    # a changed requirements.txt installs again
    (repo / "requirements.txt").write_text("pytest==9.3.0\n")
    r3 = FakeRunner(bs, ctm_file=str(repo / "src" / "ctm" / "__init__.py"))
    assert boot(bs, repo, r3, no_tests=True).run() == 0
    assert len(r3.ran("pip install")) == 2 and not r3.ran("-m pytest")
    assert "skipped (--no-tests)" in capsys.readouterr().out


def test_windows_paths_in_commands_and_summary(bs, tmp_path, capsys):
    repo = make_repo(tmp_path)
    r = FakeRunner(bs, platform="win32")
    assert boot(bs, repo, r, platform="win32").run() == 0
    assert all("Scripts" in c and "python.exe" in c for c in r.ran("-m pip install"))
    out = capsys.readouterr().out
    assert ".venv\\Scripts\\python -m pytest -q" in out
    assert "  python scripts/demo_live.py start " in out


def test_pip_failure_message(bs, tmp_path):
    repo = make_repo(tmp_path)
    lines = [f"Collecting pkg{i}" for i in range(60)] + [
        "WARNING: Retrying (Retry(total=0)) after connection broken by 'NewConnectionError(...)'",
        "ERROR: Could not find a version that satisfies the requirement confluent-kafka==2.16.2",
        "ERROR: No matching distribution found for confluent-kafka==2.16.2"]
    r = FakeRunner(bs, fail={"-r requirements.txt": (1, lines)})
    with pytest.raises(bs.StepFailed) as e:
        boot(bs, repo, r).run()
    text = bs.failure_text(e.value, "linux")
    assert "FAILED: pip install -r requirements.txt failed" in text
    assert "command: " in text and "-m pip install -r requirements.txt" in text
    assert "No matching distribution found for confluent-kafka" in text  # pip's own error is shown
    assert f"({bs.TAIL_LINES} of {len(lines)})" in text and "Collecting pkg0" not in text
    assert "could not reach the package index" in text
    assert not (repo / ".venv" / bs.STAMP_NAME).exists()  # a failed install is not recorded


def test_old_base_python(bs, tmp_path):
    with pytest.raises(bs.StepFailed) as e:
        boot(bs, make_repo(tmp_path), FakeRunner(bs, base="3.11.9")).run()
    assert "Python 3.11.9" in e.value.what and "3.12 or newer" in e.value.what


def test_base_without_venv_module(bs, tmp_path):
    with pytest.raises(bs.StepFailed) as e:
        boot(bs, make_repo(tmp_path), FakeRunner(bs, base="3.12.3", base_ok=False)).run()
    assert "cannot create virtual environments" in e.value.what
    assert "sudo apt install python3.12-venv" in e.value.fix


def test_python_option(bs, tmp_path):
    repo = make_repo(tmp_path)
    with pytest.raises(bs.StepFailed) as e:
        boot(bs, repo, FakeRunner(bs), python=str(tmp_path / "missing" / "python")).run()
    assert "no such interpreter" in e.value.what
    exe = tmp_path / "py313"
    exe.write_text("")
    r = FakeRunner(bs)
    assert boot(bs, repo, r, python=str(exe), no_tests=True).run() == 0
    assert r.calls[0].startswith(str(exe)) and r.ran(f"{exe} -m venv")


def test_unusable_venv_and_recreate(bs, tmp_path, capsys):
    repo = make_repo(tmp_path)
    venv = repo / ".venv"
    venv.mkdir()
    (venv / "pyvenv.cfg").write_text("home = gone\n")
    py = bs.venv_python_path(venv, "linux")
    py.parent.mkdir()
    py.write_text("")
    broken = FakeRunner(bs, fail={bs.VENV_PROBE: (1, ["No Python at '/old/python3.12'"])})
    with pytest.raises(bs.StepFailed) as e:
        boot(bs, repo, broken).run()
    assert "moved, upgraded or uninstalled" in e.value.what and "--recreate" in e.value.fix
    assert venv.exists() and not broken.ran("-m venv")  # nothing deleted without --recreate

    (venv / "leftover").write_text("x")
    r = FakeRunner(bs)
    assert boot(bs, repo, r, recreate=True, no_tests=True).run() == 0
    assert not (venv / "leftover").exists() and len(r.ran("-m venv")) == 1
    assert "re-created" in capsys.readouterr().out

    with pytest.raises(bs.StepFailed) as e:  # never deletes the venv it is running from
        boot(bs, repo, FakeRunner(bs), prefix=str(venv), recreate=True).run()
    assert "cannot delete" in e.value.what and venv.exists()


def test_test_failure_message(bs, tmp_path):
    r = FakeRunner(bs, fail={"-m pytest -q": (1, ["FAILED tests/test_x.py::test_y", "1 failed, 10 passed"])})
    with pytest.raises(bs.StepFailed) as e:
        boot(bs, make_repo(tmp_path), r).run()
    text = bs.failure_text(e.value, "linux")
    assert "FAILED: the test suite failed" in text and "1 failed, 10 passed" in text
    assert ".venv/bin/python -m pytest -q -x" in text


def test_main_reports_failure_without_traceback(bs, capsys, monkeypatch):
    def fail_run(self):
        raise bs.StepFailed("something broke", "do the fix", ["python", "-m", "pip"], ["last line"])

    monkeypatch.setattr(bs.Bootstrap, "run", fail_run)
    assert bs.main([], runner=lambda *a, **k: None) == 1
    err = capsys.readouterr().err
    assert "FAILED: something broke" in err and "likely fix: do the fix" in err and "Traceback" not in err
