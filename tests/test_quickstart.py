"""scripts/quickstart.py: runs on the fixtures alone, with the standard library only, deterministic for a seed."""

from __future__ import annotations

import ast
import importlib.util
import io
import json
import os
import subprocess
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "quickstart.py"


def _load():
    spec = importlib.util.spec_from_file_location("quickstart", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _json_run(mod, capsys, *args) -> dict:
    assert mod.main(["--json", *args]) == 0
    res = json.loads(capsys.readouterr().out)
    res.pop("elapsed_s")
    return res


def test_json_is_deterministic_for_a_seed(capsys):
    mod = _load()
    a = _json_run(mod, capsys, "--patients", "6", "--seed", "3")
    b = _json_run(mod, capsys, "--patients", "6", "--seed", "3")
    assert a == b
    assert a["patients"] == 6 and a["events"] > 0 and a["mismatches"] == 0
    assert a["rules"] == {"criteria": 71, "trials": 7,
                          "by_status": {"not_patient": 3, "rule": 49, "text": 9, "unobservable": 10}}
    w = a["work"]
    assert 0 < w["criterion_evaluations_dependency_index"] < w["criterion_evaluations_recheck_all"]
    assert _json_run(mod, capsys, "--patients", "6", "--seed", "4") != a


def test_summary_text(capsys):
    mod = _load()
    runs = []
    for _ in range(2):
        assert mod.main(["--patients", "8", "--seed", "11"]) == 0
        runs.append([ln for ln in capsys.readouterr().out.splitlines() if not ln.startswith("Elapsed")])
    assert runs[0] == runs[1]
    text = "\n".join(runs[0])
    assert "Status changes" in text and "same status for every pair" in text
    assert "Ruled out" in text and "items left to confirm" in text


def test_next_block(capsys):
    mod = _load()
    assert mod.main(["--patients", "4", "--seed", "2"]) == 0
    text = capsys.readouterr().out
    summary, nxt = text.split("\nNext\n")
    assert "Check     same status for every pair" in summary
    assert "python scripts/bootstrap.py" in nxt and "demo_live.py preflight" in nxt and "docs/README.md" in nxt
    assert mod.main(["--patients", "4", "--seed", "2", "--no-next"]) == 0
    assert "\nNext\n" not in capsys.readouterr().out


def test_next_block_is_the_same_in_every_shell():
    nxt = _load().next_steps()
    for cmd in ("python scripts/bootstrap.py", "python scripts/demo_live.py preflight",
                "python scripts/demo_live.py start"):
        assert f"  {cmd} " in nxt
    assert "\\" not in nxt and ".venv/" not in nxt


def test_json_has_no_next_block(capsys):
    mod = _load()
    assert mod.main(["--json", "--patients", "3"]) == 0
    res = json.loads(capsys.readouterr().out)  # the whole output is one JSON document
    assert list(res) == ["seed", "rules", "patients", "deaths", "events", "visits", "window",
                         "pairs_tracked_at_start", "changes", "totals", "work", "mismatches", "elapsed_s"]


def _bare(*args, cwd, env=None):
    """The script with a bare interpreter: no site-packages (-S), no user site or environment (-I)."""
    return subprocess.run([sys.executable, "-I", "-S", str(SCRIPT), *args], cwd=cwd, env=env,
                          capture_output=True, text=True, timeout=120)


def test_runs_with_the_standard_library_only(tmp_path, capsys):
    # from another working directory, without any installed package: the promise of step 1 of the README
    p = _bare("--patients", "6", "--seed", "3", cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    assert "same status for every pair" in p.stdout and "\nNext\n" in p.stdout
    j = _bare("--json", "--patients", "6", "--seed", "3", cwd=tmp_path)
    assert j.returncode == 0, j.stderr
    bare = json.loads(j.stdout)
    bare.pop("elapsed_s")
    assert bare == _json_run(_load(), capsys, "--patients", "6", "--seed", "3")


def test_legacy_console_encoding(tmp_path):
    env = dict(os.environ, PYTHONIOENCODING="ascii")
    p = _bare("--patients", "3", cwd=tmp_path, env=env)
    assert p.returncode == 0, p.stderr
    mod = _load()
    buf = io.BytesIO()
    w = io.TextIOWrapper(buf, encoding="ascii")
    mod.safe_output(w)
    w.write("\u2265 3 months \u00e9")
    w.flush()
    assert buf.getvalue() == b"? 3 months ?"


def test_old_python_gets_one_plain_line(tmp_path):
    code = ("import runpy, sys; sys.version_info = (3, 11, 9, 'final', 0); "
            f"runpy.run_path({str(SCRIPT)!r}, run_name='__main__')")
    p = subprocess.run([sys.executable, "-I", "-S", "-c", code], cwd=tmp_path, capture_output=True, text=True,
                       timeout=60)
    assert p.returncode == 1
    assert p.stderr.strip().startswith("quickstart needs Python 3.12 or newer; this is Python 3.11.")
    assert "Traceback" not in p.stderr and len(p.stderr.strip().splitlines()) == 1 and not p.stdout


def test_parses_with_old_grammar():
    # the version check must be reachable on older interpreters, so the file may not use newer syntax
    ast.parse(SCRIPT.read_text(encoding="utf-8"), feature_version=(3, 7))


def test_bad_arguments():
    mod = _load()
    try:
        mod.main(["--patients", "0"])
    except SystemExit as e:
        assert e.code != 0
    else:
        raise AssertionError("--patients 0 accepted")
