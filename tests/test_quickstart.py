"""scripts/quickstart.py: runs on the fixtures alone and is deterministic for a seed."""

from __future__ import annotations

import importlib.util
import json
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


def test_bad_arguments():
    mod = _load()
    try:
        mod.main(["--patients", "0"])
    except SystemExit as e:
        assert e.code != 0
    else:
        raise AssertionError("--patients 0 accepted")
