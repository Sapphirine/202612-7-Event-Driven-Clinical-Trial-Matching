"""Choosing the schema and the rule set of the web service (jobs/12_serve.py), and the rule-set check."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

from ctm.api.queries import Store
from ctm.api.settings import RULE_SETS, Settings, rule_set

REPO = Path(__file__).resolve().parents[2]
WEB = REPO / "web"


def _serve_module():
    spec = importlib.util.spec_from_file_location("serve12", REPO / "jobs" / "12_serve.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def test_named_rule_sets_match_the_stream_job():
    assert {"pilot_v2", "full_a_conv3", "full_a_cancer"} <= set(RULE_SETS)
    name, rules, trials = rule_set("full_a_conv3")
    assert name == "full_a_conv3"
    assert rules.as_posix().endswith("rules/full_a/criteria_rules.jsonl")
    assert trials.as_posix().endswith("rules/full_a/trials.json")
    assert rule_set(None)[0] == "pilot_v2"                     # default unchanged
    with pytest.raises(ValueError):
        rule_set("no_such_rule_set")


def test_rule_set_by_path(tmp_path):
    f = tmp_path / "criteria_rules.jsonl"
    f.write_text("", encoding="utf-8")
    name, rules, trials = rule_set(str(f))
    assert rules == f and trials == tmp_path / "trials.json"
    assert rule_set(str(f), trials=str(tmp_path / "t.json"))[2] == tmp_path / "t.json"


def test_serve_options(monkeypatch):
    monkeypatch.delenv("CTM_WEB_RULES", raising=False)
    monkeypatch.delenv("CTM_WEB_SCHEMA", raising=False)
    m = _serve_module()
    s = m.settings_from_args(m.parse(["--schema", "stream_judge_1000", "--rules", "full_a_conv3", "--port", "8899"]))
    assert (s.schema, s.events_schema, s.port, s.rules_name) == ("stream_judge_1000", "web_dev", 8899, "full_a_conv3")
    assert s.rules == RULE_SETS["full_a_conv3"][0] and s.trials == RULE_SETS["full_a_conv3"][1]
    s = m.settings_from_args(m.parse([]))
    assert (s.schema, s.rules_name) == ("web_dev", "pilot_v2")
    monkeypatch.setenv("CTM_WEB_RULES", "full_a_conv3")
    assert m.settings_from_args(m.parse([])).rules_name == "full_a_conv3"
    with pytest.raises(SystemExit):
        m.parse(["--schema"])


def test_explicit_paths_still_work():
    # scripts/demo_bundle.py serve passes the paths of the full rule set directly
    s = Settings.from_env(rules=RULE_SETS["full_a_conv3"][0], trials=RULE_SETS["full_a_conv3"][1])
    assert s.rules == RULE_SETS["full_a_conv3"][0] and s.rules_name == "full_a"


def test_rules_coverage_flags_a_wrong_rule_set():
    class Ref:
        rules = {"N1:inc:1": {}, "N1:exc:1": {}}

    s = Store(pool=None, settings=Settings(), ref=Ref())
    s.criteria_map = lambda conn: {"N1:inc:1": {}, "N1:exc:1": {}, "N2:inc:1": {}, "N3:inc:1": {}}
    cov = s.rules_coverage(None)
    assert cov == {"name": "pilot_v2", "criteria": 4, "in_rule_file": 2, "share": 0.5, "ok": False}
    s2 = Store(pool=None, settings=Settings(schema="other"), ref=Ref())
    s2.criteria_map = lambda conn: {"N1:inc:1": {}, "N1:exc:1": {}}
    assert s2.rules_coverage(None)["ok"] is True
    common = (WEB / "static" / "common.js").read_text(encoding="utf-8")
    assert "ru.ok === false" in common and "Rule set mismatch" in common


def test_dashboard_refresh_shows_freshness_and_errors():
    js = (WEB / "static" / "dashboard.js").read_text(encoding="utf-8")
    html = (WEB / "index.html").read_text(encoding="utf-8")
    assert 'id="checked"' in html and 'id="ledger"' in html and 'id="pipe"' in html
    assert "data-since-commit" in js                  # the time since the last batch counts up between polls
    assert 'classList.add("stale")' in js             # errors dim the numbers instead of passing silently
    assert "visibilitychange" in js                   # a tab that comes back refreshes at once
    assert "if (inflight) return" in js               # never two polls at once
