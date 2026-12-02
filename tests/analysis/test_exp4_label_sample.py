"""Guards and sampling of scripts/exp4_label_sample.py (no network, no paid call, no project data)."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pandas as pd
import pytest

REPO = Path(__file__).resolve().parents[2]


@pytest.fixture()
def mod(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("exp4_label_sample_t", REPO / "scripts" / "exp4_label_sample.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    monkeypatch.setattr(m, "OUT", tmp_path)
    monkeypatch.setattr(m, "PV", "v1")
    return m


def test_spend_limit_unchanged(mod):
    assert abs(mod.START_LEDGER_USD + mod.STEP_CAP_USD - 28.068436) < 1e-9
    mod.check_spend_limit(28.068436)                                  # at the limit: allowed
    for argv in (["run", "--set", "check2", "--prompt-version", "v2", "--max-usd", "28.07"],
                 ["run", "--set", "check", "--max-usd", "28.0685"],
                 ["run", "--set", "registry", "--prompt-version", "v2", "--max-usd", "40"]):
        with pytest.raises(SystemExit, match="above the limit"):
            mod.main(argv)


def test_registry_run_needs_a_passed_gate(mod, tmp_path):
    with pytest.raises(SystemExit, match="no agreement report"):
        mod.main(["run", "--set", "registry", "--prompt-version", "v2", "--max-usd", "28.0"])
    # v1 failed its gate: its report says so, and the registry run is refused
    (tmp_path / "agreement.json").write_text(json.dumps({"binary_rule_agreement": 0.7725, "gate_passed": False}))
    with pytest.raises(SystemExit, match="did not pass the gate"):
        mod.main(["run", "--set", "registry", "--max-usd", "28.0"])
    # a v2 report is looked up under its own name; a value below 0.85 is refused even if marked passed
    (tmp_path / "agreement_check2_v2.json").write_text(json.dumps({"binary_rule_agreement": 0.84, "gate_passed": True}))
    with pytest.raises(SystemExit, match="did not pass the gate"):
        mod.main(["run", "--set", "registry", "--prompt-version", "v2", "--max-usd", "28.0"])
    (tmp_path / "agreement_check2_v2.json").write_text(json.dumps({"binary_rule_agreement": 0.86, "gate_passed": True}))
    mod.check_gate_for_registry("v2")                                 # passes; nothing is sent here


def test_tags_and_paths(mod, tmp_path):
    assert mod.tag("check", "v1") == "check" and mod.tag("check2", "v2") == "check2_v2"
    assert mod.tag("registry", "v2") == "registry_v2"
    assert mod.agreement_path("check", "v1") == tmp_path / "agreement.json"
    assert mod.merged_path("check", "v1") == tmp_path / "check_merged.csv"
    assert mod.agreement_path("check2", "v2") == tmp_path / "agreement_check2_v2.json"
    assert mod.GATE_SET == {"v1": "check", "v2": "check2"} and mod.GATE_BINARY == 0.85
    assert mod.ITEMS_PER_REQUEST == {"v1": 40, "v2": 10} and mod.MAX_TOKENS == {"v1": 400, "v2": 1000}


def _frame(n=2000):
    labs = ["rule_full"] * 5 + ["text"] * 3 + ["human"] * 2
    return pd.DataFrame({"text_hash": [f"h{i:05d}" for i in range(n)], "label_name": [labs[i % 10] for i in range(n)],
                         "polarity": "inclusion", "text": "x", "nct_id": "NCT0", "source": "five"})


def test_draw_stratified_excludes_and_is_fixed(mod):
    d = _frame()
    first, alloc, _ = mod.draw_stratified(d, mod.SEED, "check", 100)
    assert len(first) == 100 and alloc.to_dict() == {"rule_full": 50, "text": 30, "human": 20}
    again, _, _ = mod.draw_stratified(d, mod.SEED, "check", 100)
    assert list(again["text_hash"]) == list(first["text_hash"])        # fixed seed -> same draw
    second, alloc2, nd = mod.draw_stratified(d, mod.SEED_CHECK2, "check2", 100, exclude=set(first["text_hash"]))
    assert nd == 1900 and not set(second["text_hash"]) & set(first["text_hash"])
    assert alloc2.to_dict() == {"rule_full": 50, "text": 30, "human": 20}
    assert mod.SEED_CHECK2 != mod.SEED


def test_build_groups_v2_uses_ten_items_and_context(mod):
    items = pd.DataFrame({"text_hash": [f"h{i}" for i in range(23)], "polarity": "exclusion",
                          "text": [f"criterion {i}" for i in range(23)], "nct_id": "NCT1",
                          "context": "Title | conditions: Asthma"})
    reqs, members = mod.build_groups(items, "v2")
    assert [len(members[r.request_id]) for r in reqs] == [10, 10, 3]
    assert "Title | conditions: Asthma" in reqs[0].criterion_text
    reqs1, members1 = mod.build_groups(items.drop(columns="context"), "v1")
    assert len(reqs1) == 1 and len(members1[reqs1[0].request_id]) == 23
    assert {r.request_id for r in reqs}.isdisjoint({r.request_id for r in reqs1})
