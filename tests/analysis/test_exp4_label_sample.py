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


@pytest.mark.parametrize("script", ["exp4_label_sample.py", "exp4_translatable.py", "exp6_registry_charts.py"])
def test_captions_are_written_outside_the_repository_docs(script):
    """The figure scripts write their caption text next to the experiment's numbers under data/processed/
    (git-ignored); only the figures themselves go to docs/figures/."""
    spec = importlib.util.spec_from_file_location(f"captions_{script[:-3]}", REPO / "scripts" / script)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    cap = Path(m.CAPTIONS).resolve()
    assert cap.is_relative_to(REPO / "data" / "processed") and cap.name.startswith("captions_exp")
    assert "docs" not in cap.relative_to(REPO).parts
    src = (REPO / "scripts" / script).read_text(encoding="utf-8")
    assert '"captions_exp' not in src.replace(f'/ "{cap.name}"', "")      # no other caption path in the script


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


# ------------------------------------------------------------------------------------------------ registry subsample
def _registry(n=500):
    return pd.DataFrame({"row_pos": range(0, 3 * n, 3), "criterion_id": [f"c{i}" for i in range(n)],
                         "nct_id": [f"NCT{i % 40:03d}" for i in range(n)], "polarity": "inclusion",
                         "text": [f"criterion {i % 450}" for i in range(n)],
                         "text_hash": [f"h{i % 450:04d}" for i in range(n)],
                         "year": [2000 + i % 27 for i in range(n)], "gmask": 1, "interventional": True})


def test_subsample_is_fixed_nested_and_not_file_order(mod):
    s = _registry()
    a, b = mod.draw_registry_sub(s, 200), mod.draw_registry_sub(s, 200)
    assert list(a["row_pos"]) == list(b["row_pos"]) and a["row_pos"].is_unique
    big = mod.draw_registry_sub(s, 300)
    assert list(big["row_pos"][:200]) == list(a["row_pos"])                # nested: extension keeps the rows
    assert not a["row_pos"].is_monotonic_increasing                         # random order, not file order
    assert a["row_pos"].max() > 0.8 * s["row_pos"].max()                     # spread over the whole file
    ia, ib = mod.sub_items(a), mod.sub_items(big)
    assert list(ib["text_hash"][:len(ia)]) == list(ia["text_hash"])         # items: a prefix
    ra, _ = mod.build_groups(ia.assign(context="T | conditions: X"), "v2")
    rb, _ = mod.build_groups(ib.assign(context="T | conditions: X"), "v2")
    full = len(ia) // 10                                                      # every full group of 10 is unchanged
    assert [r.request_id for r in ra[:full]] == [r.request_id for r in rb[:full]]
    with pytest.raises(SystemExit, match="larger than"):
        mod.draw_registry_sub(s, 501)


def test_full_admission_or_nothing(mod):
    assert mod.EST_USD_PER_REQUEST["v2"] * 1.5 == pytest.approx(0.0024)
    room = 28.068436 - 26.083440
    assert mod.check_full_admission(795, 28.068436, 26.083440, "v2") == pytest.approx(1.908)
    assert int(room // 0.0024) == 827
    mod.check_full_admission(827, 28.068436, 26.083440, "v2")
    with pytest.raises(SystemExit, match="tail of the set unsent"):
        mod.check_full_admission(828, 28.068436, 26.083440, "v2")
    with pytest.raises(SystemExit, match="tail of the set unsent"):           # the full registry sample
        mod.check_full_admission(2836, 28.068436, 26.083440, "v2")


def test_registry_sub_needs_v2_gate(mod, tmp_path):
    (tmp_path / "agreement.json").write_text(json.dumps({"binary_rule_agreement": 0.7725, "gate_passed": False}))
    with pytest.raises(SystemExit, match="did not pass the gate"):
        mod.main(["run", "--set", "registry_sub", "--max-usd", "28.0"])
    with pytest.raises(SystemExit, match="no agreement report"):
        mod.main(["run", "--set", "registry_sub", "--prompt-version", "v2", "--max-usd", "28.0"])
    with pytest.raises(SystemExit, match="above the limit"):
        mod.main(["run", "--set", "registry_sub", "--prompt-version", "v2", "--max-usd", "28.07"])


def _dry_setup(mod, tmp_path, monkeypatch, ledger_usd):
    ledger = tmp_path / "ledger.jsonl"
    ledger.write_text(json.dumps({"usd": ledger_usd, "purpose": "x"}) + "\n" +
                      json.dumps({"usd": 0.0003, "purpose": "exp4:label:check2_v2"}) + "\n")
    cat = tmp_path / "catalogue.txt"
    cat.write_text("C1 Type 2 diabetes\nL1 HbA1c\n")
    monkeypatch.setattr(mod, "LEDGER", ledger)
    monkeypatch.setattr(mod, "CATALOGUE", cat)
    (tmp_path / "agreement_check2_v2.json").write_text(json.dumps({"binary_rule_agreement": 0.8525,
                                                                   "gate_passed": True}))
    rows = mod.draw_registry_sub(_registry(60), 25).assign(context="Trial | conditions: Asthma")
    rows.to_parquet(tmp_path / "registry_sub.parquet", index=False)
    return ledger, mod.sub_items(rows)


def test_dry_run_sends_everything_and_books_nothing(mod, tmp_path, monkeypatch):
    ledger, items = _dry_setup(mod, tmp_path, monkeypatch, 26.0)
    before = ledger.read_bytes()
    rc = mod.main(["run", "--set", "registry_sub", "--prompt-version", "v2", "--max-usd", "28.0", "--dry-run",
                   "--batch-requests", "1000"])
    assert rc == 0 and ledger.read_bytes() == before
    assert not (tmp_path / "batches").exists() and not list(tmp_path.glob("labels_*.csv"))
    assert -(-len(items) // 10) == 3


def test_dry_run_refused_when_room_is_short(mod, tmp_path, monkeypatch):
    _dry_setup(mod, tmp_path, monkeypatch, 27.995)                            # room 0.005 < 3 x 0.0024
    with pytest.raises(SystemExit, match="tail of the set unsent"):
        mod.main(["run", "--set", "registry_sub", "--prompt-version", "v2", "--max-usd", "28.0", "--dry-run"])


def test_answered_qkeys(mod, tmp_path):
    d = tmp_path / "b"
    d.mkdir()
    (d / "msgbatch_x.json").write_text(json.dumps({"requests": {"c1": {"qkey": "k1"}, "c2": {"qkey": "k2"}},
                                                   "answers": {"c1": {}}}))
    assert mod.answered_qkeys(d) == {"k1"}


# ------------------------------------------------------------------------------------------------ planned analysis
def test_corrected_share_formula_and_interval(mod):
    sens, fpr = 96 / 133, 22 / 267
    r = mod.corrected_share(2467, 10_000)
    assert r["raw_share"] == 0.2467
    assert r["corrected_share"] == pytest.approx((0.2467 - fpr) / (sens - fpr), abs=1e-4)
    lo, hi = r["corrected_ci95"]
    assert lo < r["corrected_share"] < hi and r["draws"] == 10_000 and r["draws_without_estimate"] == 0
    assert r["corrected_half_width"] > 0.045                                    # check2's 400 texts dominate
    assert mod.corrected_share(2467, 10_000) == r                               # fixed seed
    assert r["contains_classifier_estimate"] and r["overlaps_classifier_range"]
    # a share below the false-positive rate is truncated at 0
    z = mod.corrected_share(50, 1000)
    assert z["corrected_share"] == 0.0 and z["corrected_ci95"][0] == 0.0
    # perfect rates: the corrected share equals the raw share
    p = mod.corrected_share(300, 1000, sens=(100, 100), fpr=(0, 100))
    assert p["corrected_share"] == 0.3 and p["corrected_half_width"] < 0.04


def test_statement_follows_the_fixed_rule(mod):
    wide = {"corrected_share": 0.26, "corrected_ci95": [0.20, 0.31], "wide": True,
            "contains_classifier_estimate": True, "overlaps_classifier_range": True}
    assert "does not sharpen the estimate" in mod.statement(wide)
    narrow = dict(wide, corrected_ci95=[0.23, 0.29], wide=False)
    assert mod.statement(narrow).endswith("consistent with the classifier's estimate.")
    off = dict(narrow, corrected_share=0.40, corrected_ci95=[0.37, 0.43], contains_classifier_estimate=False,
               overlaps_classifier_range=False)
    assert "disagree" in mod.statement(off)


def test_planned_analysis_on_synthetic_rows(mod):
    n = 4000
    rng = __import__("numpy").random.default_rng(1)
    labels = rng.choice(["rule_full", "rule_partial", "text", "human"], size=n, p=[0.2, 0.1, 0.4, 0.3]).astype(object)
    labels[:40] = None                                                          # 40 rows without a usable label
    years = [2001 + i % 26 for i in range(n)]
    years[:100] = [2005] * 100
    rows = pd.DataFrame({"label": labels, "year": years})
    res = mod.planned_analysis(rows)
    assert res["rows_in_subsample"] == n and res["rows_without_label"] == 40 and res["rows_with_usable_label"] == n - 40
    k = int(pd.Series(labels[40:]).isin(["rule_full", "rule_partial"]).sum())
    assert res["all"]["labeller_rule_rows"] == k and "statement" in res["all"]
    b = res["missing_bounds"]
    assert b["all_missing_not_rule"]["raw_share"] <= res["all"]["raw_share"] <= b["all_missing_rule"]["raw_share"]
    assert set(res["by_year_group"]) == {g for _, _, g in mod.YEAR_GROUPS}
    assert sum(v["rows"] for v in res["by_year_group"].values()) == n - 40


def test_plan_written_only_before_labels_and_with_check2_counts(mod, tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "PV", "v2")
    conv = ["rule_full"] * 133 + ["text"] * 267
    lab = ["rule_full"] * 96 + ["text"] * 37 + ["rule_partial"] * 22 + ["human"] * 245
    pd.DataFrame({"label_name": conv, "label": lab}).to_csv(tmp_path / "merged_check2_v2.csv", index=False)
    assert mod.main(["plan", "--prompt-version", "v2"]) == 0
    plan = json.loads((tmp_path / "analysis_plan_registry_sub_v2.json").read_text())
    assert plan["check2_counts"] == {"sensitivity": [96, 133], "false_positive_rate": [22, 267]}
    assert plan["fixed_before_registry_labels"] and plan["wide_if_half_width_above"] == 0.05
    (tmp_path / "labels_registry_sub_v2.csv").write_text("text_hash,polarity,label\n")
    with pytest.raises(SystemExit, match="already exist"):
        mod.main(["plan", "--prompt-version", "v2"])
    (tmp_path / "labels_registry_sub_v2.csv").unlink()
    pd.DataFrame({"label_name": conv, "label": ["text"] * 400}).to_csv(tmp_path / "merged_check2_v2.csv", index=False)
    with pytest.raises(SystemExit, match="differ from the fixed counts"):
        mod.main(["plan", "--prompt-version", "v2"])
    with pytest.raises(SystemExit, match="v1 failed"):
        mod.main(["plan"])
