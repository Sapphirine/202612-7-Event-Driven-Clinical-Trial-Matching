"""The counting replay: counted baselines equal executed ones; consistency; bookkeeping."""

from __future__ import annotations

from collections import Counter

import pytest

from ctm.replay.partition import B_STRATS, EVAL_STATUSES, STRATEGIES, Partition
from ctm.replay.rulesets import load_ruleset
from ctm.replay.runner import build_metrics, merge
from ctm.replay.source import load_patients
from ctm.replay.verify import compare


@pytest.fixture
def patients(dataset):
    return load_patients(dataset / "patients")


def ruleset(cfg):
    return load_ruleset(cfg.rules, cfg.trials, cfg.manifest)


VARIANTS = [  # (gate, lazy_text, untrack_at_death)
    ("window", False, False), ("now", False, True), ("now", True, True), ("none", True, False),
    ("window", True, True),
]


@pytest.mark.parametrize("gate,lazy,untrack", VARIANTS)
def test_counted_baselines_equal_executed(make_cfg, patients, gate, lazy, untrack):
    cfg = make_cfg(gate=gate, lazy_text=lazy, untrack_at_death=untrack)
    v = compare(cfg, ruleset(cfg), patients)
    assert v["events"] > 500 and v["bursts"] > 100
    bad = {S: {k: x for k, x in row.items() if x["executed"] != x["counted"]} for S, row in v["table"].items()}
    assert v["identical"], bad
    # the comparison is not vacuous
    t = v["table"]
    assert t["B1"]["evaluations_rule"]["executed"] > t["B2"]["evaluations_rule"]["executed"] > 0
    assert t["B1"]["results_changed"]["executed"] > 0
    assert t["B3"]["llm_dep_cache"]["executed"] > 0
    assert t["B2+cascade"]["llm_no_cache"]["executed"] < t["B2"]["llm_no_cache"]["executed"]
    assert t["B3"]["llm_record_cache"]["executed"] <= t["B3"]["llm_no_cache"]["executed"]
    assert t["ours_burst"]["timer_firings"]["executed"] > 0


@pytest.mark.parametrize("lazy", [False, True])
def test_consistency_zero_with_timers_and_mismatches_without(make_cfg, patients, lazy):
    on = Partition(make_cfg(lazy_text=lazy), ruleset(make_cfg()), patients).run()
    comp = Counter()
    mis = Counter()
    for c in on["consistency"]:
        comp.update(c["compared"])
        mis.update(c["mismatches"])
        assert c["trial_mismatches"] == 0 and c["event_vs_burst_mismatches"] == 0
    assert sum(comp.values()) > 1000 and comp["rule_time"] > 0
    assert not mis
    if lazy:
        assert sum(c["stale_skipped"] for c in on["consistency"]) > 0
    off = Partition(make_cfg(use_timers=False, lazy_text=lazy), ruleset(make_cfg()), patients).run()
    mis_off = Counter()
    for c in off["consistency"]:
        mis_off.update(c["mismatches"])
    assert mis_off["rule_time"] > 0
    assert mis_off["rule_static"] == 0 and mis_off["text"] == 0 and mis_off["unobservable"] == 0
    assert off["engine_b"]["timers_fired"] == 0 and on["engine_b"]["timers_fired"] > 0


def metrics_of(cfg, patients):
    rs = ruleset(cfg)
    m = merge([Partition(cfg, rs, patients).run()])
    return m, build_metrics(m, rs, cfg, run_name="t", n_patients=len(patients), workers=1, wall_s=1.0)


@pytest.mark.parametrize("lazy,untrack", [(False, False), (False, True), (True, True)])
def test_bookkeeping_adds_up(make_cfg, patients, lazy, untrack):
    cfg = make_cfg(lazy_text=lazy, untrack_at_death=untrack)
    m, met = metrics_of(cfg, patients)
    strat = met["strategies"]["all"]
    # baseline totals recomputed per criterion from pair exposure agree with the running totals
    check = met["triggered_only"]["all"]["_selfcheck_baseline_evaluations_from_exposure"]
    for S in B_STRATS:
        assert check[S] == strat[S]["evaluations_by_status"], S
    # orderings that must hold on any data
    assert strat["B1"]["evaluations"] >= strat["B2"]["evaluations"] >= strat["ours_burst"]["evaluations"] - \
        strat["ours_burst"]["timer_firings"]
    assert strat["ours_event"]["evaluations"] >= strat["ours_burst"]["evaluations"]
    for S in B_STRATS:
        v = strat[S]["llm_calls"]
        for casc in ("no_cascade", "cascade"):
            assert v[casc]["dep_cache"] <= v[casc]["record_cache"] <= v[casc]["no_cache"]
        for cache in ("no_cache", "record_cache", "dep_cache"):
            assert v["cascade"][cache] <= v["no_cascade"][cache]
    for S in ("B1", "B2"):  # every baseline sample follows a record change
        v = strat[S]["llm_calls"]
        assert v["no_cascade"]["record_cache"] == v["no_cascade"]["no_cache"]
    # with a dependency-keyed cache, a baseline asks the LLM as often as ours at the same granularity
    if not lazy:
        assert strat["B1"]["llm_calls"]["no_cascade"]["dep_cache"] == strat["ours_event"]["llm_calls"]
        assert strat["B2"]["llm_calls"]["no_cascade"]["dep_cache"] == strat["ours_burst"]["llm_calls"]
    else:  # ours releases deferred criteria as soon as a pair reopens; a baseline only at its next sample
        assert strat["B1"]["llm_calls"]["cascade"]["dep_cache"] <= strat["ours_event"]["llm_calls"]
        assert strat["B2"]["llm_calls"]["cascade"]["dep_cache"] <= strat["ours_burst"]["llm_calls"]
        tc = met["ours_text_counters"]["ours_burst"]
        assert tc["judge_calls"] + tc["judge_calls_avoided"] == tc["text_touches"]
        assert tc["judge_calls_avoided"] > 0 and tc["stale_marks"] > 0
    # LLM-call causes add up to ours' judge calls
    causes = met["llm_causes_ours_burst"]["all"]["by_cause"]
    ini = strat["initial_and_admission"]["ours_judge_calls"]
    assert sum(causes.values()) == strat["ours_burst"]["llm_calls"] + ini
    assert causes.get("touched_by_event", 0) > 0
    if lazy:
        assert causes.get("released_by_rule_change", 0) + causes.get("released_by_timer", 0) > 0
    aff = met["affordability"]["all"]["rows"]
    assert aff["ours_burst"]["calls"] > 0 and aff["ours_burst"]["usd_cloud"] >= 0
    assert met["common"]["all"]["tracked_pair_years"] > 0
    # candidate view covers every candidate pair
    el = met["eligibility"]["all"]
    assert sum(el["candidates_by_items_left"].values()) == el["candidates"]
    assert el["candidates"] + el["ruled_out"] == met["common"]["all"]["tracked_pairs_end"]
    if untrack:
        assert met["common"]["all"]["dropped_pairs"] > 0 and el["final_ineligible_deceased"] == 0
    # events after death are ignored and counted
    com = met["common"]["all"]
    assert com["events_after_death"] > 0
    assert m["engine_b"]["events_after_death"] == com["events_after_death"]
    # trigger stats cover every applied event
    kinds = met["trigger_stats"]["all"]["all_events"]
    assert kinds["events"] == com["events"]
    assert 0 < kinds["share_touching_nothing"] < 1
    # eligibility picture covers every tracked pair
    el = met["eligibility"]["all"]["final_status"]
    assert sum(el.values()) == com["tracked_pairs_end"]
    # staleness of B3 for events is between 0 and one day
    st = met["staleness"]["all"]["B3_event"]
    assert st["n"] == com["events"] and 0 < st["mean_hours"] < 24
    assert met["staleness"]["all"]["B1"]["n"] == strat["B1"]["results_changed"]


def test_gate_none_tracks_everything_and_window_tracks_less(make_cfg, patients):
    rs = ruleset(make_cfg())
    none = Partition(make_cfg(gate="none", untrack_at_death=False), rs, patients).run()
    win = Partition(make_cfg(gate="window", untrack_at_death=False), rs, patients).run()

    def pairs(r):
        return sum(n for (m, c, s, k), n in r["acc"].items() if k in ("initial_pairs", "admitted_pairs"))

    assert pairs(none) == len(patients) * len(rs.trials)
    assert 0 < pairs(win) < pairs(none)
    admitted = sum(n for (m, c, s, k), n in win["acc"].items() if k == "admitted_pairs")
    assert admitted > 0  # the gate opened mid-replay for someone
    ev = lambda r, S: sum(n for (m, c, s, k), n in r["acc"].items()  # noqa: E731
                          if s == S and k.startswith("evals_"))
    assert ev(win, "B1") < ev(none, "B1")


def test_dead_before_window_are_not_tracked(make_cfg, patients):
    cfg = make_cfg()
    p = Partition(cfg, ruleset(cfg), patients)
    p.run()
    for pid, st in p.eng_b.states.items():
        if st.death_ts is not None and st.death_ts <= p.w0:
            assert not p.eng_b.tracked[pid]
    assert any(st.death_ts is not None and st.death_ts <= p.w0 for st in p.eng_b.states.values())


@pytest.mark.parametrize("untrack", [False, True])
def test_month_limit_and_status_counts(make_cfg, patients, untrack):
    cfg = make_cfg(replay_months=("2016-11", "2018-04"), checkpoint_months=3, untrack_at_death=untrack)
    r = Partition(cfg, ruleset(cfg), patients).run()
    months = {m for (m, c, s, k) in r["acc"] if k == "events"}
    assert max(months) <= 17
    assert r["consistency"][-1]["t"] == 1525132800  # 2018-05-01, end of the limited replay
    # the status deltas add up to the final picture
    tot = Counter()
    for (m, c, s), n in r["sdelta"].items():
        tot[s] += n
    fin = Counter({s: n for (c, kind, s), n in r["final"].items() if kind == "status"})
    assert {k: v for k, v in tot.items() if v} == dict(fin)
    assert set(EVAL_STATUSES) == {"rule", "text", "unobservable", "human"}
