"""The offline-vs-stream comparison helpers."""

from __future__ import annotations

from ctm.stream import compare


def _r(pid, nct, ts, f, t, fb, tb, trig="event", crit="c1", tc=0, **kw):
    return {"patient_id": pid, "nct_id": nct, "ts": ts, "from_status": f, "to_status": t, "from_blocking": fb,
            "to_blocking": tb, "trigger": trig, "criteria": crit, "event_id": kw.get("event_id"),
            "event_kind": None, "event_code": None, "to_confirm": tc}


def test_multiset_and_final_chain_ignore_row_order():
    rows = [_r("p", "N", 10, None, "possible", None, 3, "initial_load", None),
            _r("p", "N", 20, "possible", "ineligible", 3, 4),
            _r("p", "N", 20, "ineligible", "possible", 4, 2, "timer")]
    shuffled = [rows[2], rows[0], rows[1]]
    assert compare.change_multiset(rows) == compare.change_multiset(shuffled)
    assert compare.final_pairs(shuffled) == {("p", "N"): ("possible", 2)}
    rep = compare.compare_all(rows, shuffled, None, None)
    assert rep["identical"]


def test_final_chain_with_a_loop_inside_one_second():
    """timer: ineligible -> possible, event: possible -> ineligible, answer: ineligible(18) -> ineligible(17),
    all in one second: whatever the table order, the pair ends ineligible(17)."""
    import itertools

    rows = [_r("p", "N", 10, None, "ineligible", None, 18, "admission", None),
            _r("p", "N", 20, "ineligible", "possible", 18, 18, "timer"),
            _r("p", "N", 20, "possible", "ineligible", 18, 18, "event"),
            _r("p", "N", 20, "ineligible", "ineligible", 18, 17, "answer")]
    for perm in itertools.permutations(rows):
        assert compare.final_pairs(list(perm)) == {("p", "N"): ("ineligible", 17)}


def test_numpy_and_float_values_normalised():
    import numpy as np

    a = [_r("p", "N", np.int64(10), None, "possible", None, np.float64(3.0), crit=None)]
    b = [_r("p", "N", 10, None, "possible", None, 3, crit="")]
    assert compare.change_multiset(a) == compare.change_multiset(b)


def test_differences_reported():
    off = [_r("p", "N", 10, None, "possible", None, 3), _r("p", "M", 10, None, "eligible", None, 0)]
    st = [_r("p", "N", 10, None, "possible", None, 3)]
    rep = compare.compare_all(off, st, None, None)
    assert not rep["identical"]
    assert rep["status_changes"]["only_offline"] == 1 and rep["final_pairs"]["different"] == 1


def test_to_confirm_explanations():
    off = [_r("p", "N", 86400 * 5 + 10, "possible", "possible", 3, 2, tc=1),
           _r("p", "N", 86400 * 5 + 50, "possible", "possible", 2, 1, tc=1),
           _r("q", "N", 100, "possible", "ineligible", 2, 3, tc=None)]
    st = [dict(off[0], to_confirm=2), dict(off[1]), dict(off[2], to_confirm=1)]
    rep = compare.to_confirm_explained(off, st)
    assert rep["rows_with_other_to_confirm"] == 2 and rep["explained_by_same_day_changes"] == 2
    st[1] = dict(off[1], to_confirm=7)
    off2 = [off[1]]
    rep2 = compare.to_confirm_explained(off2, [st[1]])
    assert rep2["rows_with_other_to_confirm"] == 1 and rep2["explained_by_same_day_changes"] == 0


def test_counter_mapping_keys_match():
    metrics = {"strategies": {"all": {"ours_burst": {
        "evaluations_by_status": {"rule": 1, "text": 2, "unobservable": 3, "human": 4}, "llm_calls": 2,
        "timer_firings": 5, "trial_status_changes": 6},
        "initial_and_admission": {"evaluations_by_status": {"rule": 7, "text": 99, "unobservable": 8, "human": 9},
                                  "ours_judge_calls": 10}}},
        "engines": {"ours_burst": {**{k: 1 for k in compare.ENGINE_KEYS},
                                   "evaluations_by_status": {"rule": 1}, "evaluations_by_trigger": {"init": 1},
                                   "events_received": 12, "events_after_death": 2}}}
    o = compare.offline_counters(metrics)
    c = {"replay_evals_rule": 1, "replay_evals_text": 2, "replay_evals_unobservable": 3, "replay_evals_human": 4,
         "timer_evals": 5, "status_changes_reported": 6, "init_evals_rule": 7, "init_evals_unobservable": 8,
         "init_evals_human": 9, "init_evals_text": 4, "admit_evals_text": 6, "evals_rule": 1,
         "evals_trigger_init": 1, "events_received": 10, "events_after_death": 2,
         **{k: 1 for k in compare.ENGINE_KEYS}}
    s = compare.stream_counters(c)
    assert {k: v for k, v in o.items() if s.get(k) != v} == {}
    assert "init_admit_evals_text" not in o  # baselines' count, not ours
