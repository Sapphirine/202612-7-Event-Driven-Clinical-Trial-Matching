"""Compare the streaming result with the offline replay (``jobs/06_local_replay.py``).

Inputs are plain row dicts (from PostgreSQL, from the local simulator, or from
the offline ``status_changes.parquet``) and the offline ``metrics.json``.

What is compared
----------------
1. Status changes as a multiset of their canonical fields (patient, trial,
   simulated time, from/to status, from/to blocking, trigger, changed criteria
   without repeats, triggering event). ``to_confirm`` is compared separately: the offline replay
   reads it at the end of each engine call (several changes of one pair inside
   one call all get the last value), the stream records it right after each
   change; see :func:`to_confirm_explained`.
2. Final status of every pair: the end of each pair's change chain
   (status, blocking), offline vs stream.
3. Counters: the offline ``ours_burst`` numbers (replay evaluations by status,
   judge calls, timer evaluations, status changes, initial + admission
   evaluations) and the engine totals, vs the sums of the stream's per-key
   counters.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from typing import Any, Iterable, Mapping

CANON = ("patient_id", "nct_id", "ts", "from_status", "to_status", "from_blocking", "to_blocking", "trigger",
         "criteria", "event_id", "event_kind", "event_code")
ENGINE_KEYS = ("events_applied", "duplicate_events", "patients_added", "criterion_evaluations",
               "evaluations_changed", "judge_calls", "timers_scheduled", "timers_fired", "trial_status_updates",
               "status_changes", "text_touches", "stale_marks", "deferred_judge_calls", "pairs_dropped_at_death",
               "unknown_patient_events",
               # asynchronous judging (all 0 without it)
               "judge_requests_repeated", "judge_answers_reused", "answers_received", "answers_applied",
               "answers_stale", "answers_duplicate", "answers_untracked", "answers_unrequested")
STATUSES = ("rule", "text", "unobservable", "human")


def _norm(v):
    if v is None:
        return None
    if isinstance(v, float):
        if v != v:
            return None
        if v.is_integer():
            return int(v)
    if hasattr(v, "item"):  # numpy scalars
        return _norm(v.item())
    return v


def _criteria(v) -> str:
    """The changed-criteria list without repeats (first occurrence kept, so the first one stays first).

    The offline replay lists a criterion twice when its timer and an event of the same patient
    change it in the same second *within one engine call*; whether both land in one call there depends on
    other patients (its engine is shared: another patient's burst in that second fires the timer first).
    The stream lists it once. Repeats carry no information, so they are dropped on both sides.
    """
    return "|".join(dict.fromkeys(x for x in (v or "").split("|") if x))


def canon(r: Mapping[str, Any]) -> tuple:
    return tuple(_norm(r.get(k)) if k != "criteria" else _criteria(r.get(k)) for k in CANON)


def change_multiset(rows: Iterable[Mapping[str, Any]]) -> Counter:
    return Counter(canon(r) for r in rows)


def final_pairs(rows: Iterable[Mapping[str, Any]]) -> dict[tuple[str, str], tuple]:
    """End of each pair's change chain: {(pid, nct): (status, blocking)}.

    Rows of one pair at the same second are chained by from -> to (their order in
    a table may be lost), so the result does not depend on row order.
    """
    by: dict[tuple[str, str], list[tuple]] = defaultdict(list)
    for r in rows:
        by[(r["patient_id"], r["nct_id"])].append(
            (_norm(r["ts"]), _norm(r["from_status"]), _norm(r["from_blocking"]), _norm(r["to_status"]),
             _norm(r["to_blocking"])))
    out = {}
    for k, lst in by.items():
        lst.sort(key=lambda x: x[0])
        cur = None
        i = 0
        while i < len(lst):
            j = i
            while j < len(lst) and lst[j][0] == lst[i][0]:
                j += 1
            same = lst[i:j]
            # The rows of one second form a path from the current state (from -> to edges); the path may
            # loop (e.g. timer: ineligible -> possible, event: possible -> ineligible, answer: ineligible ->
            # ineligible with another count), so following edges in table order can stop early. Whatever the
            # order, the end of a path that uses every edge is fixed by the degrees: the one state entered
            # once more than left, or the start if every state is entered as often as left.
            start = cur or (None, None)
            bal: Counter = Counter()
            for x in same:
                bal[(x[1], x[2])] -= 1
                bal[(x[3], x[4])] += 1
            ends = [s for s, d in bal.items() if d == 1]
            starts = [s for s, d in bal.items() if d == -1]
            if len(ends) == 1 and starts == [start] and all(d in (-1, 0, 1) for d in bal.values()):
                cur = ends[0]
            elif not ends and not starts and any((x[1], x[2]) == start for x in same):
                cur = start
            else:  # not one path (should not happen): follow the chain in table order
                while same:
                    nxt = next((x for x in same if (x[1], x[2]) == (cur or (None, None))), None)
                    if nxt is None:
                        nxt = same[0]
                    same.remove(nxt)
                    cur = (nxt[3], nxt[4])
            i = j
        out[k] = cur
    return out


def to_confirm_explained(offline: list[Mapping], stream: list[Mapping]) -> dict:
    """Rows equal on the canonical fields but with another ``to_confirm``; are they all explained?

    Explained = in the offline table the same pair has another change in the
    same simulated day (so the offline value was read after a later change of
    that call), or the offline value is empty because the pair was no longer
    tracked at the end of that call (death with ``untrack_at_death``).
    """
    off = defaultdict(list)
    for r in offline:
        off[canon(r)].append(_norm(r["to_confirm"]))
    st = defaultdict(list)
    for r in stream:
        st[canon(r)].append(_norm(r["to_confirm"]))
    per_pair_day = Counter((r["patient_id"], r["nct_id"], int(_norm(r["ts"])) // 86400) for r in offline)
    differ = explained = 0
    examples = []
    for k, a in off.items():
        b = st.get(k, [])
        if sorted(a, key=lambda x: (x is None, x)) != sorted(b, key=lambda x: (x is None, x)):
            n = max(len(a), len(b))
            differ += n
            if per_pair_day[(k[0], k[1], int(k[2]) // 86400)] > 1 or (a and all(x is None for x in a)):
                # same-day change of the pair, or the pair was dropped at death in that call (offline: None)
                explained += n
            elif len(examples) < 5:
                examples.append({"change": k, "offline": a, "stream": b})
    return {"rows_with_other_to_confirm": differ, "explained_by_same_day_changes": explained,
            "unexplained_examples": examples}


def offline_counters(metrics: Mapping[str, Any]) -> dict[str, int]:
    """The numbers of the offline run that the stream must reproduce."""
    s = metrics["strategies"]["all"]["ours_burst"]
    ini = metrics["strategies"]["all"]["initial_and_admission"]
    eng = metrics["engines"]["ours_burst"]
    out = {f"replay_evals_{k}": s["evaluations_by_status"][k] for k in STATUSES}
    out["replay_judge_calls"] = s["llm_calls"]
    out["timer_evals"] = s["timer_firings"]
    out["status_changes_reported"] = s["trial_status_changes"]
    for k in STATUSES:
        if k != "text":  # offline "text" here counts every text criterion of an admitted pair (what a
            # baseline without cascade asks); ours is ours_judge_calls below
            out[f"init_admit_evals_{k}"] = ini["evaluations_by_status"][k]
    out["init_admit_judge_calls"] = ini["ours_judge_calls"]
    for k in ENGINE_KEYS:
        out[f"engine_{k}"] = eng.get(k, 0)
    for k, v in eng["evaluations_by_status"].items():
        out[f"engine_evals_{k}"] = v
    for k, v in eng["evaluations_by_trigger"].items():
        out[f"engine_evals_trigger_{k}"] = v
    out["engine_events_received_incl_after_death"] = eng["events_received"]
    out["events_after_death"] = eng["events_after_death"]
    return out


def stream_counters(c: Mapping[str, int]) -> dict[str, int]:
    """The same numbers from the summed per-key counters of the stream (bootstrap included)."""
    g = lambda k: int(c.get(k, 0))  # noqa: E731
    out = {f"replay_evals_{k}": g(f"replay_evals_{k}") for k in STATUSES}
    out["replay_judge_calls"] = g("replay_evals_text")
    out["timer_evals"] = g("timer_evals")
    out["status_changes_reported"] = g("status_changes_reported")
    for k in STATUSES:
        if k != "text":
            out[f"init_admit_evals_{k}"] = g(f"init_evals_{k}") + g(f"admit_evals_{k}")
    out["init_admit_judge_calls"] = g("init_evals_text") + g("admit_evals_text")
    for k in ENGINE_KEYS:
        out[f"engine_{k}"] = g(k)
    for k in STATUSES:
        out[f"engine_evals_{k}"] = g(f"evals_{k}")
    for k in ("init", "event", "timer"):
        out[f"engine_evals_trigger_{k}"] = g(f"evals_trigger_{k}")
    if g("evals_trigger_answer"):
        out["engine_evals_trigger_answer"] = g("evals_trigger_answer")
    # the step drops events after death before the engine sees them; the offline engine counted them
    out["engine_events_received_incl_after_death"] = g("events_received") + g("events_after_death")
    out["events_after_death"] = g("events_after_death")
    return out


class ChunkedCompare:
    """:func:`compare_all` fed chunk by chunk, so only one chunk of rows is in memory at a time.

    Every chunk must hold *all* rows (both sides) of its patients and no patient may appear in two chunks:
    every comparison above is per patient (the multiset key, the pair chains and the same-day test of
    ``to_confirm`` all start with the patient id), so the per-chunk counts add up to the counts of one call
    over all rows. Examples are the first five found, chunk by chunk (sorted within a chunk).
    """

    N_EX = 5

    def __init__(self) -> None:
        self.n_off = self.n_st = self.only_off = self.only_st = 0
        self.ex_off: list = []
        self.ex_st: list = []
        self.tc = {"rows_with_other_to_confirm": 0, "explained_by_same_day_changes": 0, "unexplained_examples": []}
        self.pairs_off = self.pairs_st = self.pairs_diff = 0
        self.fin_off: Counter = Counter()
        self.fin_st: Counter = Counter()
        self.ex_pairs: list = []
        self.chunks = 0

    def add(self, offline_rows: list[Mapping], stream_rows: list[Mapping]) -> dict:
        """Add one chunk; returns its final pairs of the stream side ({(pid, nct): (status, blocking)})."""
        self.chunks += 1
        a, b = change_multiset(offline_rows), change_multiset(stream_rows)
        only_off, only_st = a - b, b - a
        self.n_off += sum(a.values())
        self.n_st += sum(b.values())
        self.only_off += sum(only_off.values())
        self.only_st += sum(only_st.values())
        self.ex_off += [list(k) for k in list(only_off)[:self.N_EX - len(self.ex_off)]]
        self.ex_st += [list(k) for k in list(only_st)[:self.N_EX - len(self.ex_st)]]
        del a, b
        t = to_confirm_explained(offline_rows, stream_rows)
        self.tc["rows_with_other_to_confirm"] += t["rows_with_other_to_confirm"]
        self.tc["explained_by_same_day_changes"] += t["explained_by_same_day_changes"]
        ex = self.tc["unexplained_examples"]
        ex += t["unexplained_examples"][:self.N_EX - len(ex)]
        fa, fb = final_pairs(offline_rows), final_pairs(stream_rows)
        diff = sorted(k for k in set(fa) | set(fb) if fa.get(k) != fb.get(k))
        self.pairs_off += len(fa)
        self.pairs_st += len(fb)
        self.pairs_diff += len(diff)
        self.fin_off.update(v[0] for v in fa.values())
        self.fin_st.update(v[0] for v in fb.values())
        self.ex_pairs += [[*k, fa.get(k), fb.get(k)] for k in diff[:self.N_EX - len(self.ex_pairs)]]
        return fb

    def report(self, offline_metrics: Mapping | None, stream_counter: Mapping[str, int] | None) -> dict:
        sc_same = not self.only_off and not self.only_st
        rep: dict[str, Any] = {
            "status_changes": {"offline": self.n_off, "stream": self.n_st, "only_offline": self.only_off,
                               "only_stream": self.only_st, "identical": sc_same,
                               "examples_only_offline": self.ex_off, "examples_only_stream": self.ex_st},
            "to_confirm": self.tc,
            "final_pairs": {"offline": self.pairs_off, "stream": self.pairs_st, "different": self.pairs_diff,
                            "identical": not self.pairs_diff,
                            "final_status_counts_offline": dict(self.fin_off),
                            "final_status_counts_stream": dict(self.fin_st), "examples": self.ex_pairs},
        }
        if offline_metrics is not None and stream_counter is not None:
            o, s = offline_counters(offline_metrics), stream_counters(stream_counter)
            diff = {k: {"offline": o[k], "stream": s.get(k)} for k in o if o[k] != s.get(k)}
            rep["counters"] = {"offline": o, "stream": s, "different": diff, "identical": not diff}
        rep["identical"] = (sc_same and not self.pairs_diff and rep.get("counters", {}).get("identical", True))
        return rep


def compare_all(offline_rows: list[Mapping], stream_rows: list[Mapping], offline_metrics: Mapping | None,
                stream_counter: Mapping[str, int] | None) -> dict:
    a, b = change_multiset(offline_rows), change_multiset(stream_rows)
    only_off, only_st = a - b, b - a
    fa, fb = final_pairs(offline_rows), final_pairs(stream_rows)
    pair_diff = sorted(k for k in set(fa) | set(fb) if fa.get(k) != fb.get(k))
    rep: dict[str, Any] = {
        "status_changes": {"offline": sum(a.values()), "stream": sum(b.values()),
                           "only_offline": sum(only_off.values()), "only_stream": sum(only_st.values()),
                           "identical": not only_off and not only_st,
                           "examples_only_offline": [list(k) for k in list(only_off)[:5]],
                           "examples_only_stream": [list(k) for k in list(only_st)[:5]]},
        "to_confirm": to_confirm_explained(offline_rows, stream_rows),
        "final_pairs": {"offline": len(fa), "stream": len(fb), "different": len(pair_diff),
                        "identical": not pair_diff,
                        "final_status_counts_offline": dict(Counter(v[0] for v in fa.values())),
                        "final_status_counts_stream": dict(Counter(v[0] for v in fb.values())),
                        "examples": [[*k, fa.get(k), fb.get(k)] for k in pair_diff[:5]]},
    }
    if offline_metrics is not None and stream_counter is not None:
        o, s = offline_counters(offline_metrics), stream_counters(stream_counter)
        diff = {k: {"offline": o[k], "stream": s.get(k)} for k in o if o[k] != s.get(k)}
        rep["counters"] = {"offline": o, "stream": s, "different": diff, "identical": not diff}
    rep["identical"] = (rep["status_changes"]["identical"] and rep["final_pairs"]["identical"]
                        and rep.get("counters", {}).get("identical", True))
    return rep
