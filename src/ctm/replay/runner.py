"""Run the local replay (one or many processes), merge partitions, build the report.

Patients are independent, so the patient set is split into partitions that
are replayed separately (each partition streams the month files, keeping only
its own patients) and the per-partition counters are summed. Every number is
attributed to the simulated time at which it happens, never to wall-clock
order, so the merged output does not depend on how patients were split
(``tests/replay/test_parallel.py`` checks this).
"""

from __future__ import annotations

import hashlib
import json
import multiprocessing as mp
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from ctm.match import DependencyIndex
from ctm.state import to_epoch

from .partition import (
    B_STRATS,
    CAUSE_COUNTERS,
    DELAY_LABELS,
    EVAL_STATUSES,
    ITEM_KINDS,
    ROW_COLUMNS,
    STRATEGIES,
    Partition,
    ReplayConfig,
    month_label,
    failure_kind,
    month_starts,
    pattern_class,
)
from .rulesets import RuleSet, load_ruleset
from .sysinfo import peak_memory_mb

COHORT_SCOPES = ("all", "base", "enriched")
COHORTS = ("base", "enriched", "unknown")
USD_PER_CALL = 0.0011        # docs/setup/04_models.md: ordinary call with prompt caching, measured
LOCAL_SECONDS_PER_CALL = 0.8  # docs/setup/04_models.md: local Qwen3 8B, measured mean per criterion
COUNTER_KEYS = ("acc", "cid_acc", "dly", "sdelta", "expo", "years", "final", "cause", "cause_key", "cflow",
                "patients", "tracked_patients", "ever_tracked_patients", "extra")


# ------------------------------------------------------------------ running


def split_patients(patients: list[dict], n_parts: int) -> list[list[dict]]:
    """Deterministic split: order by a hash of the id (spreads heavy patients), deal round-robin."""
    order = sorted(patients, key=lambda p: hashlib.sha1(p["patient_id"].encode()).hexdigest())
    parts: list[list[dict]] = [[] for _ in range(max(1, n_parts))]
    for i, p in enumerate(order):
        parts[i % len(parts)].append(p)
    return [sorted(p, key=lambda r: r["patient_id"]) for p in parts if p]


def patient_weights(events_dir: str | Path, rs: RuleSet | None = None) -> Counter:
    """Estimated replay cost per patient, used only to balance partitions.

    Replay events per patient (only the ``patient_id`` column is read); with a rule set, multiplied by
    1 + the number of trials whose disease codes the patient ever has (history or replay), because the
    work per event grows with the number of tracked trials.
    """
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    from ctm.rules.keys import code_key

    from .source import month_files

    w: Counter = Counter()
    for _, files in month_files(events_dir, "replay"):
        for f in files:
            col = pq.read_table(str(f), columns=["patient_id"]).column("patient_id")
            w.update(col.to_pylist())
    if rs is None:
        return w
    by_key: dict[str, set[str]] = defaultdict(set)
    for nct, t in rs.trials.items():
        for k in t.disease_keys:
            by_key[k].add(nct)
    trials_of: dict[str, set[str]] = defaultdict(set)
    for phase in ("history", "replay"):
        for _, files in month_files(events_dir, phase):
            for f in files:
                t = pq.read_table(str(f), columns=["patient_id", "kind", "system", "code"])
                t = t.filter(pc.equal(t["kind"], "condition_onset"))
                for pid, sys_, code in zip(t["patient_id"].to_pylist(), t["system"].to_pylist(),
                                           t["code"].to_pylist()):
                    hit = by_key.get(code_key("cond", sys_, code))
                    if hit:
                        trials_of[pid] |= hit
    return Counter({pid: n * (1 + len(trials_of.get(pid, ()))) for pid, n in w.items()})


def split_balanced(patients: list[dict], n_parts: int, weights: Counter) -> list[list[dict]]:
    """Longest-processing-time split: heaviest patients first, each to the lightest partition.

    Returned heaviest partition first, so a pool starts the long ones early. Deterministic.
    """
    import heapq as _hq

    order = sorted(patients, key=lambda p: (-weights.get(p["patient_id"], 0), p["patient_id"]))
    n = max(1, min(n_parts, len(order)))
    heap = [(0, i) for i in range(n)]
    parts: list[list[dict]] = [[] for _ in range(n)]
    loads = [0] * n
    for p in order:
        load, i = _hq.heappop(heap)
        parts[i].append(p)
        loads[i] = load + weights.get(p["patient_id"], 0) + 1
        _hq.heappush(heap, (loads[i], i))
    ranked = sorted(range(n), key=lambda i: (-loads[i], i))
    return [sorted(parts[i], key=lambda r: r["patient_id"]) for i in ranked if parts[i]]


def _job(args: tuple[dict, list[dict], int]) -> dict:
    cfg_d, patients, part_id = args
    cfg = ReplayConfig(**cfg_d)
    rs = load_ruleset(cfg.rules, cfg.trials, cfg.manifest)
    return Partition(cfg, rs, patients, part_id).run()


def run_and_merge(cfg: ReplayConfig, patients: list[dict], workers: int = 1, parts: int | None = None,
                  balance: bool = False) -> dict:
    """Like ``merge(run_partitions(...))`` but merges each partition result as it arrives, so the main
    process holds one merged result instead of all of them (the full rule set made that 6.7 GB)."""
    m = new_merged()
    for r in _iter_partitions(cfg, patients, workers, parts, balance):
        merge_into(m, r)
    return finish_merge(m)


def _iter_partitions(cfg: ReplayConfig, patients: list[dict], workers: int, parts: int | None, balance: bool):
    n_parts = parts or (1 if workers <= 1 else workers * 3)
    if balance:
        chunks = split_balanced(patients, n_parts, patient_weights(
            cfg.events_dir, load_ruleset(cfg.rules, cfg.trials, cfg.manifest)))
    else:
        chunks = split_patients(patients, n_parts)
    cfg_d = cfg.to_dict()
    tasks = [(cfg_d, ch, i) for i, ch in enumerate(chunks)]
    if workers <= 1:
        for t in tasks:
            yield _job(t)
        return
    ctx = mp.get_context("spawn")
    with ctx.Pool(processes=min(workers, len(tasks)), maxtasksperchild=1) as pool:
        yield from pool.imap_unordered(_job, tasks, chunksize=1)


def run_partitions(cfg: ReplayConfig, patients: list[dict], workers: int = 1,
                   parts: int | None = None, balance: bool = False) -> list[dict]:
    """Replay ``patients`` split into ``parts`` partitions on ``workers`` processes.

    ``balance``: split by replay event counts (heaviest first) instead of by id hash. Results do not
    depend on the split; only the wall time does.
    """
    return sorted(_iter_partitions(cfg, patients, workers, parts, balance), key=lambda r: r["part_id"])


# ------------------------------------------------------------------ merging


def _sum_nested(a: dict, b: dict) -> dict:
    out = dict(a)
    for k, v in b.items():
        if isinstance(v, dict):
            out[k] = _sum_nested(out.get(k, {}), v)
        elif isinstance(v, (int, float)) and not isinstance(v, bool):
            out[k] = out.get(k, 0) + v
    return out


def merge(results) -> dict:
    """Merge partition results (any iterable; each result can be dropped once merged)."""
    m = new_merged()
    for r in results:
        merge_into(m, r)
    return finish_merge(m)


def new_merged() -> dict:
    m: dict[str, Any] = {k: Counter() for k in COUNTER_KEYS}
    m.update(dly_max={}, kstats={}, kind_stats={}, consistency=[], engine_e={}, engine_b={},
             timing=[], status_changes_paths=[], history_events=0, history_after_death=0,
             pending_timers=0, status_changes_rows=0)
    return m


def merge_into(m: dict, r: dict) -> None:
    """Add one partition result to the running merge ``m`` (order of arrival does not matter)."""
    blob_max = max(m["extra"].get(("blob", "max"), 0), r.get("extra", {}).get(("blob", "max"), 0))
    for k in COUNTER_KEYS:
        m[k].update(r.get(k, {}))
    if blob_max:
        m["extra"][("blob", "max")] = blob_max
    for k, v in r["dly_max"].items():
        m["dly_max"][k] = max(m["dly_max"].get(k, -1), v)
    for name in ("kstats", "kind_stats"):
        for k, v in r[name].items():
            cur = m[name].get(k)
            m[name][k] = list(v) if cur is None else [x + y for x, y in zip(cur, v)]
    for i, c in enumerate(r["consistency"]):
        if i == len(m["consistency"]):
            m["consistency"].append({"t": c["t"], "patients": 0, "compared": Counter(), "mismatches": Counter(),
                                     "trials_compared": 0, "trial_mismatches": 0, "stale_skipped": 0,
                                     "event_vs_burst_mismatches": 0,
                                     **{k: Counter() for k in CAUSE_COUNTERS}})
        mc = m["consistency"][i]
        assert mc["t"] == c["t"]
        for k in ("patients", "trials_compared", "trial_mismatches", "stale_skipped",
                  "event_vs_burst_mismatches"):
            mc[k] += c[k]
        mc["compared"].update(c["compared"])
        mc["mismatches"].update(c["mismatches"])
        for k in CAUSE_COUNTERS:
            mc[k].update(c.get(k, {}))
    m["engine_e"] = _sum_nested(m["engine_e"], r["engine_e"])
    m["engine_b"] = _sum_nested(m["engine_b"], r["engine_b"])
    for k in ("history_events", "history_after_death", "pending_timers", "status_changes_rows"):
        m[k] += r[k]
    m["timing"].append({"part_id": r["part_id"], **r["timing"]})
    if r["status_changes_path"]:
        m["status_changes_paths"].append(r["status_changes_path"])


def finish_merge(m: dict) -> dict:
    m["timing"].sort(key=lambda t: t["part_id"])
    m["status_changes_paths"].sort()
    # the years counter holds floats; round for stable output
    m["years"] = Counter({k: round(v, 6) for k, v in m["years"].items()})
    m["extra"] = Counter({k: (round(v, 6) if isinstance(v, float) else v) for k, v in m["extra"].items()})
    return m


# ------------------------------------------------------------------ large rule sets


def _disease_of(rs: RuleSet) -> dict[str, tuple[str, ...]]:
    """Each trial under its primary disease only, so the per-disease blocks add up to the total."""
    return {nct: ((t.primary or "(none)"),) for nct, t in rs.trials.items()}


def full_rule_set_report(m: dict, rs: RuleSet, top: int = 30) -> dict:
    """Per-disease and concentration views (written for the 1,795-trial rule set; works for any)."""
    ex = m["extra"]
    crit = {c.criterion_id: c for c in rs.criteria}
    dis_of = _disease_of(rs)
    diseases = sorted({d for ds in dis_of.values() for d in ds})
    llm_cid: Counter = Counter()
    changed_cid: Counter = Counter()
    evals_cid: Counter = Counter()
    for (coh, cid, S, metric), n in m["cid_acc"].items():
        if S != "ours_burst":
            continue
        if metric == "llm":
            llm_cid[cid] += n
        elif metric == "changed":
            changed_cid[cid] += n
        elif metric == "evals":
            evals_cid[cid] += n
    tracked_ncts = {k[2] for k in ex if k[0] == "pairs_ever"}

    def block(ncts: set[str], dis: str | None) -> dict:
        def tot(prefix, *rest):
            return sum(n for k, n in ex.items() if k[0] == prefix and k[2] in ncts
                       and (not rest or k[3:] == rest))
        final = {s: tot("final", s) for s in ("eligible", "possible", "ineligible")}
        items = {("3+" if i == 3 else str(i)): tot("items", i) for i in range(4)}
        kinds = Counter()
        rsig = Counter()
        for k, n in ex.items():
            if k[0] == "item_kind" and k[2] in ncts:
                kinds[k[3]] += n
            elif k[0] == "ruled_out" and k[2] in ncts:
                rsig[k[3]] += n
        cids = [c for c in crit.values() if c.nct_id in ncts]
        llm = sum(llm_cid[c.criterion_id] for c in cids)
        latest = {sc: tot("latest", sc) for sc in ("all", "tracked_end", "le2_end")}
        out = {"trials": len(ncts), "trials_with_tracked_pairs": len(ncts & tracked_ncts),
               "pairs_ever_tracked": tot("pairs_ever"), "end_of_window": final,
               "ruled_out": final["ineligible"], "candidates": final["eligible"] + final["possible"],
               "candidates_by_items_left": items, "candidate_items_by_kind": dict(kinds),
               "ruled_out_by_failing_kinds": dict(rsig.most_common()),
               "llm_requests": llm, "latest_requests": latest}
        if dis is not None:
            py = sum(v for k, v in ex.items() if k[0] == "dyears" and k[2] == dis and k[3] == "patient_years")
            pairy = sum(v for k, v in ex.items() if k[0] == "dyears" and k[2] == dis and k[3] == "pair_years")
            out["patients_ever_tracked"] = sum(n for k, n in ex.items() if k[0] == "dpatients" and k[2] == dis)
            out["tracked_patient_years"] = round(py, 1)
            out["tracked_pair_years"] = round(pairy, 1)
            out["llm_requests_per_patient_year"] = round(llm / py, 2) if py else None
            out["latest_per_patient_year"] = round(latest["all"] / py, 3) if py else None
        return out

    all_ncts = set(rs.trials)
    per_disease = {d: block({n for n, ds in dis_of.items() if d in ds}, d) for d in diseases}
    overall = block(all_ncts, None)

    # concentration of the LLM requests over criteria
    total = sum(llm_cid.values())
    ranked = sorted(llm_cid.items(), key=lambda x: (-x[1], x[0]))
    top_rows = []
    for cid, n in ranked[:top]:
        c = crit[cid]
        top_rows.append({"criterion_id": cid, "requests": n, "share": round(n / total, 4) if total else None,
                         "dependency_keys": len(c.depends_on), "pattern_class": pattern_class(c),
                         "diseases": list(dis_of.get(c.nct_id, ())), "text": c.text[:160]})
    cum = {}
    run = 0
    for i, (cid, n) in enumerate(ranked, 1):
        run += n
        if i in (1, 10, 30, 100, 300, 1000):
            cum[f"top_{i}"] = round(run / total, 4) if total else None
    n_text = sum(1 for c in crit.values() if c.status == "text")
    if total:
        need = 0
        run = 0
        for need, (cid, n) in enumerate(ranked, 1):
            run += n
            if run >= total / 2:
                break
        cum["criteria_for_half"] = need
    by_class = Counter()
    crit_by_class = Counter()
    for c in crit.values():
        if c.status == "text":
            crit_by_class[pattern_class(c)] += 1
    for cid, n in llm_cid.items():
        by_class[pattern_class(crit[cid])] += n
    keys_bins = Counter()
    for cid, n in llm_cid.items():
        k = len(crit[cid].depends_on)
        keys_bins["1-5" if k <= 5 else "6-20" if k <= 20 else "21-100" if k <= 100 else ">100"] += n
    # which criteria ever change value
    change = {}
    for st in ("rule", "text", "unobservable", "human"):
        cs = [c for c in crit.values() if c.status == st and c.nct_id in tracked_ncts]
        change[st] = {"in_tracked_trials": len(cs),
                      "evaluated_in_replay": sum(1 for c in cs if evals_cid[c.criterion_id]),
                      "ever_changed": sum(1 for c in cs if changed_cid[c.criterion_id])}
    rules = [c for c in crit.values() if c.status == "rule" and c.nct_id in tracked_ncts]
    for name, sel in (("rule_demographic_only", lambda c: failure_kind(c) == "demographic"),
                      ("rule_time_sensitive", lambda c: failure_kind(c) == "time"),
                      ("rule_other", lambda c: failure_kind(c) == "clinical")):
        cs = [c for c in rules if sel(c)]
        change[name] = {"in_tracked_trials": len(cs),
                        "ever_changed": sum(1 for c in cs if changed_cid[c.criterion_id])}
    blob = {}
    for g in ("blob", "blob_tracked", "blob_untracked"):
        n = ex.get((g, "n"), 0)
        if n:
            blob[g] = {"patients_sampled": n, "mean_kb": round(ex[(g, "bytes")] / n / 1024, 1)}
    blob["max_kb"] = round(ex.get(("blob", "max"), 0) / 1024, 1)
    return {"overall": overall, "per_disease": per_disease,
            "concentration": {"requests": total, "text_criteria": n_text,
                              "criteria_with_requests": len(llm_cid), "cumulative_share": cum,
                              "by_pattern_class": dict(by_class), "text_criteria_by_pattern_class": dict(crit_by_class),
                              "by_number_of_dependency_keys": dict(keys_bins), "top": top_rows},
            "criteria_changing_value": change, "blob_size": blob}


# ------------------------------------------------------------------ report


def _cohs(scope: str) -> tuple[str, ...]:
    return COHORTS if scope == "all" else (scope,)


def _scope_tot(acc: Counter) -> Counter:
    tot: Counter = Counter()
    for (m, coh, s, metric), n in acc.items():
        tot[(coh, s, metric)] += n
        tot[("all", s, metric)] += n
    return tot


def _ratio(a: float, b: float) -> float | None:
    return round(a / b, 6) if b else None


def llm_variants(tot: Counter, scope: str, S: str) -> dict:
    """Replay-phase LLM calls of one baseline under the 3 cache x 2 cascade variants."""
    none = tot[(scope, S, "evals_text")]
    casc = tot[(scope, S, "llm_cascade")]
    return {
        "no_cascade": {"no_cache": none, "record_cache": none - tot[(scope, S, "llm_record_hit")],
                       "dep_cache": tot[(scope, S, "llm_dep")]},
        "cascade": {"no_cache": casc, "record_cache": casc - tot[(scope, S, "llm_record_hit_cascade")],
                    "dep_cache": tot[(scope, S, "llm_dep_cascade")]},
    }


def strategy_table(tot: Counter, scope: str, m: dict, cfg: ReplayConfig) -> dict:
    rows: dict[str, dict] = {}
    for S in STRATEGIES:
        ev = {s: tot[(scope, S, "evals_" + s)] for s in EVAL_STATUSES}
        r = {
            "evaluations": sum(ev.values()),
            "evaluations_by_status": ev,
            "results_changed": tot[(scope, S, "changed")],
            "changes_reverted_before_seen": tot[(scope, S, "masked_changes")],
            "changes_never_seen": tot[(scope, S, "never_visible")],
        }
        if S in B_STRATS:
            r["llm_calls"] = llm_variants(tot, scope, S)
        else:
            r["llm_calls"] = ev["text"]  # judge calls in replay; a dependency-keyed cache saves none of them
            r["timer_firings"] = tot[(scope, S, "timer_evals")]
            r["trial_status_changes"] = tot[(scope, S, "status_changes")]
        rows[S] = r
    ob = rows["ours_burst"]
    for S in B_STRATS:
        r = rows[S]
        r["ours_burst_share_of_evaluations"] = _ratio(ob["evaluations"], r["evaluations"])
        r["ours_burst_share_of_rule_evaluations"] = _ratio(ob["evaluations_by_status"]["rule"],
                                                           r["evaluations_by_status"]["rule"])
    rows["initial_and_admission"] = {
        "evaluations_by_status": {s: tot[(scope, "common", "init_" + s)] + tot[(scope, "common", "admit_" + s)]
                                  for s in EVAL_STATUSES},
        "llm_calls_no_cascade": tot[(scope, "common", "init_text")] + tot[(scope, "common", "admit_text")],
        "llm_calls_cascade": tot[(scope, "common", "init_text_cascade")] + tot[(scope, "common", "admit_text_cascade")],
        "ours_judge_calls": tot[(scope, "ours", "init_judge_calls")] + tot[(scope, "ours", "admit_judge_calls")],
    }
    return rows


def engine_text_counters(m: dict) -> dict:
    out = {}
    for name, key in (("ours_event", "engine_e"), ("ours_burst", "engine_b")):
        c = m[key]
        out[name] = {k: c.get(k, 0) for k in ("text_touches", "judge_calls", "judge_calls_avoided", "stale_marks",
                                              "deferred_judge_calls", "pairs_dropped_at_death", "timers_fired",
                                              "events_after_death")}
        out[name]["note"] = "engine totals, including the initial load and admissions"
    return out


def affordability(strat: dict, years: dict) -> dict:
    """LLM calls (replay + initial load + admissions) in human units."""
    ini = strat["initial_and_admission"]
    py, pairy = years["patient_years"], years["pair_years"]
    rows = {}

    def row(calls):
        return {"calls": calls,
                "per_tracked_patient_year": round(calls / py, 2) if py else None,
                "per_pair_year": round(calls / pairy, 2) if pairy else None,
                "usd_cloud": round(calls * USD_PER_CALL),
                "local_gpu_days": round(calls * LOCAL_SECONDS_PER_CALL / 86400, 1)}

    for S in B_STRATS:
        for casc in ("no_cascade", "cascade"):
            init = ini["llm_calls_cascade"] if casc == "cascade" else ini["llm_calls_no_cascade"]
            for cache in ("no_cache", "dep_cache"):
                rows[f"{S} {casc} {cache}"] = row(strat[S]["llm_calls"][casc][cache] + init)
    for S in ("ours_event", "ours_burst"):
        rows[S] = row(strat[S]["llm_calls"] + ini["ours_judge_calls"])
    return {"assumptions": {"usd_per_call": USD_PER_CALL, "local_seconds_per_call": LOCAL_SECONDS_PER_CALL,
                            "tracked_patient_years": round(py, 1), "pair_years": round(pairy, 1),
                            "simulated_years": 10},
            "rows": rows}


def staleness(m: dict, scope: str) -> dict:
    out = {}
    cohs = _cohs(scope)
    for series in ("B1", "B2", "B3", "B3_event"):
        n = sum(m["dly"][(series, c, "n")] for c in cohs)
        s = sum(m["dly"][(series, c, "sum")] for c in cohs)
        mx = max((m["dly_max"].get((series, c), -1) for c in cohs), default=-1)
        bins = {lab: sum(m["dly"][(series, c, "bin", i)] for c in cohs) for i, lab in enumerate(DELAY_LABELS)}
        out[series] = {"n": n, "mean_hours": round(s / n / 3600, 3) if n else None,
                       "max_days": round(mx / 86400, 2) if mx >= 0 else None, "histogram": bins}
    return out


def llm_causes(m: dict, rs: RuleSet, scope: str, top: int = 30) -> dict:
    """Why ours (per burst) asked the LLM: cause x dependency-pattern class, and the top keys."""
    cohs = _cohs(scope)
    by_cause: Counter = Counter()
    by_class: Counter = Counter()
    grid: dict[str, Counter] = defaultdict(Counter)
    for (coh, cause, cls), n in m["cause"].items():
        if coh in cohs:
            by_cause[cause] += n
            by_class[cls] += n
            grid[cause][cls] += n
    fam: Counter = Counter()
    for k, n in m["cause_key"].items():
        fam[k.split(":")[0]] += n
    n_text = Counter(pattern_class(c) for c in rs.criteria if c.status == "text")
    return {"by_cause": dict(by_cause), "by_pattern_class": dict(by_class),
            "cause_x_class": {k: dict(v) for k, v in grid.items()},
            "text_criteria_by_pattern_class": dict(n_text),
            "touched_by_key_family_all_cohorts": dict(sorted(fam.items(), key=lambda x: (-x[1], x[0]))),
            "top_keys_all_cohorts": sorted(m["cause_key"].items(), key=lambda x: (-x[1], x[0]))[:top]}


def triggered_view(m: dict, rs: RuleSet, scope: str) -> dict:
    """Strategy evaluations restricted to criteria that an event or timer touched at least once."""
    crit = {c.criterion_id: c for c in rs.criteria}
    cohs = _cohs(scope)
    triggered = {cid for (coh, cid, S, metric), n in m["cid_acc"].items()
                 if S == "ours_event" and metric == "triggered" and n > 0}
    by_trial: dict[str, Counter] = defaultdict(Counter)
    by_trial_all: dict[str, Counter] = defaultdict(Counter)
    for c in rs.criteria:
        if c.status == "not_patient":
            continue
        by_trial_all[c.nct_id][c.status] += 1
        if c.criterion_id in triggered:
            by_trial[c.nct_id][c.status] += 1
    out: dict[str, Any] = {}
    check = {}
    for S in B_STRATS:
        ev, ev_all = Counter(), Counter()
        for (coh, nct, s2), n in m["expo"].items():
            if s2 != S or coh not in cohs:
                continue
            for st, k in by_trial[nct].items():
                ev[st] += n * k
            for st, k in by_trial_all[nct].items():
                ev_all[st] += n * k
        out[S] = {"evaluations": sum(ev[s] for s in EVAL_STATUSES),
                  "evaluations_by_status": {s: ev[s] for s in EVAL_STATUSES}}
        check[S] = {s: ev_all[s] for s in EVAL_STATUSES}
    for S in ("ours_event", "ours_burst"):
        ev = Counter()
        for (coh, cid, s2, metric), n in m["cid_acc"].items():
            if s2 == S and metric == "evals" and coh in cohs and cid in triggered:
                ev[crit[cid].status] += n
        out[S] = {"evaluations": sum(ev[s] for s in EVAL_STATUSES),
                  "evaluations_by_status": {s: ev[s] for s in EVAL_STATUSES}}
    for S in B_STRATS:
        out[S]["ours_burst_share_of_evaluations"] = _ratio(out["ours_burst"]["evaluations"], out[S]["evaluations"])
    return {
        "triggered_criteria": len(triggered),
        "triggered_by_status": dict(Counter(crit[c].status for c in triggered)),
        "criteria_by_status": dict(Counter(c.status for c in rs.criteria if c.status != "not_patient")),
        "strategies": out,
        "_selfcheck_baseline_evaluations_from_exposure": check,
    }


def eligibility_picture(m: dict, scope: str) -> dict:
    cohs = _cohs(scope)
    f = m["final"]

    def g(kind, key):
        return sum(f[(c, kind, key)] for c in cohs)

    cand = g("status", "possible") + g("status", "eligible")
    return {
        "final_status": {s: g("status", s) for s in ("eligible", "possible", "ineligible")},
        "final_ineligible_deceased": g("deceased", "ineligible"),
        "ever_eligible_pairs": g("ever_eligible", "pairs"),
        "one_away_by_status": {s: g("one_away", s) for s in ("possible", "ineligible")},
        "candidates": cand,
        "ruled_out": g("status", "ineligible"),
        "candidates_by_items_left": {("3+" if k == 3 else str(k)): g("candidate_items", k) for k in range(4)},
        "candidate_items_by_kind": {k: g("candidate_items_by_kind", k) for k in ITEM_KINDS},
        "candidates_having_kind": {k: g("candidates_having_kind", k) for k in ITEM_KINDS},
        "candidates_with_one_item_by_kind": {k: g("one_item_kind", k) for k in ITEM_KINDS},
        "candidates_waiting_only_for_people_or_data": g("candidate_only_human_or_data", "pairs"),
        "to_confirm_sum_candidates": g("to_confirm_sum", "possible") + g("to_confirm_sum", "eligible"),
    }


def candidate_flow(m: dict, cfg: ReplayConfig) -> tuple[list[dict], dict]:
    """Per trial and month: candidates gained and lost; plus the 'typical' (median) trial."""
    w0, w1 = to_epoch(cfg.window_start), to_epoch(cfg.window_end)
    labels = [month_label(t) for t in month_starts(w0, w1) if t < w1] or [month_label(w0)]
    ncts = sorted({k[0] for k in m["cflow"]})
    rows = []
    end: dict[str, int] = {}
    for nct in ncts:
        cur = 0
        for i, lab in enumerate(labels):
            g, lo, ini = (m["cflow"][(nct, i, k)] for k in ("gain", "loss", "initial"))
            cur += g + ini - lo
            rows.append({"nct_id": nct, "month": lab, "initial": ini, "gained": g, "lost": lo, "candidates": cur})
        end[nct] = cur
    typical = {}
    if end:
        order = sorted(end, key=lambda n: (end[n], n))
        nct = order[len(order) // 2]
        rs = [r for r in rows if r["nct_id"] == nct]
        months = rs[1:]  # month 0 is dominated by the initial load
        gains = sorted(r["gained"] for r in months)
        losses = sorted(r["lost"] for r in months)
        typical = {"nct_id": nct, "candidates_start": rs[0]["candidates"], "candidates_end": end[nct],
                   "median_gained_per_month": gains[len(gains) // 2] if gains else 0,
                   "median_lost_per_month": losses[len(losses) // 2] if losses else 0,
                   "max_gained_in_a_month": max(gains, default=0), "max_lost_in_a_month": max(losses, default=0),
                   "months_with_any_change": sum(1 for r in months if r["gained"] or r["lost"]),
                   "months": len(months),
                   "candidates_end_all_trials_quartiles": [end[order[int(q * (len(order) - 1))]]
                                                           for q in (0, .25, .5, .75, 1)]}
    return rows, typical


def trigger_summary(m: dict) -> dict:
    out = {}
    for scope in COHORT_SCOPES:
        rows = {}
        tot = [0, 0, 0, 0]
        for (coh, kind), v in sorted(m["kind_stats"].items()):
            if scope != "all" and coh != scope:
                continue
            r = rows.setdefault(kind, [0, 0, 0, 0])
            for i in range(4):
                r[i] += v[i]
                tot[i] += v[i]
        fmt = lambda v: {"events": v[0], "mean_criteria_touched": round(v[1] / v[0], 4) if v[0] else None,  # noqa: E731
                         "share_touching_nothing": round(v[2] / v[0], 4) if v[0] else None,
                         "share_from_patients_with_no_tracked_pair": round(v[3] / v[0], 4) if v[0] else None}
        out[scope] = {"all_events": fmt(tot), "by_kind": {k: fmt(v) for k, v in sorted(rows.items())}}
    return out


def consistency_summary(m: dict) -> dict:
    comp, mis = Counter(), Counter()
    causes = {k: Counter() for k in CAUSE_COUNTERS}
    trials_c = trials_m = evb = stale = 0
    for c in m["consistency"]:
        comp.update(c["compared"])
        mis.update(c["mismatches"])
        for k in CAUSE_COUNTERS:
            causes[k].update(c.get(k, {}))
        trials_c += c["trials_compared"]
        trials_m += c["trial_mismatches"]
        evb += c["event_vs_burst_mismatches"]
        stale += c["stale_skipped"]
    return {
        "checkpoints": len(m["consistency"]),
        "patients_per_checkpoint": m["consistency"][0]["patients"] if m["consistency"] else 0,
        "criterion_results_compared": dict(comp), "criterion_mismatches": dict(mis),
        "stale_text_results_not_compared": stale,
        "trial_statuses_compared": trials_c, "trial_mismatches": trials_m,
        "ours_event_vs_ours_burst_trial_mismatches": evb,
        # experiment 2: by kind of time dependence (ctm.replay.partition.time_cause) and by kind of pair error
        **{k: dict(v) for k, v in causes.items()},
        "per_checkpoint": [{"t": month_label(c["t"]) if c["t"] % 86400 == 0 else c["t"],
                            "patients": c["patients"],
                            "compared": sum(c["compared"].values()),
                            "trials_compared": c["trials_compared"],
                            "criterion_mismatches": dict(c["mismatches"]),
                            "trial_mismatches": c["trial_mismatches"],
                            **{k: dict(c.get(k, {})) for k in CAUSE_COUNTERS}} for c in m["consistency"]],
    }


def build_metrics(m: dict, rs: RuleSet, cfg: ReplayConfig, *, run_name: str, n_patients: int,
                  workers: int, wall_s: float, extra: dict | None = None) -> dict:
    tot = _scope_tot(m["acc"])
    common = {}
    for scope in COHORT_SCOPES:
        cohs = _cohs(scope)
        common[scope] = {k: tot[(scope, "common", k)] for k in (
            "events", "events_after_death", "bursts", "initial_pairs", "admitted_pairs", "dropped_pairs")}
        common[scope]["patients"] = sum(m["patients"][c] for c in cohs)
        common[scope]["patients_ever_tracked"] = sum(m["ever_tracked_patients"][c] for c in cohs)
        common[scope]["patients_tracked_at_end"] = sum(m["tracked_patients"][c] for c in cohs)
        common[scope]["tracked_pairs_end"] = (common[scope]["initial_pairs"] + common[scope]["admitted_pairs"]
                                              - common[scope]["dropped_pairs"])
        common[scope]["tracked_patient_years"] = round(sum(m["years"][(c, "patient_years")] for c in cohs), 1)
        common[scope]["tracked_pair_years"] = round(sum(m["years"][(c, "pair_years")] for c in cohs), 1)
    events = common["all"]["events"] + common["all"]["events_after_death"]
    replay_s = max((t.get("replay_s", 0) for t in m["timing"]), default=0)
    mem = [t.get("peak_memory_mb") for t in m["timing"] if t.get("peak_memory_mb")]
    strategies = {scope: strategy_table(tot, scope, m, cfg) for scope in COHORT_SCOPES}
    metrics = {
        "run_name": run_name,
        "accounting_version": 2,
        "config": {**cfg.to_dict(), "patients": n_patients, "workers": workers, "partitions": len(m["timing"])},
        "rules": rs.info,
        "wall_time_s": round(wall_s, 1),
        "throughput": {
            "replay_events": events,
            "events_per_second_wall": round(events / wall_s, 1) if wall_s else None,
            "cpu_seconds_all_partitions": round(sum(t.get("total_s", 0) for t in m["timing"]), 1),
            "events_per_cpu_second": round(events / max(1e-9, sum(t.get("replay_s", 0) for t in m["timing"])), 1),
            "slowest_partition_replay_s": round(replay_s, 1),
            "peak_memory_mb_max_process": round(max(mem), 1) if mem else None,
            "peak_memory_mb_concurrent_estimate": (round(max(mem) * min(workers, len(mem)), 1) if mem else None),
            "peak_memory_mb_main_process": peak_memory_mb(),
        },
        "history": {"events_applied": m["history_events"], "events_after_death_ignored": m["history_after_death"]},
        "gate": {"mode": cfg.gate, "untrack_at_death": cfg.untrack_at_death,
                 **{scope: {k: common[scope][k] for k in (
                     "patients", "patients_ever_tracked", "patients_tracked_at_end", "initial_pairs",
                     "admitted_pairs", "dropped_pairs", "tracked_pairs_end")} for scope in COHORT_SCOPES}},
        "common": common,
        "strategies": strategies,
        "ours_text_counters": engine_text_counters(m),
        "affordability": {scope: affordability(strategies[scope], {
            "patient_years": common[scope]["tracked_patient_years"],
            "pair_years": common[scope]["tracked_pair_years"]}) for scope in COHORT_SCOPES},
        "llm_causes_ours_burst": {scope: llm_causes(m, rs, scope) for scope in COHORT_SCOPES},
        "triggered_only": {scope: triggered_view(m, rs, scope) for scope in COHORT_SCOPES},
        "staleness": {scope: staleness(m, scope) for scope in COHORT_SCOPES},
        "trigger_stats": trigger_summary(m),
        "consistency": consistency_summary(m),
        "eligibility": {scope: eligibility_picture(m, scope) for scope in COHORT_SCOPES},
        "engines": {"ours_event": m["engine_e"], "ours_burst": m["engine_b"],
                    "pending_timers_at_end": m["pending_timers"]},
        "partitions": m["timing"],
    }
    metrics["candidate_flow_typical_trial"] = candidate_flow(m, cfg)[1]
    metrics["full_rule_set"] = full_rule_set_report(m, rs)
    if extra:
        metrics.update(extra)
    return metrics


# ------------------------------------------------------------------ outputs


def timeseries_frames(m: dict, cfg: ReplayConfig):
    import pandas as pd

    w0, w1 = to_epoch(cfg.window_start), to_epoch(cfg.window_end)
    labels = [month_label(t) for t in month_starts(w0, w1) if t < w1] or [month_label(w0)]
    nm = len(labels)
    rows: dict[tuple[int, str], Counter] = defaultdict(Counter)
    for (mi, coh, S, metric), n in m["acc"].items():
        for c in (coh, "all"):
            r = rows[(mi, c)]
            if S in ("common", "ours"):
                r[metric] += n
            elif metric.startswith("evals_"):
                r[f"evals_{S}"] += n
                if metric == "evals_text":
                    r[f"llm_{S}" if S.startswith("ours") else f"llm_nocache_{S}"] += n
            elif metric in ("llm_dep", "llm_cascade", "llm_dep_cascade", "changed", "timer_evals",
                            "status_changes"):
                r[f"{metric}_{S}"] += n
    cols = ["events", "events_after_death", "bursts", "initial_pairs", "admitted_pairs", "dropped_pairs"]
    for S in B_STRATS:
        cols += [f"evals_{S}", f"llm_nocache_{S}", f"llm_dep_{S}", f"llm_cascade_{S}", f"llm_dep_cascade_{S}",
                 f"changed_{S}"]
    for S in ("ours_event", "ours_burst"):
        cols += [f"evals_{S}", f"llm_{S}", f"changed_{S}", f"timer_evals_{S}", f"status_changes_{S}"]
    cohorts = ["all"] + sorted({c for (_, c) in rows if c != "all"})
    out = []
    for c in cohorts:
        tracked = 0
        for i in range(nm):
            r = rows.get((i, c), Counter())
            tracked += r["initial_pairs"] + r["admitted_pairs"] - r["dropped_pairs"]
            out.append({"month": labels[i], "cohort": c, **{k: r[k] for k in cols}, "tracked_pairs": tracked})
    ts = pd.DataFrame(out)
    sd: dict[tuple[int, str, str], int] = Counter()
    for (mi, coh, s), n in m["sdelta"].items():
        sd[(mi, coh, s)] += n
        sd[(mi, "all", s)] += n
    srows = []
    for c in cohorts:
        cur = Counter()
        for i in range(nm):
            for st in ("eligible", "possible", "ineligible"):
                cur[st] += sd.get((i, c, st), 0)
            srows.append({"month": labels[i], "cohort": c, **{s: cur[s] for s in ("eligible", "possible", "ineligible")},
                          "candidates": cur["eligible"] + cur["possible"]})
    return ts, pd.DataFrame(srows)


def write_outputs(out_dir: str | Path, m: dict, metrics: dict, rs: RuleSet, cfg: ReplayConfig) -> dict:
    import pandas as pd
    import pyarrow as pa
    import pyarrow.parquet as pq

    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    files = {}
    ts, sc = timeseries_frames(m, cfg)
    ts.to_csv(out / "timeseries_monthly.csv", index=False)
    sc.to_csv(out / "trial_status_counts_monthly.csv", index=False)
    files.update(timeseries="timeseries_monthly.csv", status_counts="trial_status_counts_monthly.csv")

    flow, _ = candidate_flow(m, cfg)
    pd.DataFrame(flow, columns=["nct_id", "month", "initial", "gained", "lost", "candidates"]).to_csv(
        out / "candidate_flow_monthly.csv", index=False)
    files["candidate_flow"] = "candidate_flow_monthly.csv"

    index = DependencyIndex(rs.criteria)
    krows = [{"key": k, "events": v[0], "mean_criteria_touched": v[1] / v[0] if v[0] else 0,
              "share_touching_nothing": v[2] / v[0] if v[0] else 0,
              "criteria_in_index_for_key": len(index.lookup(k)),
              "llm_calls_ours_burst": m["cause_key"].get(k, 0)}
             for k, v in m["kstats"].items()]
    kdf = pd.DataFrame(krows, columns=["key", "events", "mean_criteria_touched", "share_touching_nothing",
                                       "criteria_in_index_for_key", "llm_calls_ours_burst"])
    kdf.sort_values(["events", "key"], ascending=[False, True]).to_csv(out / "trigger_by_key.csv", index=False)
    pd.DataFrame([{"key": k, "llm_calls_ours_burst": n} for k, n in
                  sorted(m["cause_key"].items(), key=lambda x: (-x[1], x[0]))],
                 columns=["key", "llm_calls_ours_burst"]).to_csv(out / "llm_calls_by_key.csv", index=False)
    kinds = []
    for (coh, kind), v in sorted(m["kind_stats"].items()):
        kinds.append({"cohort": coh, "kind": kind, "events": v[0], "criteria_touched": v[1],
                      "events_touching_nothing": v[2], "events_from_untracked_patients": v[3]})
    pd.DataFrame(kinds).to_csv(out / "trigger_by_kind.csv", index=False)
    files.update(trigger_by_key="trigger_by_key.csv", trigger_by_kind="trigger_by_kind.csv",
                 llm_calls_by_key="llm_calls_by_key.csv")

    per_cid: dict[tuple[str, str, str], int] = Counter()
    for (coh, cid, s2, met), n in m["cid_acc"].items():
        per_cid[(cid, s2, met)] += n
    per_nct: dict[tuple[str, str], int] = Counter()
    for (coh, nct, s2), n in m["expo"].items():
        per_nct[(nct, s2)] += n
    crows = []
    for c in rs.criteria:
        r = {"criterion_id": c.criterion_id, "status": c.status, "polarity": c.polarity,
             "time_sensitive": c.time_sensitive, "pattern_class": pattern_class(c),
             "depends_on": " ".join(c.depends_on)}
        for S in ("ours_event", "ours_burst"):
            r[f"evals_{S}"] = per_cid[(c.criterion_id, S, "evals")]
        for S in B_STRATS:
            r[f"evals_{S}"] = per_nct[(c.nct_id, S)] if c.status != "not_patient" else 0
            r[f"llm_dep_{S}"] = per_cid[(c.criterion_id, S, "llm_dep")]
        crows.append(r)
    pd.DataFrame(crows).to_csv(out / "criteria_activity.csv", index=False)
    files["criteria_activity"] = "criteria_activity.csv"

    # per criterion LLM requests of ours (per burst), and per trial tracked pairs / split / requests
    llm_cid: Counter = Counter()
    for (coh, cid, S, met), n in m["cid_acc"].items():
        if S == "ours_burst" and met == "llm":
            llm_cid[cid] += n
    crit = {c.criterion_id: c for c in rs.criteria}
    rows = [{"criterion_id": cid, "nct_id": crit[cid].nct_id, "requests": n,
             "dependency_keys": len(crit[cid].depends_on), "pattern_class": pattern_class(crit[cid]),
             "text": crit[cid].text} for cid, n in sorted(llm_cid.items(), key=lambda x: (-x[1], x[0]))]
    pd.DataFrame(rows, columns=["criterion_id", "nct_id", "requests", "dependency_keys", "pattern_class",
                                "text"]).to_csv(out / "llm_requests_by_criterion.csv", index=False)
    per_t: dict[str, Counter] = defaultdict(Counter)
    for k, n in m["extra"].items():
        if k[0] in ("pairs_ever",):
            per_t[k[2]]["pairs_ever"] += n
        elif k[0] == "final":
            per_t[k[2]][k[3]] += n
        elif k[0] == "items":
            per_t[k[2]][f"items_{'3+' if k[3] == 3 else k[3]}"] += n
        elif k[0] == "latest":
            per_t[k[2]][f"latest_{k[3]}"] += n
    for cid, n in llm_cid.items():
        per_t[crit[cid].nct_id]["llm_requests"] += n
    tcols = ["pairs_ever", "eligible", "possible", "ineligible", "items_0", "items_1", "items_2", "items_3+",
             "llm_requests", "latest_all", "latest_tracked_end", "latest_le2_end"]
    dis_of = _disease_of(rs)
    pd.DataFrame([{"nct_id": nct, "diseases": " ".join(dis_of.get(nct, ())), **{c: per_t[nct][c] for c in tcols}}
                  for nct in sorted(rs.trials)]).to_csv(out / "trials_detail.csv", index=False)
    files.update(llm_requests_by_criterion="llm_requests_by_criterion.csv", trials_detail="trials_detail.csv")

    trows = Counter()
    for (a, b, c), n in m["final"].items():
        if a == "trial":
            trows[(b, c)] += n
    tdf = pd.DataFrame([{"nct_id": k[0], "status": k[1], "pairs": n} for k, n in sorted(trows.items())])
    if len(tdf):
        tdf = tdf.pivot_table(index="nct_id", columns="status", values="pairs", fill_value=0).reset_index()
    tdf.to_csv(out / "trial_status_final.csv", index=False)
    files["trial_status_final"] = "trial_status_final.csv"

    if m["status_changes_paths"]:
        tables = [pq.read_table(p) for p in m["status_changes_paths"]]
        t = pa.concat_tables(tables)
        t = t.sort_by([("ts", "ascending"), ("patient_id", "ascending"), ("nct_id", "ascending"),
                       ("trigger", "ascending")])
        iso = pa.array([None if v is None else time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(v))
                        for v in t["ts"].to_pylist()], pa.string())
        t = t.append_column("ts_iso", iso)
        pq.write_table(t, str(out / "status_changes.parquet"))
        files["status_changes"] = "status_changes.parquet"
        for p in m["status_changes_paths"]:
            Path(p).unlink(missing_ok=True)
        try:
            (out / "_parts").rmdir()
        except OSError:
            pass
    metrics["files"] = files
    (out / "metrics.json").write_text(json.dumps(metrics, indent=1, default=_json_default), encoding="utf-8")
    return files


def _json_default(o):
    if isinstance(o, Counter):
        return dict(o)
    if isinstance(o, (set, frozenset)):
        return sorted(o)
    if isinstance(o, tuple):
        return list(o)
    raise TypeError(type(o).__name__)


__all__ = ["ROW_COLUMNS", "build_metrics", "merge", "run_and_merge", "run_partitions", "split_patients",
           "write_outputs"]
