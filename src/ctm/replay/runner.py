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
    DELAY_LABELS,
    EVAL_STATUSES,
    ROW_COLUMNS,
    STRATEGIES,
    Partition,
    ReplayConfig,
    month_label,
    month_starts,
)
from .rulesets import RuleSet, load_ruleset
from .sysinfo import peak_memory_mb

COHORT_SCOPES = ("all", "base", "enriched")


# ------------------------------------------------------------------ running


def split_patients(patients: list[dict], n_parts: int) -> list[list[dict]]:
    """Deterministic split: order by a hash of the id (spreads heavy patients), deal round-robin."""
    order = sorted(patients, key=lambda p: hashlib.sha1(p["patient_id"].encode()).hexdigest())
    parts: list[list[dict]] = [[] for _ in range(max(1, n_parts))]
    for i, p in enumerate(order):
        parts[i % len(parts)].append(p)
    return [sorted(p, key=lambda r: r["patient_id"]) for p in parts if p]


def _job(args: tuple[dict, list[dict], int]) -> dict:
    cfg_d, patients, part_id = args
    cfg = ReplayConfig(**cfg_d)
    rs = load_ruleset(cfg.rules, cfg.trials, cfg.manifest)
    return Partition(cfg, rs, patients, part_id).run()


def run_partitions(cfg: ReplayConfig, patients: list[dict], workers: int = 1,
                   parts: int | None = None) -> list[dict]:
    """Replay ``patients`` split into ``parts`` partitions on ``workers`` processes."""
    n_parts = parts or (1 if workers <= 1 else workers * 3)
    chunks = split_patients(patients, n_parts)
    cfg_d = cfg.to_dict()
    tasks = [(cfg_d, ch, i) for i, ch in enumerate(chunks)]
    if workers <= 1:
        return [_job(t) for t in tasks]
    ctx = mp.get_context("spawn")
    with ctx.Pool(processes=min(workers, len(tasks)), maxtasksperchild=1) as pool:
        out = list(pool.imap_unordered(_job, tasks))
    return sorted(out, key=lambda r: r["part_id"])


# ------------------------------------------------------------------ merging


def _sum_nested(a: dict, b: dict) -> dict:
    out = dict(a)
    for k, v in b.items():
        if isinstance(v, dict):
            out[k] = _sum_nested(out.get(k, {}), v)
        elif isinstance(v, (int, float)) and not isinstance(v, bool):
            out[k] = out.get(k, 0) + v
    return out


def merge(results: list[dict]) -> dict:
    m: dict[str, Any] = {k: Counter() for k in ("acc", "cid_acc", "dly", "sdelta", "expo", "final",
                                                 "patients", "tracked_patients")}
    m.update(dly_max={}, kstats={}, kind_stats={}, consistency=[], engine_e={}, engine_b={},
             timing=[], status_changes_paths=[], history_events=0, history_after_death=0,
             pending_timers=0, status_changes_rows=0)
    for r in results:
        for k in ("acc", "cid_acc", "dly", "sdelta", "expo", "final", "patients", "tracked_patients"):
            m[k].update(r[k])
        for k, v in r["dly_max"].items():
            m["dly_max"][k] = max(m["dly_max"].get(k, -1), v)
        for name in ("kstats", "kind_stats"):
            for k, v in r[name].items():
                cur = m[name].get(k)
                m[name][k] = list(v) if cur is None else [x + y for x, y in zip(cur, v)]
        for i, c in enumerate(r["consistency"]):
            if i == len(m["consistency"]):
                m["consistency"].append({"t": c["t"], "patients": 0, "compared": Counter(), "mismatches": Counter(),
                                         "trials_compared": 0, "trial_mismatches": 0,
                                         "event_vs_burst_mismatches": 0})
            mc = m["consistency"][i]
            assert mc["t"] == c["t"]
            for k in ("patients", "trials_compared", "trial_mismatches", "event_vs_burst_mismatches"):
                mc[k] += c[k]
            mc["compared"].update(c["compared"])
            mc["mismatches"].update(c["mismatches"])
        m["engine_e"] = _sum_nested(m["engine_e"], r["engine_e"])
        m["engine_b"] = _sum_nested(m["engine_b"], r["engine_b"])
        for k in ("history_events", "history_after_death", "pending_timers", "status_changes_rows"):
            m[k] += r[k]
        m["timing"].append({"part_id": r["part_id"], **r["timing"]})
        if r["status_changes_path"]:
            m["status_changes_paths"].append(r["status_changes_path"])
    return m


# ------------------------------------------------------------------ report


def _scope_tot(acc: Counter) -> Counter:
    tot: Counter = Counter()
    for (m, coh, s, metric), n in acc.items():
        tot[(coh, s, metric)] += n
        tot[("all", s, metric)] += n
    return tot


def _ratio(a: float, b: float) -> float | None:
    return round(a / b, 6) if b else None


def strategy_table(tot: Counter, scope: str) -> dict:
    rows = {}
    for S in STRATEGIES:
        ev = {s: tot[(scope, S, "evals_" + s)] for s in EVAL_STATUSES}
        rows[S] = {
            "evaluations": sum(ev.values()),
            "evaluations_by_status": ev,
            "llm_calls_no_cache": ev["text"],
            "llm_calls_exact_cache": tot[(scope, S, "llm_cached")],
            "results_changed": tot[(scope, S, "changed")],
            "changes_reverted_before_seen": tot[(scope, S, "masked_changes")],
            "changes_never_seen": tot[(scope, S, "never_visible")],
            "timer_firings": tot[(scope, S, "timer_evals")] if S.startswith("ours") else None,
            "trial_status_changes": tot[(scope, S, "status_changes")] if S.startswith("ours") else None,
        }
    ob = rows["ours_burst"]
    for S in B_STRATS + ("ours_event",):
        r = rows[S]
        r["ours_burst_share_of_evaluations"] = _ratio(ob["evaluations"], r["evaluations"])
        r["ours_burst_share_of_llm_no_cache"] = _ratio(ob["llm_calls_no_cache"], r["llm_calls_no_cache"])
        r["ours_burst_share_of_llm_exact_cache"] = _ratio(ob["llm_calls_exact_cache"], r["llm_calls_exact_cache"])
    return rows


def staleness(m: dict, scope: str) -> dict:
    out = {}
    for series in ("B1", "B2", "B3", "B3_event"):
        cohs = ("base", "enriched", "unknown") if scope == "all" else (scope,)
        n = sum(m["dly"][(series, c, "n")] for c in cohs)
        s = sum(m["dly"][(series, c, "sum")] for c in cohs)
        mx = max((m["dly_max"].get((series, c), -1) for c in cohs), default=-1)
        bins = {lab: sum(m["dly"][(series, c, "bin", i)] for c in cohs) for i, lab in enumerate(DELAY_LABELS)}
        out[series] = {"n": n, "mean_hours": round(s / n / 3600, 3) if n else None,
                       "max_days": round(mx / 86400, 2) if mx >= 0 else None, "histogram": bins}
    return out


def triggered_view(m: dict, rs: RuleSet, scope: str) -> dict:
    """Strategy evaluations restricted to criteria that an event or timer touched at least once."""
    crit = {c.criterion_id: c for c in rs.criteria}
    cohs = ("base", "enriched", "unknown") if scope == "all" else (scope,)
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
        ev = Counter()
        ev_all = Counter()
        for (coh, nct, s2), n in m["expo"].items():
            if s2 != S or coh not in cohs:
                continue
            for st, k in by_trial[nct].items():
                ev[st] += n * k
            for st, k in by_trial_all[nct].items():
                ev_all[st] += n * k
        cached = sum(n for (coh, cid, s2, metric), n in m["cid_acc"].items()
                     if s2 == S and metric == "llm_cached" and coh in cohs and cid in triggered)
        out[S] = {"evaluations": sum(ev[s] for s in EVAL_STATUSES),
                  "evaluations_by_status": {s: ev[s] for s in EVAL_STATUSES},
                  "llm_calls_no_cache": ev["text"], "llm_calls_exact_cache": cached}
        check[S] = {s: ev_all[s] for s in EVAL_STATUSES}
    for S in ("ours_event", "ours_burst"):
        ev = Counter()
        for (coh, cid, s2, metric), n in m["cid_acc"].items():
            if s2 == S and metric == "evals" and coh in cohs and cid in triggered:
                ev[crit[cid].status] += n
        out[S] = {"evaluations": sum(ev[s] for s in EVAL_STATUSES),
                  "evaluations_by_status": {s: ev[s] for s in EVAL_STATUSES},
                  "llm_calls_no_cache": ev["text"]}
    for S in B_STRATS:
        r = out[S]
        r["ours_burst_share_of_evaluations"] = _ratio(out["ours_burst"]["evaluations"], r["evaluations"])
        r["ours_burst_share_of_llm_no_cache"] = _ratio(out["ours_burst"]["llm_calls_no_cache"],
                                                       r["llm_calls_no_cache"])
    tracked_ncts = {nct for (coh, nct, s2), n in m["expo"].items()}
    n_tracked_crit = Counter(crit[c].status for nct in tracked_ncts for c in
                             [x.criterion_id for x in rs.criteria if x.nct_id == nct] if crit[c].status != "not_patient")
    return {
        "triggered_criteria": len(triggered),
        "triggered_by_status": dict(Counter(crit[c].status for c in triggered)),
        "criteria_by_status": dict(Counter(c.status for c in rs.criteria if c.status != "not_patient")),
        "criteria_in_tracked_trials_by_status": dict(n_tracked_crit),
        "triggered_rules_time_sensitive": sum(1 for c in triggered if crit[c].time_sensitive),
        "strategies": out,
        "_selfcheck_baseline_evaluations_from_exposure": check,
    }


def eligibility_picture(m: dict, scope: str) -> dict:
    cohs = ("base", "enriched", "unknown") if scope == "all" else (scope,)
    f = m["final"]

    def g(kind, key):
        return sum(f[(c, kind, key)] for c in cohs)

    return {
        "final_status": {s: g("status", s) for s in ("eligible", "possible", "ineligible")},
        "final_ineligible_deceased": g("deceased", "ineligible"),
        "ever_eligible_pairs": g("ever_eligible", "pairs"),
        "one_away_by_status": {s: g("one_away", s) for s in ("possible", "ineligible")},
        "possible_kind": {k: g("possible_kind", k) for k in ("only_text_unobs", "has_rule_unknown")},
        "possible_pending_has": {k: g("possible_pending_has", k)
                                 for k in ("rule_unknown", "text", "unobservable", "unk_polarity")},
    }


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
    trials_c = trials_m = evb = 0
    for c in m["consistency"]:
        comp.update(c["compared"])
        mis.update(c["mismatches"])
        trials_c += c["trials_compared"]
        trials_m += c["trial_mismatches"]
        evb += c["event_vs_burst_mismatches"]
    return {
        "checkpoints": len(m["consistency"]),
        "patients_per_checkpoint": m["consistency"][0]["patients"] if m["consistency"] else 0,
        "criterion_results_compared": dict(comp), "criterion_mismatches": dict(mis),
        "trial_statuses_compared": trials_c, "trial_mismatches": trials_m,
        "ours_event_vs_ours_burst_mismatches": evb,
        "per_checkpoint": [{"t": month_label(c["t"]) if c["t"] % 86400 == 0 else c["t"],
                            "compared": sum(c["compared"].values()),
                            "criterion_mismatches": dict(c["mismatches"]),
                            "trial_mismatches": c["trial_mismatches"]} for c in m["consistency"]],
    }


def build_metrics(m: dict, rs: RuleSet, cfg: ReplayConfig, *, run_name: str, n_patients: int,
                  workers: int, wall_s: float, extra: dict | None = None) -> dict:
    tot = _scope_tot(m["acc"])
    common = {}
    for scope in COHORT_SCOPES:
        common[scope] = {k: tot[(scope, "common", k)] for k in (
            "events", "events_after_death", "bursts", "initial_pairs", "admitted_pairs")}
        common[scope]["initial_load_evaluations"] = {s: tot[(scope, "common", "init_" + s)] for s in EVAL_STATUSES}
        common[scope]["admission_evaluations"] = {s: tot[(scope, "common", "admit_" + s)] for s in EVAL_STATUSES}
        common[scope]["patients"] = (sum(m["patients"].values()) if scope == "all" else m["patients"][scope])
        common[scope]["patients_with_tracked_pairs"] = (sum(m["tracked_patients"].values()) if scope == "all"
                                                        else m["tracked_patients"][scope])
        common[scope]["tracked_pairs_end"] = common[scope]["initial_pairs"] + common[scope]["admitted_pairs"]
    events = common["all"]["events"] + common["all"]["events_after_death"]
    replay_s = max((t.get("replay_s", 0) for t in m["timing"]), default=0)
    mem = [t.get("peak_memory_mb") for t in m["timing"] if t.get("peak_memory_mb")]
    metrics = {
        "run_name": run_name,
        "config": {**cfg.to_dict(), "patients": n_patients, "workers": workers,
                   "partitions": len(m["timing"])},
        "rules": rs.info,
        "wall_time_s": round(wall_s, 1),
        "throughput": {
            "replay_events": events,
            "events_per_second_wall": round(events / wall_s, 1) if wall_s else None,
            "cpu_seconds_all_partitions": round(sum(t.get("total_s", 0) for t in m["timing"]), 1),
            "events_per_cpu_second": round(events / max(1e-9, sum(t.get("replay_s", 0) for t in m["timing"])), 1),
            "slowest_partition_replay_s": round(replay_s, 1),
            "peak_memory_mb_max_process": round(max(mem), 1) if mem else None,
            "peak_memory_mb_concurrent_estimate": (round(max(mem) * min(workers, len(mem)), 1)
                                                   if mem else None),
            "peak_memory_mb_main_process": peak_memory_mb(),
        },
        "history": {"events_applied": m["history_events"], "events_after_death_ignored": m["history_after_death"]},
        "gate": {"mode": cfg.gate, **{scope: {k: common[scope][k] for k in (
            "patients", "patients_with_tracked_pairs", "initial_pairs", "admitted_pairs", "tracked_pairs_end")}
            for scope in COHORT_SCOPES}},
        "common": common,
        "strategies": {scope: strategy_table(tot, scope) for scope in COHORT_SCOPES},
        "triggered_only": {scope: triggered_view(m, rs, scope) for scope in COHORT_SCOPES},
        "staleness": {scope: staleness(m, scope) for scope in COHORT_SCOPES},
        "trigger_stats": trigger_summary(m),
        "consistency": consistency_summary(m),
        "eligibility": {scope: eligibility_picture(m, scope) for scope in COHORT_SCOPES},
        "engines": {"ours_event": m["engine_e"], "ours_burst": m["engine_b"],
                    "pending_timers_at_end": m["pending_timers"]},
        "partitions": m["timing"],
    }
    if extra:
        metrics.update(extra)
    return metrics


# ------------------------------------------------------------------ outputs


def timeseries_frames(m: dict, cfg: ReplayConfig):
    import pandas as pd

    w0, w1 = to_epoch(cfg.window_start), to_epoch(cfg.window_end)
    starts = month_starts(w0, w1)
    labels = [month_label(t) for t in starts if t < w1] or [month_label(w0)]
    nm = len(labels)
    rows: dict[tuple[int, str], Counter] = defaultdict(Counter)
    for (mi, coh, S, metric), n in m["acc"].items():
        for c in (coh, "all"):
            r = rows[(mi, c)]
            if S == "common":
                r[metric] += n
            else:
                if metric.startswith("evals_"):
                    r[f"evals_{S}"] += n
                    if metric == "evals_text":
                        r[f"llm_no_cache_{S}"] += n
                elif metric == "llm_cached":
                    r[f"llm_exact_cache_{S}"] += n
                elif metric in ("changed", "timer_evals", "status_changes"):
                    r[f"{metric}_{S}"] += n
    cols = ["events", "events_after_death", "bursts", "initial_pairs", "admitted_pairs"]
    for S in STRATEGIES:
        cols += [f"evals_{S}", f"llm_no_cache_{S}", f"llm_exact_cache_{S}", f"changed_{S}"]
    cols += ["timer_evals_ours_event", "timer_evals_ours_burst", "status_changes_ours_event",
             "status_changes_ours_burst"]
    cohorts = ["all"] + sorted({c for (_, c) in rows if c != "all"})
    out = []
    for c in cohorts:
        tracked = 0
        for i in range(nm):
            r = rows.get((i, c), Counter())
            tracked += r["initial_pairs"] + r["admitted_pairs"]
            out.append({"month": labels[i], "cohort": c, **{k: r[k] for k in cols}, "tracked_pairs": tracked})
    ts = pd.DataFrame(out)
    # trial statuses at the end of each month
    srows = []
    for c in cohorts:
        cur = Counter()
        for i in range(nm):
            for st in ("eligible", "possible", "ineligible"):
                cur[st] += sum(n for (mi, coh, s), n in m["sdelta"].items()
                               if mi == i and s == st and (c == "all" or coh == c))
            srows.append({"month": labels[i], "cohort": c, **{s: cur[s] for s in ("eligible", "possible", "ineligible")}})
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

    index = DependencyIndex(rs.criteria)
    krows = [{"key": k, "events": v[0], "mean_criteria_touched": v[1] / v[0] if v[0] else 0,
              "share_touching_nothing": v[2] / v[0] if v[0] else 0,
              "criteria_in_index_for_key": len(index.lookup(k))}
             for k, v in m["kstats"].items()]
    kdf = pd.DataFrame(krows, columns=["key", "events", "mean_criteria_touched", "share_touching_nothing",
                                       "criteria_in_index_for_key"])
    kdf.sort_values(["events", "key"], ascending=[False, True]).to_csv(out / "trigger_by_key.csv", index=False)
    kinds = []
    for (coh, kind), v in sorted(m["kind_stats"].items()):
        kinds.append({"cohort": coh, "kind": kind, "events": v[0], "criteria_touched": v[1],
                      "events_touching_nothing": v[2], "events_from_untracked_patients": v[3]})
    pd.DataFrame(kinds).to_csv(out / "trigger_by_kind.csv", index=False)
    files.update(trigger_by_key="trigger_by_key.csv", trigger_by_kind="trigger_by_kind.csv")

    crows = []
    for c in rs.criteria:
        r = {"criterion_id": c.criterion_id, "status": c.status, "polarity": c.polarity,
             "time_sensitive": c.time_sensitive, "depends_on": " ".join(c.depends_on)}
        for S in ("ours_event", "ours_burst"):
            r[f"evals_{S}"] = sum(n for (coh, cid, s2, met), n in m["cid_acc"].items()
                                  if cid == c.criterion_id and s2 == S and met == "evals")
        for S in B_STRATS:
            r[f"evals_{S}"] = sum(n for (coh, nct, s2), n in m["expo"].items()
                                  if nct == c.nct_id and s2 == S) if c.status != "not_patient" else 0
        crows.append(r)
    pd.DataFrame(crows).to_csv(out / "criteria_activity.csv", index=False)
    files["criteria_activity"] = "criteria_activity.csv"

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


__all__ = ["ROW_COLUMNS", "build_metrics", "merge", "run_partitions", "split_patients", "write_outputs"]
