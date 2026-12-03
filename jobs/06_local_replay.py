"""Local replay: patient events through the matching engine, five strategies accounted.

No Kafka, no database, no LLM. See docs/experiments/1_savings.md and 2_consistency.md.

Examples (PowerShell, from the repo root)::

    # 1,000-patient stratified sample, hand-written rules, 8 processes
    .venv\\Scripts\\python jobs\\06_local_replay.py --rules tests\\replay\\fixtures\\handwritten_rules.jsonl `
        --sample 1000 --workers 8 --verify-baselines 300

    # everyone, pilot rules (the default rules file when it exists)
    .venv\\Scripts\\python jobs\\06_local_replay.py --sample 0 --workers 22

Outputs go to data/processed/replay/<run_name>/ (metrics.json, monthly time
series, trial-status counts, status-change table, trigger statistics).
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.replay.partition import ReplayConfig  # noqa: E402
from ctm.replay.rulesets import default_trials_path, load_ruleset  # noqa: E402
from ctm.replay.runner import build_metrics, run_and_merge, write_outputs  # noqa: E402
from ctm.replay.source import load_patients, sample_patients  # noqa: E402

PILOT_RULES = REPO / "data/processed/rules/pilot/criteria_rules.jsonl"
PILOT_V2_RULES = REPO / "data/processed/rules/pilot_v2/criteria_rules.jsonl"
HANDWRITTEN_RULES = REPO / "tests/replay/fixtures/handwritten_rules.jsonl"
FULL_A = REPO / "data/processed/rules/full_a"
# named rule sets: --rules <name> picks the rules file and its trials file
RULE_SETS = {
    "pilot": (PILOT_RULES, PILOT_RULES.with_name("trials.json")),
    "pilot_v2": (PILOT_V2_RULES, PILOT_V2_RULES.with_name("trials.json")),
    # full conversion, scope A (five non-cancer diseases, 1,795 trials), prompt conv3-v1
    "full_a_conv3": (FULL_A / "criteria_rules.jsonl", FULL_A / "trials.json"),
    # the 150-trial cancer sample of the same conversion: always reported separately
    "full_a_cancer": (FULL_A / "criteria_rules_cancer_sample.jsonl", FULL_A / "trials_cancer_sample.json"),
    "handwritten": (HANDWRITTEN_RULES, HANDWRITTEN_RULES.with_name("handwritten_trials.json")),
}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rules", default=None,
                    help="criteria JSONL or a named rule set (pilot, pilot_v2, full_a_conv3, full_a_cancer, "
                         "handwritten); default: pilot_v2, else pilot, else the hand-written fixture")
    ap.add_argument("--trials", default=None, help="trials JSON (default: sibling trials.json / *_trials.json)")
    ap.add_argument("--events", default=str(REPO / "data/processed/events"))
    ap.add_argument("--patients", default=str(REPO / "data/processed/patients"))
    ap.add_argument("--manifest", default=None, help="events _MANIFEST.json with focus_code_sets")
    ap.add_argument("--sample", type=int, default=1000, help="patients, stratified by cohort; 0 = everyone")
    ap.add_argument("--seed", type=int, default=6893)
    ap.add_argument("--gate", choices=("window", "now", "none"), default="now")
    ap.add_argument("--cascade", action="store_true",
                    help="engine lazy_text: do not judge text criteria of pairs already ruled out")
    ap.add_argument("--keep-dead", action="store_true",
                    help="keep tracking the pairs of patients who died (default: drop them at death)")
    ap.add_argument("--no-timers", action="store_true", help="disable engine timers (experiment 2 control)")
    ap.add_argument("--workers", type=int, default=1)
    ap.add_argument("--parts", type=int, default=None, help="partitions (default 3 x workers)")
    ap.add_argument("--balance", action="store_true",
                    help="split patients by replay event counts, heaviest partitions first (same results, "
                         "shorter wall time when a few patients dominate)")
    ap.add_argument("--checkpoint-months", type=int, default=6)
    ap.add_argument("--consistency-fraction", type=float, default=0.1,
                    help="share of patients compared with full_recompute at each checkpoint")
    ap.add_argument("--months", default=None, help="limit replay months, e.g. 2016-11:2017-12")
    ap.add_argument("--verify-baselines", type=int, default=0,
                    help="also really execute all strategies on this many of the run's patients and compare")
    ap.add_argument("--no-status-changes", action="store_true", help="do not write the status-change table")
    ap.add_argument("--judge", choices=("none", "stub", "schedule"), default=None,
                    help="asynchronous judging: 'none' = requests only, never answered; 'stub' = deterministic "
                         "stub answers (ctm.match.judging); 'schedule' = answers from --answer-schedule "
                         "(e.g. recorded by the stream). Default: the old synchronous null judge")
    ap.add_argument("--answer-delay", type=int, default=0,
                    help="stub: simulated seconds from a request to its answer (0 = right after the step)")
    ap.add_argument("--answer-schedule", default=None, help="JSONL {patient_id, after_bursts, at, answer}")
    ap.add_argument("--request-log", choices=("basic", "views"), default=None,
                    help="write every judge request to <out>/_requests/ ('views' also hashes the readable fact view)")
    ap.add_argument("--run-name", default=None)
    ap.add_argument("--out-root", default=str(REPO / "data/processed/replay"))
    a = ap.parse_args(argv)

    set_name = a.rules if a.rules in RULE_SETS else None
    if set_name:
        rules, named_trials = RULE_SETS[set_name]
    else:
        rules = Path(a.rules) if a.rules else next(
            (p for p in (PILOT_V2_RULES, PILOT_RULES) if p.is_file()), HANDWRITTEN_RULES)
        named_trials = None
    trials = Path(a.trials) if a.trials else (named_trials or default_trials_path(rules))
    manifest = Path(a.manifest) if a.manifest else Path(a.events) / "_MANIFEST.json"
    months = tuple(a.months.split(":")) if a.months else (None, None)
    rs = load_ruleset(rules, trials, manifest)
    tag = set_name or (rules.parent.name if rules.name == "criteria_rules.jsonl"
                       else rules.stem.replace("_rules", ""))
    n = a.sample if a.sample > 0 else None
    name = a.run_name or (f"{tag}_{'all' if n is None else n}p_gate-{a.gate}" + ("_keepdead" if a.keep_dead else "")
                          + ("_cascade" if a.cascade else "") + ("_notimers" if a.no_timers else "")
                          + (f"_judge-{a.judge}{a.answer_delay}" if a.judge else ""))
    out = Path(a.out_root) / name

    cfg = ReplayConfig(events_dir=str(a.events), rules=str(rules), trials=str(trials) if trials else None,
                       manifest=str(manifest), gate=a.gate, use_timers=not a.no_timers,
                       lazy_text=a.cascade, untrack_at_death=not a.keep_dead,
                       checkpoint_months=a.checkpoint_months, consistency_fraction=a.consistency_fraction,
                       replay_months=months, out_dir=str(out), record_status_changes=not a.no_status_changes,
                       judge=a.judge, answer_delay=a.answer_delay, answer_schedule=a.answer_schedule,
                       request_log=a.request_log)
    patients = sample_patients(load_patients(a.patients), n, a.seed)
    print(f"[06] run {name}: {len(patients)} patients, rules {rules} ({rs.info['criteria']} criteria, "
          f"{rs.info['trials_with_criteria']} trials), gate={a.gate}, timers={not a.no_timers}, "
          f"cascade={a.cascade}, untrack_at_death={not a.keep_dead}, "
          f"workers={a.workers}", flush=True)
    t0 = time.perf_counter()
    m = run_and_merge(cfg, patients, workers=a.workers, parts=a.parts, balance=a.balance)
    wall = time.perf_counter() - t0
    extra = {"sample": {"n": len(patients), "seed": a.seed, "stratified_by": "cohort"}}
    if a.verify_baselines:
        from ctm.replay.verify import compare

        sub = sample_patients(patients, a.verify_baselines, a.seed + 1)
        t1 = time.perf_counter()
        v = compare(cfg, rs, sub)
        v["wall_time_s"] = round(time.perf_counter() - t1, 1)
        extra["baseline_verification"] = v
        print(f"[06] executed-vs-counted on {len(sub)} patients: identical={v['identical']}", flush=True)
    metrics = build_metrics(m, rs, cfg, run_name=name, n_patients=len(patients), workers=a.workers,
                            wall_s=wall, extra=extra)
    write_outputs(out, m, metrics, rs, cfg)
    s = metrics["strategies"]["all"]
    print(f"[06] done in {wall:.1f}s ({metrics['throughput']['events_per_second_wall']} events/s); "
          f"pairs tracked {metrics['gate']['all']['tracked_pairs_end']}")
    for S in ("B1", "B2", "B3", "ours_event", "ours_burst"):
        r = s[S]
        llm = r["llm_calls"]
        if isinstance(llm, dict):
            llm = (f"llm none {llm['no_cascade']['no_cache']:,} / dep {llm['no_cascade']['dep_cache']:,} / "
                   f"casc {llm['cascade']['no_cache']:,} / casc+dep {llm['cascade']['dep_cache']:,}")
        else:
            llm = f"llm {llm:,}"
        print(f"     {S:11s} evals {r['evaluations']:>14,}  {llm}  changed {r['results_changed']:,}")
    c = metrics["consistency"]
    print(f"[06] consistency: {json.dumps(c['criterion_mismatches'])} criterion mismatches over "
          f"{sum(c['criterion_results_compared'].values()):,} compared; trial mismatches {c['trial_mismatches']}")
    print(f"[06] wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
