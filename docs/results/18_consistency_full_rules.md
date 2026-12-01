# 18 Experiment 2 on the full rule set: incremental engine against full recomputation, and timers off

Written 2026-12-01. Rules `full_a_conv3` (1,795 trials, 27,331 criteria, of which 9,863 rules and 3,387 time-dependent rules).
Configuration as in R5 (`10_full_replay.md`): batch processing, candidate gate `now`, patients no longer tracked after death, cascade on, no text answers (text criteria are always "unknown").
Everything was run on the host with the offline replay; no Docker, no model call.
Part B at the end (experiment 1, a short segment with real model calls) was **not run**: it is a design and a counted estimate only.

## Conclusions

1. **Scale: the 5% stratified sample (1,145 patients, seed 6893), every patient compared at every checkpoint.** Measured first on 300 and 1,000 patients (section 2). All 22,901 patients would take about 6 hours with the 4 worker processes that fit under the 8 GB memory cap, so they were not run.
2. **Timers on: 0 mismatches.** 20 checkpoints (every 6 simulated months, the last at the end of the replay), 1,145 patients each time: 35,668,662 criterion results and 2,725,597 trial statuses compared, **0 different** (measured). The per-event and the per-batch engine agree on every trial status at every checkpoint.
3. **Timers off: 304,299 wrong criterion results, all on time-dependent rules, and 240,072 wrong trial statuses** over the 20 checkpoints (measured). By cause of the wrong criterion: time window 159,434, age boundary 93,805, minimum days 44,428, rules mixing two of these kinds 6,632, other 0.
4. **The error grows steadily over the 10 simulated years.** The share of time-dependent results that are wrong goes from 1.33% after 6 months to 8.83% after 10 years; wrong trial statuses from 2.08% to 12.51% of the pairs compared (measured, section 4). Without timers a result is only corrected when an event happens to touch the criterion, so stale results pile up.
5. **Wrong trial statuses with timers off: 99,614 pairs have the wrong status, 140,458 the right status but a wrong number of items left.** The most common wrong status is "ruled out" where a full recomputation says "possible" (66,612): for example a look-back window has expired, so an exclusion no longer applies, but nothing re-checks it. Every wrong pair contains at least one wrong time-dependent rule.
6. **No further consistency ablation could be run**: the replay has no switch to turn off the dependency index's wildcard handling or the handling of stale answers, and none was built.
7. **Part B (not run): a short segment with real calls would cost about US$0.37 to US$1.84 (expected) or US$0.48 to US$2.37 (pessimistic), and would add little.** Counted on three segments (section 6): the baselines B2 and B3 (cascade + dependency cache) never ask a question that our engine does not also ask, so with one shared answer cache the paid cost of all three arms equals our arm alone. B2 asks 0% to 0.3% fewer requests than ours, B3 3% to 7% fewer (12% to 14% fewer in the replay part, after the common initial evaluation). What a paid run would add is only the effect of real "not met" answers on the cascade of each arm.

## 1. What was run

| Run | Patients | Timers | Compared at each checkpoint | Output |
|---|---|---|---|---|
| Scale measurement | 300 (stratified, seed 6893) | on | all 300 | `data/processed/replay/exp2_full_300p/` |
| Scale measurement | 1,000 (same) | on | all 1,000 | `exp2_full_1000p/` |
| **Main, timers on** | **1,145 (5% of 22,901, same)** | on | all 1,145 | `exp2_full_1145p/` |
| **Main, timers off** | 1,145 | off | all 1,145 | `exp2_full_1145p_notimers/` |
| Part B counting (not paid) | 30 / 50 / 100 | on | none | `data/processed/replay/exp1_estimate/seg_*` |

The 1,000-patient run is not only a measurement: it is a second, independent confirmation of conclusion 2 (31,681,238 criterion results and 2,417,960 trial statuses compared, 0 different).
Earlier runs on the same rules compared only 20% (1,000 patients) or 5% (all patients) of the patients at each checkpoint (`10_full_replay.md`, section 7); this time every patient of the sample is compared at every checkpoint.

## 2. Choosing the scale (measured)

Every run was under the job-object memory cap of 8 GB (`scripts/run_capped.py`), which counts committed memory of the whole process tree.

| Run | Worker processes / partitions | Wall time | CPU over all partitions | Peak committed memory (whole tree) |
|---|---|---|---|---|
| 300 patients, timers on | 4 / 40 | 210 s | 693 s | 5.15 GB |
| 1,000 patients, timers on | 4 / 70 | 929 s | 2,438 s | 5.19 GB |
| 1,145 patients, timers on | 4 / 70 | 643 s | 2,316 s | 5.22 GB |
| 1,145 patients, timers off | 4 / 70 | 613 s | 2,201 s | 5.26 GB |

- The first attempt with 8 worker processes was killed at the cap after 10 seconds. Committed memory is much larger than the working set: one worker on 30 patients committed 1.77 GB with Arrow's default memory pool and 1.14 GB with the system allocator (`ARROW_DEFAULT_MEMORY_POOL=system`; this changes only the allocator, not any result). All runs above use the system allocator and 4 workers, about 1.1 GB per worker plus about 0.7 GB for the main process.
- Extrapolation to all 22,901 patients: the full-population run R5 used 86,647 CPU seconds (`10_full_replay.md`, section 2); with 4 workers that is at least 6 hours of wall time per run, and the experiment needs two runs. A fifth or sixth worker would bring the tree to about 6.3 to 7.5 GB and would still leave each run at several hours. We chose the 5% sample (two runs of about 11 minutes each), the largest of the three sizes we measured.
- The 5% sample replays 884,681 events; 156,897 pairs are tracked at the end of the replay.

## 3. Incremental engine against full recomputation (timers on)

At every checkpoint the per-batch engine's current results are compared with `full_recompute` from scratch for every sampled patient. With the cascade on, stale text criteria (which exist only in pairs already ruled out and are by design not judged) are not compared; trial statuses are always compared.

| Result kind | Compared (20 checkpoints) | Different |
|---|---|---|
| Time-dependent rules | 4,998,382 | 0 |
| of which age boundary | 2,324,285 | 0 |
| of which time window | 2,270,403 | 0 |
| of which minimum days | 288,128 | 0 |
| of which two kinds mixed | 115,566 | 0 |
| Other rules | 10,255,467 | 0 |
| Text (both "unknown", no answers) | 3,738,537 | 0 |
| Only a human can confirm | 6,737,882 | 0 |
| Not in the data | 9,938,394 | 0 |
| **All criterion results** | **35,668,662** | **0** |
| Stale text criteria (not compared) | 3,800,506 | |
| **Trial statuses (status and items left)** | **2,725,597** | **0** |
| Per-event engine against per-batch engine, trial statuses | 2,725,597 | 0 |

How the kinds are told apart (`time_cause` in `src/ctm/replay/partition.py`): a rule is "age boundary" if its only time-dependent parts are age bounds, "time window" if they are look-back windows (`lookback_days`), "minimum days" if they are minimum durations or "first record at least N days ago" (`min_duration_days`, `first_before_days`), "mixed" if it has two or more of these kinds, "other" if nothing in it can change with time alone. In the full rule set: age 1,510 rules, window 1,579, minimum days 204, mixed 94, other 6,476 (`data/processed/replay/exp2_logs/full_a_rules_by_time_cause.json`).

## 4. Timers turned off

Same 1,145 patients, same checkpoints, the engine's timers off (`--no-timers`). Results that change with time alone are then updated only when an event happens to touch the criterion. In the timers-on run the per-batch engine fired 128,205 timers (engine counter `timers_fired`); here 0.

Wrong criterion results by cause (all 20 checkpoints):

| Cause | Compared | Wrong | Share wrong |
|---|---|---|---|
| Time window | 2,270,403 | 159,434 | 7.02% |
| Age boundary | 2,324,285 | 93,805 | 4.04% |
| Minimum days | 288,128 | 44,428 | 15.42% |
| Two kinds mixed | 115,566 | 6,632 | 5.74% |
| Other (all non-time rules, text, human, not in the data) | 30,535,517 | 0 | 0 |
| **All** | 35,533,899 | **304,299** | |

Wrong trial statuses (240,072 over 2,725,597 compared):

| How the engine's status differs from the recomputed one | Pairs |
|---|---|
| Same status, wrong number of items left | 140,458 |
| Engine "ruled out", recomputation "possible" | 66,612 |
| Engine "possible", recomputation "ruled out" | 32,886 |
| Engine "possible", recomputation "eligible" | 48 |
| Engine "eligible", recomputation "ruled out" | 37 |
| Engine "ruled out", recomputation "eligible" | 31 |

| Cause of the wrong criteria inside a wrong pair | Pairs |
|---|---|
| Time window only | 111,681 |
| Age boundary only | 77,850 |
| Minimum days only | 40,493 |
| Several causes | 5,270 |
| A mixed rule only | 4,778 |
| No wrong criterion in the pair | 0 |

How the error grows (each checkpoint is a snapshot of what is wrong at that moment, not a running total):

| Checkpoint | Time-dependent results compared | Wrong | Share | of which window / age / min. days / mixed | Wrong trial statuses | Share of pairs |
|---|---|---|---|---|---|---|
| 2017-05 | 205,980 | 2,737 | 1.33% | 1,755 / 282 / 641 / 59 | 2,356 | 2.08% |
| 2017-11 | 206,510 | 5,384 | 2.61% | 3,542 / 843 / 863 / 136 | 4,549 | 4.01% |
| 2018-11 | 217,704 | 7,326 | 3.37% | 4,432 / 1,716 / 1,044 / 134 | 6,079 | 5.09% |
| 2019-11 | 234,664 | 10,631 | 4.53% | 6,021 / 2,764 / 1,652 / 194 | 8,623 | 6.73% |
| 2020-11 | 241,781 | 13,185 | 5.45% | 7,236 / 3,484 / 2,222 / 243 | 10,588 | 8.03% |
| 2021-11 | 247,080 | 15,047 | 6.09% | 8,214 / 4,103 / 2,383 / 347 | 11,934 | 8.86% |
| 2022-11 | 259,679 | 16,664 | 6.42% | 8,761 / 5,009 / 2,522 / 372 | 13,162 | 9.32% |
| 2023-11 | 263,771 | 19,370 | 7.34% | 9,973 / 6,193 / 2,767 / 437 | 15,159 | 10.56% |
| 2024-11 | 273,607 | 22,417 | 8.19% | 11,341 / 7,489 / 3,079 / 508 | 17,395 | 11.68% |
| 2025-11 | 284,603 | 23,887 | 8.39% | 11,664 / 8,577 / 3,114 / 532 | 18,450 | 11.92% |
| 2026-11 (end) | 288,895 | 25,497 | 8.83% | 12,482 / 9,213 / 3,210 / 592 | 19,635 | 12.51% |

The other nine checkpoints (every May) lie between their neighbours; all 20 are in `metrics.json` under `consistency.per_checkpoint`.

- Window errors appear first (a window expires a few weeks or months after the record that opened it); age errors grow almost linearly, because every year each patient passes another birthday that nothing re-checks.
- Minimum-days rules have the highest share wrong (15.42%): they turn from "not yet" to "met" exactly when no event is expected.
- The same pattern as the earlier 1,000-patient run with 20% of patients compared (73,789 wrong criterion results, 57,023 wrong trial statuses; `10_full_replay.md`, section 7), now with every patient compared and the causes separated.

## 5. Other consistency ablations

The plan lists the timers as the baseline of experiment 2. Other parts of the engine that could be switched off for an ablation (the wildcard and family handling in the dependency index, dropping answers whose facts have changed) have no switch in the replay, and we did not build one. Two related checks already exist and are not repeated here: the cascade on and off gives the same trial statuses (`04_local_replay.md`, section 20), and with real answers from the model the 1,000-patient run agreed with its own full recomputation on 3,955,384 criterion results (`12_sample_judging.md`, section 4).

## 6. Not run: experiment 1, a short segment with real model calls (design and counted estimate)

### 6.1 Question and arms

Experiment 1 already has counted numbers for the full ten years: with the same cascade and dependency cache, B2 asks the model about as often as we do and B3 about 12% less, at the price of late results (`10_full_replay.md`, section 6). The open piece is a short segment where the text criteria get real answers. Arms: ours (per batch), B2 and B3, both with cascade and dependency cache (the fair baselines). B1 (re-check per event) is counted for reference only.

### 6.2 Segment

- **Patients**: the stratified sample with seed 6893 of size 30, 50 or 100. Most of them are also in the 1,000-patient sample (24 of 30, 82 of 100), whose final questions are already in the answer cache.
- **Period**: from the start of the replay window (2016-11-01), 3 or 12 months. The replay can only start at the window start: a later start would need an option that loads the earlier replay months as history, which does not exist. As a consequence the initial evaluation at 2016-11-01 is part of every segment and is the same for all arms.
- **Trials**: all 1,795, so the mix of criteria is the real one.
- **Execution**: one answer cache shared by all arms, so a question asked by two arms is paid once and both get the same answer (this also removes model randomness from the comparison).

### 6.3 Counting method (no cost)

The segment is replayed in counting mode (`--judge none --request-log basic`); the replay now also writes the requests of the counted baselines B1 to B3 (cascade + dependency cache) with their real facts hash. `scripts/exp1_segment_estimate.py` then:

- checks that the logged baseline requests equal the counted ones (they do, for every segment);
- forms the judge tasks (criterion text hash + facts hash, the answer-cache key);
- drops tasks whose facts are empty (answered without a model call);
- looks up the rest in `data/processed/judge/cache.sqlite` read-only (prompt `judge-v2`, Haiku 5.5 batch service with the no-facts shortcut);
- prices the rest from `data/processed/judge/spend_ledger.jsonl` (streamed), purpose `judge:bridge` (the earlier patient judging runs, 171,623 paid requests): **expected** = the mean, US$0.0001157 per paid request; **pessimistic** = the highest mean of any single batch, US$0.0001493.

### 6.4 Counted numbers

| Segment | Patients with any request | Requests: ours / B2 / B3 (B1) | of which initial evaluation, same for all | Replay requests: ours / B2 / B3 | Paid tasks, all arms together | Cache hits | Expected | Pessimistic |
|---|---|---|---|---|---|---|---|---|
| 30 patients, 12 months | 5 | 5,002 / 5,002 / 4,754 (8,928) | 3,175 | 1,827 / 1,827 / 1,579 | 3,238 | 27 | **US$0.37** | US$0.48 |
| 100 patients, 3 months | 19 | 17,548 / 17,500 / 16,947 (29,613) | 12,456 | 5,092 / 5,044 / 4,491 | 11,079 | 222 | **US$1.28** | US$1.65 |
| 50 patients, 12 months | 14 | 21,121 / 21,068 / 19,597 (51,724) | 9,367 | 11,754 / 11,701 / 10,230 | 15,874 | 172 | **US$1.84** | US$2.37 |
| (100 patients, 12 months, for reference) | 22 | 36,845 / 36,709 / 34,243 (93,607) | 13,962 | 22,883 / 22,747 / 20,281 | 28,917 | 260 | US$3.35 | US$4.32 |

- **Paid tasks of all three arms together equal those of our arm alone**: in every segment the tasks of B2 and of B3 are a subset of ours. If the three arms were run without sharing the cache, the pessimistic cost would be about 2.9 times higher (for example US$6.88 instead of US$2.37 for 50 patients, 12 months).
- A fifth to a third of the requests have no facts and cost nothing (ours: 1,602 of 5,002; 5,820 of 17,548; 4,531 of 21,121).
- The answer cache helps very little here (27 to 260 hits): it holds answers for the facts at the end of the window (2026-11), and a segment at the start of the window asks about older facts.
- The initial evaluation, which is identical in all arms, is a large part of the cost: 47% of the paid tasks for 30 patients, 57% for 100 patients over 3 months, 29% for 50 patients over 12 months. A 12-month segment therefore spends more of its money on the part that differs between arms.
- Few patients produce requests at all (5 of 30, 14 of 50), and the counts depend on a handful of heavy patients, so a small segment is not representative of the 10-year numbers.
- These counts come from a replay without answers. Real answers can only rule pairs out, so each arm would ask the same number or fewer; the costs above are upper bounds in that sense, apart from the price.

### 6.5 What a paid run would add

- **Little.** The counts per arm are already exact for a judge that never rules a pair out, and they are not changed by paying for answers. The only new information would be how much real "not met" (inclusion) and "met" (exclusion) answers shrink each arm through the cascade, and whether that shrinkage differs between arms. All three arms use the same cascade rule, so we expect the ordering ours about equal to B2, B3 lower to stay; the size of the gap is not something a 5-to-14-patient segment can establish.
- The effect of real answers on the cascade has already been measured on the 1,000-patient sample at the end of the window (`12_sample_judging.md`: answers ruled out 42.8% of candidate pairs that had pending text criteria).
- If the report needs one data point with real calls in all three arms, the 50-patient, 12-month segment is the most useful of the three (largest share of arm-specific requests, US$1.84 expected); the 30-patient segment is too small (5 patients with requests).
- Code that a paid run would still need and that does not exist: executing B2 and B3 with a real judge (the executed baselines in `ctm.replay.verify` use the null judge), and a way to send the requests of all arms through the shared cache in one batch.

## 7. What was not measured or not verified

- All 22,901 patients were not run with every patient compared (about 6 hours at the memory cap; section 2). The all-patient run R5 compared 5% of the patients per checkpoint and found 0 differences (`10_full_replay.md`).
- Text criteria were compared only as "both unknown" (no answers in these runs).
- The classification of causes is per rule, not per wrong result: a "mixed" rule is not split further, and a wrong result of an "age" rule is attributed to age even if the rule also has a non-time part.
- No other ablation (dependency-index wildcard handling, stale-answer handling) was run; there is no switch for them.
- Part B: no paid call was made; prices are past averages, and the counts assume no answers. The no-facts shortcut was approximated by "no fact behind the criterion's dependency keys" (the service decides from the readable fact view).
- The Arrow allocator setting changes only memory: the `strategies` section of the 1,000-patient run is identical, item by item, to the earlier run `R5_full_a_conv3_1000p` made with the default allocator. Other sections were not compared (that run compared only 20% of patients per checkpoint).

## 8. How to re-run

```powershell
$env:ARROW_DEFAULT_MEMORY_POOL = "system"
# scale measurements (about 4 and 15 minutes)
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 8 -- .venv\Scripts\python.exe jobs\06_local_replay.py --rules full_a_conv3 --sample 300 --workers 4 --parts 40 --balance --cascade --consistency-fraction 1.0 --no-status-changes --run-name exp2_full_300p
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 8 -- .venv\Scripts\python.exe jobs\06_local_replay.py --rules full_a_conv3 --sample 1000 --workers 4 --parts 70 --balance --cascade --consistency-fraction 1.0 --no-status-changes --run-name exp2_full_1000p
# main runs (about 11 minutes each)
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 8 -- .venv\Scripts\python.exe jobs\06_local_replay.py --rules full_a_conv3 --sample 1145 --workers 4 --parts 70 --balance --cascade --consistency-fraction 1.0 --no-status-changes --run-name exp2_full_1145p
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 8 -- .venv\Scripts\python.exe jobs\06_local_replay.py --rules full_a_conv3 --sample 1145 --workers 4 --parts 70 --balance --cascade --no-timers --consistency-fraction 1.0 --no-status-changes --run-name exp2_full_1145p_notimers

# Part B counting (about 30 seconds each; no model call), then the estimate
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 8 -- .venv\Scripts\python.exe jobs\06_local_replay.py --rules full_a_conv3 --sample 50 --workers 4 --parts 8 --balance --cascade --judge none --request-log basic --consistency-fraction 0 --no-status-changes --months 2016-11:2017-10 --out-root data\processed\replay\exp1_estimate --run-name seg_50p_12m
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\exp1_segment_estimate.py --run data\processed\replay\exp1_estimate\seg_50p_12m --out data\processed\replay\exp1_estimate\seg_50p_12m.json
#   other segments: --sample 30 --months 2016-11:2017-10 (seg_30p_12m); --sample 100 --months 2016-11:2017-01 (seg_100p_3m);
#   --sample 100 --months 2016-11:2017-10 (seg_100p_12m)

# tests of the new code
.venv\Scripts\python.exe -m pytest -q tests\replay\test_exp2_causes.py tests\replay\test_exp1_estimate.py
```

New in the code: `consistency` in `metrics.json` has `compared_by_cause`, `mismatches_by_cause`, `trial_mismatch_kinds` and `trial_mismatches_by_cause`, in total and per checkpoint (`ctm.replay.partition.time_cause`, `trial_mismatch_kind`); with `--request-log`, the replay also writes `_requests/baseline-requests-*.parquet` (requests of B1 to B3 with cascade and dependency cache); new script `scripts/exp1_segment_estimate.py`.
Run logs and memory-cap results: `data/processed/replay/exp2_logs/`, `data/processed/replay/exp1_estimate/*_cap.json`.
