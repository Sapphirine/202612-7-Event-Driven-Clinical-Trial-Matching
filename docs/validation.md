# Validation

Checks that are not among the [six experiments](experiments/README.md): whether the stream gives the same results as the offline replay, how good the rule conversion is, how far the LLM judge can be trusted, and what the project spent on model calls.

## Stream against offline replay

The offline replay (`jobs/06_local_replay.py`) runs the same engine without Kafka or Spark, and can recompute any patient from scratch at checkpoints. Every streaming run below was compared with an offline run over the same patients, rules and, where there were any, the same model answers. The comparison (`scripts/stream_compare.py`) covers:

- every status change, one by one: patient, trial, simulated time, status and items left before and after, trigger, the criteria that changed and the event that caused it;
- the final status and items left of every pair, and the `pair_status` table;
- the engine's counters and per-trial tables, where the run allows it.

| Run | Rules | Patients | Model answers | Compared | Differences |
|---|---|---|---|---|---|
| Pilot, with a restart | 100-trial pilot | 1,000 | none | 28,127 status changes, 7,705 pairs | 0 |
| Pilot | 100-trial pilot | all 22,901 | none | 687,859 status changes, 186,367 pairs, 3,726,197 LLM requests | 0 |
| Answer loop, four interruptions | 100-trial pilot | 1,000 | test answers (no model) | 74,626 status changes, 7,705 pairs, all counters | 0 |
| Full rules | full | 1,000 | none | 684,563 status changes, 156,262 pairs | 0 |
| Full rules, real answers | full | 1,000 | 185,017 Haiku answers | 747,199 status changes, 156,262 pairs | 0 |
| Full rules | full | all 22,901 | none | 16,314,423 status changes, final pairs, 43 counters, two per-trial tables, 360 monthly counts | 0 |
| Full rules, real answers | full | the 7,078 patients that received answers | 65,040 applied answers | 15,416,652 status changes, 3,472,899 pairs | 2 status changes (see below) |
| Four Kafka partitions | full | 1,000 | none | 121,222 status changes, 96,310 pairs | 0 |

The four interruptions were: the stream killed after a database commit but before Spark recorded the batch, the stream container killed, and the bridge killed twice, once before it recorded which answers it had sent. Answers sent twice were recognised as duplicates; the re-run batch replaced its own rows. On the offline side every checkpoint of that run also equalled a from-scratch recomputation.

In the real-answer runs the answers the stream used were exported with their positions and fed to the offline replay at the same positions. The 2 differing status changes (2 rows on each side, out of 15.4M) agree in status and items left and differ only in the "criteria that changed" and causing-event columns, where a timer and an event fell in the same second.

What was found and fixed along the way:

- **One defect in the stream's output.** Between the 1- and 4-partition runs, one `pair_status` row differed in its count of blocking criteria (24 in one, empty in the other). The cause was in the sink: a pair dropped at the patient's death, in a later batch than its last status change, was written without a count, and the merge overwrote the stored one. The merge now keeps the stored count, and a unit test reproduces the case. The row itself could not be inspected (the schemas were deleted) and no run was repeated with the fix. Status changes and final states were identical in both runs.
- **Two faults in the comparison, not in the stream.** The first compare script followed each pair's changes in row order and gave 3 pairs a wrong final status when a pair's changes looped within one second; it now counts entries and exits per second. In the full-population run the monthly status counts first differed in 8 of 360 cells because pairs removed at death were placed by the time their row was written; placed in the month of the death event, all 360 are equal.
- **A memory incident.** The first all-patient comparison loaded both sides into memory, grew to about 61 GB and froze the host. The comparison now works in patient chunks, and heavy host scripts run under a hard memory cap (`scripts/run_capped.py --max-gb 8 -- <command>`; tests in `tests/test_memcap.py`).

The trial-update consumer was checked the same way: after every update day the pairs it holds equal a from-scratch evaluation of the same trial versions, with 0 differences at 1,000 and at all 22,901 patients, both on the host and through Kafka and Spark (5,075 and 112,049 pairs). Replaying an applied day or re-running a committed batch changes nothing.

How the engine compares with a from-scratch recomputation inside the offline replay, with and without timers, is [Experiment 2](experiments/2_consistency.md).

## Rule conversion

There are no expert labels for the conversion, so the checks are internal.

- **Criterion splitting.** Against TrialGPT's 1,015 expert-cut criteria, 98.8% of their items are found exactly or inside one of our rows (we keep sub-items with their parent on purpose), and 994 of the 995 matched items have the same direction. Reading 30 random trials against their text, 27 had every row correct; the direction was right in all 30.
- **Validator.** In the pilot, 99.57% of 1,385 criteria passed the validator the first time. In the full conversion 26,398 of 27,070 distinct texts (97.5%) did; 654 of the 672 failures were repaired once, and the remaining 18 fell back to text criteria that depend on any record.
- **An independent second look (pilot).** A separate call with a different prompt saw only the original text and an English description of each of 100 rules: 61 the same, 39 partly the same, 0 different. Reading the 39 ourselves, about 15 were real errors (a concept too broad or too narrow, a part dropped).
- **A re-check of 60 random full rules, read by the team, not by clinicians.** 50 correct, 9 debatable, 1 wrong ("pacemaker or defibrillator" kept only the pacemaker). The common error is quietly dropping one item of a list.
- **Rules our data cannot satisfy.** 215 rules contain lab thresholds our synthetic patients never reach (for example potassium of at least 5.5, systolic pressure of at least 200), and 52 rules have a part that cannot be checked under a `not`, so they can never be "met". These are limits of the data, not wrong rules, but they shape what the matching results can show.

## LLM judge

The judge's accuracy against expert labels, and the TREC 2021 ranking run, are [Experiment 3](experiments/3_judge_accuracy.md). The other checks are internal and say how often models agree, not which answer is right:

- On 200 real requests over structured patient records, Haiku and Sonnet agreed on 156 (78%), and the local model agreed with either on about 60%. We read the 24 disagreements between the local model and the cloud: the cloud was right in 21, the local model in 1, and 2 could go either way. The local model often invents values and dates.
- The synthetic patients have no labels, so the answers on them (the 1,000-patient sample and the all-patient run of pairs with at most two items left) measure workload and outcomes only.
- The Sonnet re-check of rule-out answers and the audit samples are built but were not used in the paid runs, which used Haiku alone.

## Cost

All model calls are recorded in two spending ledgers with hard caps; the project cap is US$60.

| Purpose | US$ |
|---|---|
| Rule conversion, full rule set (five diseases and the cancer sample) | 20.51 |
| Rule conversion, outstanding trial-update texts | 0.17 |
| Rule conversion, pilot and its checks | rest of the conversion ledger |
| **Conversion ledger** | **24.45** |
| Judge tests on TrialGPT annotations and the first streaming smoke test | 2.63 |
| Judging the 1,000-patient sample | 12.02 |
| Judging all patients, pairs with at most two items left | 7.78 |
| TREC 2021 ranking (Experiment 3) | 3.63 |
| Labelling for Experiment 4 | 0.21 |
| **Judging ledger** | **26.28** |
| **Total** | **50.73** |

Haiku did the bulk of the judging; Sonnet was used for the conversion and for the comparison runs of Experiment 3. Judging every open question of every patient over ten years was estimated at several thousand dollars and was never a goal.
