# Local replay: first end-to-end run (Result 04)

Written 2026-11-24. Code: `src/ctm/replay/`, tests `tests/replay/`, runner script `jobs/06_local_replay.py`.
Result files are in `data/processed/replay/<run-name>/`. There is no Kafka, no database and no LLM call here.

**A second version (v2) was done the same day; it starts at section 14 near the end.** v2 uses new rules (pilot v2), a new candidate gate (which pairs are tracked at all) and a "cascade", and the baselines also get the same cost-saving methods.
Sections 1 to 13 are the v1 record, kept unchanged. The v1 sections "the approaches" and "the counts are correct" still hold in v2.

## 1. Conclusions first (v1)

- All 22,901 patients and 19.19 million replay events were run once with the pilot rules (100 trials, 1,445 criteria): 22 processes, **380 s**, about 50,000 events per second.
- Rechecking only the affected criteria (our approach, by batch): 188 million criterion evaluations. Rechecking everything per event (B1) needs 5.63 billion, rechecking everything per batch (B2) 710 million, a nightly batch (B3) 260 million.
- **Rule criteria** save the most: ours 5.58 million, B2 185 million (3.0%), B1 1.48 billion (0.4%).
- **LLM calls** save much less: ours 182 million, B2 313 million (58%). The reason: 246 text criteria have `*` as their dependency key (any event counts), and they make up 78% of our LLM calls.
- **If the baseline also has an "identical, so do not ask again" cache**, B2 needs as many LLM calls as we do (182 million each). B3 with the cache needs only 76.52 million, fewer than ours, but results are seen 12 hours late on average.
- Every 6 simulated months we compared with a full recompute (5% of patients sampled, 1.93 million criterion results in total): **0 mismatches**. With timers turned off, the 1,000-person sample has 1,820 mismatches, **all on time-dependent rules**, and 1,551 wrong trial states.
- The "counted" B1, B2, B3 are exactly the same as the actually run ones (300 patients, 230,000 events, every number matches).
- 36% of events touch no criterion at all (base 40%, enriched 19%). Almost all of these are events of patients who are not tracked.

## 2. What was run

| Item | Content |
|---|---|
| Patients | All 22,901 (base 18,268, enriched 4,633); plus samples of 1,000 and 300 people stratified by cohort with fixed seed 6893 |
| History at the start | 7.4 million events before 2016-11-01, loaded straight into patient state, not counted as replay work |
| First evaluation at the start | At the moment replay starts, all tracked criteria are evaluated once. This is recorded separately as the "initial evaluation" and is the same for all five approaches |
| Replay | 19.19 million events from 2016-11-01 to 2026-11-01. Files are read month by month and fed in batch by batch in time order. At most one month's file is in memory |
| One batch | All events of the same patient in the same second |
| Events after death | The engine no longer processes them, only counts them: 5,076 in replay, 4,898 in history |
| Rules (main result) | `data/processed/rules/pilot/criteria_rules.jsonl` and `trials.json` (the 2026-11-24 15:46 version) |
| Rules (secondary result) | Our own hand-written 7 trials, 71 criteria: `tests/replay/fixtures/handwritten_rules.jsonl` |
| LLM | Not called. `text` criteria are always "unknown"; we only record "one question would be asked here" |

Make-up of the pilot rules:

| Category | Criteria | Note |
|---|---|---|
| rule | 305 | 132 of them are time-dependent (window, minimum days, age) |
| text | 571 | Dependency keys: 246 are `*`, 191 are whole families such as `cond:*`, 134 are specific codes |
| unobservable | 377 | Always "unknown" |
| not_patient | 192 | Skipped |

The 100 trials by disease: asthma 21, chronic kidney disease 24, COPD 22, hypertension 22, type 2 diabetes 21 (1 of them also counts as breast cancer).

## 3. Candidate gate: which (patient, trial) pairs to track

Default rule (`--gate window`):

1. Sex matches;
2. At some time in the replay window, age is within the trial's range;
3. Up to "now", the patient has had any condition code of the trial's disease;
4. The patient is alive at this moment.

The gate is also event-driven: an index is built on the codes of each disease, and only a "new condition" event whose code is in the index lets a new pair in.
There is also `--gate now`: age must match "now"; people who are too young are let in by a timer on their birthday.
`--gate none` means no gate: track everything. Used only for small-scale comparisons.
Once a pair is in, it is always tracked. When the patient gets older or dies, the criteria themselves become "not met".

Pilot rules, all patients:

| | Patients | Patients with tracked pairs | At the start | Added during replay | Final total |
|---|---|---|---|---|---|
| All | 22,901 | 8,182 | 123,607 | 65,886 | 189,493 |
| base | 18,268 | 4,824 (26%) | 83,486 | 42,361 | 125,847 |
| enriched | 4,633 | 3,358 (72%) | 40,121 | 23,525 | 63,646 |

The number of tracked pairs grows over time: about 124,000 in 2016-11, about 157,000 in 2021-11, about 189,000 in 2026-10 (monthly numbers are in `timeseries_monthly.csv`).

Effect of the gate (same 300 patients, pilot rules):

| | Tracked pairs | Our (by batch) criterion evaluations | B1 criterion evaluations |
|---|---|---|---|
| No gate | 30,000 | 11.35 million | 264 million |
| Gate | 2,457 | 1.89 million | 51.81 million |

## 4. The five approaches

| ID | When to recheck | What to recheck |
|---|---|---|
| B1 | On every event | All criteria tracked for this patient |
| B2 | On every batch | Same as above |
| B3 | Once a day at midnight | For every patient with events that day, all tracked criteria |
| Ours (per event) | On every event | Criteria found through the dependency index, plus timers that are due |
| Ours (by batch) | On every batch | Same as above; each criterion is evaluated only once per batch |

- Our two approaches are **actually run** (two engines run on the same events at the same time).
- B1, B2, B3 are **counted**: number of tracked criteria × number of rechecks. How many "result changes they see" is derived from the exact result timeline in our engine.
- B1 to B3 have no timers: they are triggered only by events. With timers they would only cost more.
- The "identical, so do not ask again" cache: keyed by (patient, criterion, hash of the record facts this criterion depends on). Record facts only grow, never shrink, so the cache is invalidated only when a new event arrives on the data it depends on (or the patient dies).

### 4.1 Main result: pilot rules, all patients (replay part, initial evaluation excluded)

| Approach | Criterion evaluations | of which rule | of which text (= LLM calls without cache) | of which unobservable | LLM calls with cache | Result changes seen |
|---|---|---|---|---|---|---|
| B1 | 5,632,350,451 | 1,479,747,958 | 2,473,895,418 | 1,678,707,075 | 1,307,331,767 | 665,440 |
| B2 | 710,338,106 | 184,607,450 | 313,196,256 | 212,534,400 | 182,270,707 | 433,361 |
| B3 | 260,332,064 | 66,811,348 | 115,278,207 | 78,242,509 | 76,519,486 | 420,794 |
| Ours (per event) | 1,314,397,353 | 6,947,398 | 1,307,331,767 | 118,188 | 1,307,331,767 | 667,549 |
| Ours (by batch) | **187,969,913** | **5,581,018** | **182,270,707** | 118,188 | 182,270,707 | 460,702 |

- Timers fired 74,868 times (the same for both approaches).
- Trial states that really changed: ours (by batch) 215,388 times, (per event) 289,818 times. The extra ones per event are back-and-forth changes in the middle of a batch.
- Initial evaluation (the same for all five approaches): rule 376,712, text 700,643, unobservable 479,823. Pairs added during replay: rule 191,740, text 368,131, unobservable 242,770.
- We almost never evaluate unobservable criteria (only once when the patient dies); the baselines evaluate them every time. But evaluating them costs nothing anyway.

Ours (by batch) as a share of each baseline:

| Baseline | All criterion evaluations | rule | LLM (no cache) | LLM (both cached) |
|---|---|---|---|---|
| B1 | 3.3% | 0.38% | 7.4% | 13.9% |
| B2 | 26.5% | 3.0% | 58.2% | 100% |
| B3 | 72.2% | 8.4% | 158% | 238% |

### 4.2 Why LLM calls save so little

| Dependency key of text criteria | Criteria | Ours (by batch) | B2 | Ours / B2 |
|---|---|---|---|---|
| Specific codes | 134 | 3.95 million | 75.95 million | 5.2% |
| Whole family (such as `cond:*`) | 191 | 36.38 million | 95.31 million | 38% |
| `*` (any event) | 246 | 141.9 million | 141.9 million | 100% |

Criteria with `*` must be asked again on every batch, the same as B2. They make up 78% of our LLM calls.
Writing narrower dependency keys for these criteria is the most direct way to save LLM calls (this needs a change to the translator; see section 9).

### 4.3 Only criteria "triggered at least once"

Triggered = touched by an ordinary event or a timer (a patient's death touches all criteria and does not count).
Of the 1,253 criteria that need evaluation in the pilot rules, 832 were triggered: 274 of 305 rule, 558 of 571 text, 0 unobservable.

| Approach | Criterion evaluations (triggered only) | Ours (by batch) as a share |
|---|---|---|
| B1 | 3,729,141,945 | 5.0% |
| B2 | 469,549,206 | 40.0% |
| B3 | 171,701,354 | 109% |
| Ours (by batch) | 187,835,993 | |

Removing criteria that are never triggered (mostly unobservable) cuts the baselines' work by one third, so the share we save gets smaller. The report must use this row.

### 4.4 base and enriched separately

| | Events | Events touching no criterion | B2 criterion evaluations | Ours (by batch) | Share |
|---|---|---|---|---|---|
| base | 15.15 million | 40.2% | 526 million | 138 million | 26.3% |
| enriched | 4.04 million | 18.5% | 184 million | 49.53 million | 26.9% |

enriched are selected patients (asthma, COPD, cancer). 72% have at least one tracked pair (base 26%), so their events touch criteria more easily. Prevalence and trigger rates should be taken from base.

### 4.5 B3 and baselines without timers: how late results are seen

| | Note | Number |
|---|---|---|
| B3, per event | From the event to midnight that night | 12.0 hours on average, at most 1 day |
| B1, result changes | Of 665,000 changes, 72,000 (10.8%) are caused by time passing and are seen only at the patient's next event | 29,000 of them are 30 days to 1 year late |
| B2, result changes | 60,000 of 433,000 (13.8%) are late | Same as above |
| B3, result changes | Almost all of 421,000 are late (at best until midnight) | 172 hours on average |
| Never seen by the end | About 1,264 each for B1/B2/B3 | The patient had no more events afterwards |
| Ours | Updated as soon as the event or timer is due | 0 |

For "result changes seen", B1 is close to ours (per event), while B2 and B3 see far fewer, because they look less often: when a result changes and changes back, they do not see it (B2 13,013 times, B3 18,930 times).

## 5. How many criteria each event touches

Pilot rules, all patients, by event kind (ours, per event):

| Event kind | Events | Mean criteria touched | Touch none |
|---|---|---|---|
| Labs, observations | 13,215,961 | 71.4 | 34.1% |
| Procedures | 2,400,421 | 51.5 | 44.5% |
| Encounters | 936,813 | 46.6 | 45.9% |
| Drug start | 821,505 | 88.6 | 20.7% |
| Drug stop | 802,935 | 89.8 | 19.9% |
| New condition | 512,885 | 56.9 | 50.7% |
| Condition end | 488,752 | 58.7 | 49.5% |
| Death | 1,511 | 253.5 | 31.2% |
| **All** | 19,180,783 | **68.5** | **35.7%** |

- Events that touch nothing (35.7%) are almost all events of "patients with no tracked pair" (35.6%). As soon as a patient has one tracked pair, the text criteria with `*` are always touched.
- With the hand-written rules (no large number of `*`), it is completely different: only 0.97 criteria touched on average, and 53% touch none.
- Details per dependency key are in `trigger_by_key.csv`.

## 6. Comparison with full recompute (a small version of experiment 2)

Method: a checkpoint every 6 simulated months (plus one at the end of replay), 20 in total. A subset of patients is sampled (by a hash of the patient ID, independent of how processes are split), and the engine's current results are compared one by one with the results of `full_recompute` computed from scratch.

| Run | Criterion results compared | Mismatches | Trial states compared | Mismatches |
|---|---|---|---|---|
| Pilot rules, all patients, 5% sampled | 1,928,751 (time-dependent rule 183,894) | **0** | 153,638 | **0** |
| Pilot rules, 1,000 people, 10% sampled | 223,851 (time-dependent rule 21,601) | **0** | 17,591 | **0** |
| Same, **timers turned off** | 223,851 | **1,820, all time-dependent rule** | 17,591 | **1,551** |
| Hand-written rules, all patients, 5% sampled | 112,239 | 0 | 11,212 | 0 |
| Hand-written rules, 1,000 people, timers off | 13,116 | 613, all time-dependent rule | 1,302 | 491 |

Rules without time dependence, text and unobservable have 0 mismatches even with timers off. The per-event and by-batch engines also agree exactly at every checkpoint.
For text criteria we can only compare "both unknown" here. A comparison with real LLM calls is left to the full version of experiment 2.

## 7. The counts are correct: actually running the baselines

With 300 patients (sampled again from the 1,000-person sample, seed 6894; 234,000 events, 37,000 batches), all five approaches were actually run:
B1 and B2 use `RecheckAllEngine` (timers off); B3 calls `recheck` at midnight each day for patients with events that day; our two use `IncrementalEngine`.
The cache uses real SHA-1 hashes (patient, criterion, all facts this criterion depends on).

Pilot rule results (**actually run numbers = counted numbers, every item identical**):

| Approach | rule evaluations | text evaluations | Result changes | LLM calls with cache | Timers |
|---|---|---|---|---|---|
| B1 | 17,732,895 | 29,978,136 | 7,858 | 15,903,677 | |
| B2 | 2,155,518 | 3,716,551 | 4,910 | 2,170,510 | |
| B3 | 754,961 | 1,331,960 | 4,842 | 889,934 | |
| Ours (per event) | 80,806 | 15,903,677 | 7,891 | 15,903,677 | 937 |
| Ours (by batch) | 66,215 | 2,170,510 | 5,289 | 2,170,510 | 937 |

The unobservable evaluations, initial evaluations and evaluations of newly added pairs also match (`baseline_verification` in `metrics.json`). The hand-written rules also all match. Actually running the pilot rules took 25 minutes; counting took only a few seconds.

## 8. Who can take part: eligible, possibly eligible, ineligible

Pilot rules, the 189,493 pairs at the end of replay (2026-11-01):

| | All | base | enriched |
|---|---|---|---|
| Eligible (eligible) | 2,442 | 2,098 | 344 |
| Possibly eligible (possible) | 97,800 | 64,019 | 33,781 |
| Ineligible (ineligible) | 89,251 (30,730 of them because the patient died) | 59,730 | 29,521 |
| Was eligible at some point during replay | 3,147 | 2,551 | 596 |
| Only one criterion left (blocking = 1) | Possibly eligible 2,267; ineligible 1,864 | | |

Of the 97,800 possibly eligible pairs:

- **87,804 pairs (90%) are held up only by text / unobservable / criteria whose direction (inclusion or exclusion) is unclear**; all rule criteria passed.
- 9,996 pairs still have a rule criterion that is "unknown" (mostly no lab result inside the window).

So there are many "possibly eligible" because the text criteria have not yet been given to the LLM and the synthetic records do not contain that data, not because the rules cannot be computed.
In the hand-written rules every trial has text and unobservable criteria, so not a single pair is "eligible" (at the end, 4,636 pairs possibly eligible, 8,968 pairs ineligible).

Monthly counts of the three states are in `trial_status_counts_monthly.csv`.

## 9. Things we must state honestly

1. **Many criteria are never triggered.** Of the 1,253 criteria that need evaluation in the pilot rules, only 832 were triggered (not a single unobservable one). Counting only triggered criteria, ours (by batch) as a share of B2 goes from 26.5% to 40.0% (section 4.3).
2. **LLM calls save little, mainly because of `*` dependency keys.** If the baseline also gets the same identical-input cache, B2 asks the LLM as many times as we do. Our real extra benefits are: no hash needs to be computed for every check, rule criteria need no recompute (rule needs only 3%), and results update immediately. B3 with the cache asks even fewer times, but each event's result is 12 hours late on average, and the result changes it sees are 172 hours late on average (about 7 days, because changes caused by time passing wait until the patient's next day with an event). The report must not say "LLM calls cut by more than 90%".
3. **The enriched population raises prevalence and trigger rates.** 72% of enriched patients have tracked pairs; base only 26%. Trigger rates and shares must be reported separately; prevalence uses base only.
4. **Synthetic records have few codes**, so the share of criteria that can be written as rule is low (pilot 305 / 1,253 = 24%).
5. **B1 to B3 have no timers.** With timers they would cost more, but would not be more timely (the lateness in section 4.5 is their problem).
6. **The "judging" of text criteria is fake**: always "unknown". So a text criterion never makes a trial ineligible, and never produces a "change"; real LLM judging would bring more changes and more trial-state changes.
7. **Once a pair is in, it never leaves.** This makes the number of tracked pairs only grow (189,000 pairs at the end, 31,000 of which belong to patients who have died). Pairs of dead patients could be removed, but this time they were not, so that the comparison with full recompute works.
8. **The gate used "age matches at some time in the replay window"**, which knows the future. A real system should use `--gate now` (age matches now; those too young wait for their birthday). Both have tests; the big numbers this time use `window`.
9. The pilot rules were generated at 15:46. If the translator changes later, re-run (see the commands in section 11).

## 10. Speed and memory

| Run | Processes | Time | Events/s (wall clock) | Max memory per process |
|---|---|---|---|---|
| Pilot rules, all patients | 22 | 380 s | 50,476 | 616 MB |
| Hand-written rules, all patients | 22 | 95 s | 202,618 | 681 MB |
| Pilot rules, 1,000 people | 12 | 51 s | 15,625 | 470 MB |

- Processes at the same time use at most about 22 × 0.6 GB ≈ 13.5 GB (this machine has 31 GB).
- With the pilot rules, about 2,800 events per CPU second; the slow part is the many criteria each event must evaluate (68 on average, mostly text criteria with `*`).
- Each partition must read all monthly files once and pick out its own patients. Reading files takes about 3–4 s per partition.
- The result is exactly the same however many processes are used and however patients are split (test `tests/replay/test_parallel.py`: 1 partition, 5 partitions, 2 processes with 4 partitions; `metrics.json`, the state-change table and the monthly tables are byte-identical).

## 11. How to re-run

After v2 the script's defaults changed (gate defaults to `now`, patients are no longer tracked after death, and pilot v2 rules are used by default when present). To re-run the v1 results, add `--rules data\processed\rules\pilot\criteria_rules.jsonl --gate window --keep-dead` (this is R0 in section 14).

```powershell
# Main result: pilot rules, all patients (about 6–7 minutes)
.venv\Scripts\python jobs\06_local_replay.py --sample 0 --workers 22 --consistency-fraction 0.05

# 1,000-person sample + real-run verification of the baselines on 300 people (verification about 25 minutes)
.venv\Scripts\python jobs\06_local_replay.py --sample 1000 --workers 12 --verify-baselines 300

# Timers turned off (the baseline for experiment 2)
.venv\Scripts\python jobs\06_local_replay.py --sample 1000 --workers 12 --no-timers --no-status-changes

# Effect of the gate (300 people, no gate / gate)
.venv\Scripts\python jobs\06_local_replay.py --sample 300 --workers 12 --gate none --no-status-changes
.venv\Scripts\python jobs\06_local_replay.py --sample 300 --workers 12 --no-status-changes --run-name pilot_300p_gate-window

# Hand-written rules: append to any command above
#   --rules tests\replay\fixtures\handwritten_rules.jsonl

# Tests
.venv\Scripts\python -m pytest tests\replay tests\match
```

Without `--rules`, the pilot rules are used if present, otherwise the hand-written rules. `--trials` defaults to `trials.json` in the same directory.
Other options: `--gate window|now|none`, `--months 2016-11:2017-12` (replay only a range), `--checkpoint-months`, `--run-name`.

## 12. Output files

`data/processed/replay/<run-name>/`:

| File | Content |
|---|---|
| `metrics.json` | Run settings, time, speed, memory, gate, the five approaches (all / base / enriched / triggered only), lateness, trigger statistics, consistency, eligibility, real-run verification |
| `timeseries_monthly.csv` | Per month per cohort: events, batches, tracked pairs, criterion evaluations of the five approaches, LLM calls (with and without cache), result changes, timers, state changes |
| `trial_status_counts_monthly.csv` | Pair counts in the three states at the end of each month |
| `status_changes.parquet` | Every time a (patient, trial) state or its number of items left changes: time, from what to what, cause (initial / newly added / event / timer), which criteria, which event caused it. 612,039 rows for the full pilot run; used by the web page |
| `trigger_by_kind.csv`, `trigger_by_key.csv` | Per event kind and per dependency key, mean criteria touched and how many touch none |
| `criteria_activity.csv` | How many times each criterion was evaluated by each of the five approaches |
| `trial_status_final.csv` | Pair counts in the three states for each trial at the end |

## 13. Next step: connecting to Spark

One step for one patient is written as a pure function (`src/ctm/replay/step.py`):
`patient_step(rule context, patient JSON state, one batch of events) → (new JSON state, state changes)`.
The JSON state holds the record facts, tracked trials, each criterion's result, trial states, timers, and the gate's birthday timers. Tests show that saving to JSON and reading back step by step gives exactly the same result as running in memory throughout.

Connecting to Spark Structured Streaming:

- Kafka events are grouped by `patient_id`, using an operator that keeps state per key (`transformWithStateInPandas`, or the older `applyInPandasWithState`); the state is this JSON.
- In each micro-batch, for each patient, call `patient_step` on each batch of events in time order.
- Use `next_wakeup(state)` to register an event-time timer for this patient; when it is due, call `patient_step(..., None, until=time)`.
- Broadcast the rule file to every executor and build the context once.
- State changes are written to PostgreSQL in `foreachBatch`.


---

# Second version (v2): why LLM calls are so many, and how to bring them down

Written in the evening of 2026-11-24. The same 22,901 patients and the same 19.19 million events, five full runs (R0 to R4). Each run changes only one thing, to see how much each thing saves.
The baselines (B1, B2, B3) also get the same cost-saving methods (cache, cascade), so the comparison is fair.

## 14. Conclusions first (v2)

- Main result R4 (new rules + gate `now` + no tracking after death + cascade): ours (by batch) asks the LLM **3.73 million times** in 10 years in total, **49 times** fewer than v1's 183 million. At the cloud unit price that is about **US$4,100**; with a local model about **35 GPU days** (0.8 s per call), which easily keeps up when spread over 10 years.
- The savings come mainly not from the "dependency index" itself, but from two things: **the new rules no longer use `*`** (R1 → R3, 93% fewer), and the **cascade** (pairs already ruled out are not asked; R3 → R4, another 68% fewer).
- **Against a fair baseline: B2 with a "cache by dependency key" and the cascade asks the LLM almost as often as we do (3.69 million vs 3.73 million).** B3 with these two asks a little less (3.5 million), but each record takes effect 12 hours late on average, and the result changes it sees are about 9 days late on average. So the sentence "asks the LLM far fewer times than the baseline" **must not be said**.
- What can be said: for rule criteria we need only 3% of B2's evaluations; for all criterion evaluations only 1.6% of B2; results have no delay; and for the baseline to ask the LLM as little as we do, it must first have our extraction of "which data each criterion depends on" (the cache by dependency key cannot exist without it). Caching only on "whether the whole record changed" saves almost nothing.
- 5 runs, each compared with a full recompute at 20 checkpoints: trial states have **0 mismatches**; the R4 configuration with timers off has 1,427.
- For every baseline and every combination of cache and cascade, "counted" and "actually run" match item by item on 300 patients (section 20).
- In R4, 75% of events touch no criterion at all (v1: 36%).

## 15. Five runs: what each change bought

| Run | Rules | Gate | After death | Cascade | Final tracked pairs | Ours (by batch) LLM calls | Change | Per tracked patient per year | Cloud cost |
|---|---|---|---|---|---|---|---|---|---|
| R0 | v1 | window | Keep tracking | Off | 189,493 | 183,339,481 | | 2,938 | about US$202,000 |
| R1 | v1 | now | Not tracked | Off | 156,857 | 176,639,881 | −3.7% vs R0 | 2,841 | about US$194,000 |
| R2 | v1 | now | Not tracked | **On** | 156,857 | 94,289,688 | −47% vs R1 | 1,517 | about US$104,000 |
| R3 | **v2** | now | Not tracked | Off | 156,857 | 11,659,815 | −93% vs R1 | 188 | about US$13,000 |
| R4 | v2 | now | Not tracked | **On** | 156,857 | **3,726,197** | −68% vs R3 | **60** | **about US$4,100** |

- LLM calls include the initial evaluation at the start and newly added pairs (277,000 in R4), not only replay.
- "Cloud cost" uses the measured unit price of about US$0.0011 per call (`docs/setup/04_models.md`: ordinary calls + prompt caching; 0.001 can be used for a rough estimate).
- R0 is v1's main result, re-run once under the new counting method; not a single original v1 number changed.
- R0 → R1: the gate changed to "age matches now", so 12,000 fewer pairs are tracked at the start, and they come in later on their birthday; the 29,510 pairs of dead patients report "ineligible" once at death and are then removed. The saving is small (3.7%), because there are no events after death anyway.
- R1 → R2: cascade. For pairs ruled out by a rule, text criteria are not asked; they are asked later once the pair is no longer ruled out. With v1 rules, 47% fewer.
- R1 → R3: new rules. The v2 rules have **not a single `*`** (v1 had 246); 309 text criteria list specific codes, and only 9 are whole families; also 243 became `human` (can only be confirmed by a person, never asked of the LLM), and 150 rules carry "a part that cannot be judged" (`opaque`). 93% fewer.
- R3 → R4: turning on the cascade on top of the new rules gives another 68% fewer.

Make-up of the v2 rules: rule 495 (183 of them time-dependent, 150 with a part that cannot be judged), text 318, human 243, unobservable 322, not_patient 67.

## 16. Against a fair baseline (main result R4)

The baselines also get two cost-saving methods:

- **Cache**, three kinds: no cache; "whole record" cache (reuse the last answer only if the patient's record has not changed at all); "by dependency key" cache (reuse if the data this criterion depends on has not changed).
- **Cascade**: on each recheck the baseline first evaluates all rule criteria, so at that moment it knows exactly which pairs are already ruled out (patient died, or a rule criterion failed). Text criteria of those pairs are not asked; they are asked at the next recheck if the pair is no longer ruled out then. The baseline has no timers; between two rechecks it does not know about changes and does not need to.

R4, number of times the LLM is asked (initial evaluation and newly added pairs included):

| Approach | No cache | Whole-record cache | Cache by dependency key | Cascade + no cache | Cascade + whole record | **Cascade + by dependency key** |
|---|---|---|---|---|---|---|
| B1 per event | 1.297 billion | 1.297 billion | 37.48 million | 363 million | 363 million | **11.76 million** |
| B2 by batch | 164 million | 164 million | 11.66 million | 46.51 million | 46.51 million | **3.69 million** |
| B3 nightly | 60.29 million | 60.28 million | 10.90 million | 17.93 million | 17.92 million | **3.50 million** |
| Ours (per event) | | | | | | 11.77 million |
| Ours (by batch) | | | | | | **3.73 million** |

- **The whole-record cache is almost useless**: before each recheck in B1 and B2 the patient has just had a new record, so it is exactly the same as no cache; B3 can reuse only for "pairs newly added after the last record of the day" (14,000 times in 10 years).
- **B2 with cache by dependency key + cascade is almost the same as ours (by batch)**: ours is 1% more (36,000 calls), because when a pair is no longer ruled out we ask right away, while B2 waits for the patient's next batch of records, and if the pair is ruled out again in between it does not ask. The same holds per event: B1 11.76 million, ours (per event) 11.77 million.
- B3 is the lowest (3.5 million), at the cost of lateness: each record takes effect 12.0 hours late on average; the result changes it sees are 220 hours late on average (about 9 days), because changes caused by time passing wait until the patient's next day with a record.
- Not a single one of our LLM calls could be saved by the "cache by dependency key": every time we ask, either the data this criterion depends on has just changed, or this pair has just stopped being ruled out (verified with real hashes in the actual run).

Other work (R4, replay part):

| Approach | Criterion evaluations | of which rules | Ours (by batch) as a share |
|---|---|---|---|
| B1 | 5.99 billion | 2.21 billion | 0.20% |
| B2 | 751 million | 276 million | 1.57% (rules 2.95%) |
| B3 | 272 million | 99.09 million | 4.3% |
| Ours (per event) | 22.45 million | 10.78 million | |
| Ours (by batch) | 11.76 million | 8.14 million | |

Counting only triggered criteria (723: rules 432, text 291), ours (by batch) is 2.9% of B2.
The "evaluation" of `human` and `unobservable` costs nothing, but the baselines go through them every time.

## 17. Can we afford it

R4, 10 years, 8,181 patients who were ever tracked (total tracked-and-alive time 62,166 patient-years, 1,346,079 pair-years):

| Approach | LLM calls | Per patient per year | Per pair per year | Cloud (US$) | Local model (GPU days) |
|---|---|---|---|---|---|
| B1 no cache | 1.297 billion | 20,858 | 963 | about 1.43 million | 12,006 |
| B2 no cache | 164 million | 2,640 | 122 | about 181,000 | 1,520 |
| B3 no cache | 60.29 million | 970 | 45 | about 66,000 | 558 |
| B2 cascade + by dependency key | 3.69 million | 59 | 2.7 | about 4,060 | 34 |
| B3 cascade + by dependency key | 3.50 million | 56 | 2.6 | about 3,850 | 32 |
| Ours (by batch) | **3.73 million** | **60** | **2.8** | **about 4,100** | **34.5** |
| Ours (by batch), v1 rules, no cascade (R1) | 177 million | 2,841 | 131 | about 194,000 | 1,636 |

- The local model is free but slow: about 0.8 s per call. R4's 3.73 million calls add up to about 35 GPU days. Spread over 10 simulated years, each simulated day needs only about 14 minutes of GPU time; one card is enough.
- Cloud: about US$4,100 / 10 years, about US$410 per year. The practical setup is that the local model answers first, and only uncertain cases are escalated to the cloud.
- None of the baselines without a cache is affordable (B2 about US$180,000, B1 about US$1.43 million).

## 18. Which LLM calls remain (R4, our 3.73 million by batch)

By cause:

| Cause | Calls | Share |
|---|---|---|
| A record in this batch touched data it depends on | 3,334,599 | 89.5% |
| Initial evaluation at the start of replay | 178,235 | 4.8% |
| Pairs newly added during replay | 98,665 | 2.6% |
| Timer due, pair no longer ruled out, deferred question asked | 90,130 | 2.4% |
| Rule result changed, pair no longer ruled out, deferred question asked | 24,568 | 0.7% |

Engine counters: deferred questions (stale earlier, asked later) total 161,992 (including those that happened to be stale when touched); the cascade saved 7,933,618 calls in total (text criteria were touched 11,659,815 times).

By how the dependency key is written: specific codes 3,504,379 calls (94%), whole families 221,818 (6%, from 9 criteria), `*` 0.
By event kind: labs 1.31 million, drugs 1.18 million, encounters 430,000, procedures 310,000, conditions 100,000.

Most-triggered dependency keys (top 30; the full table is in `llm_calls_by_key.csv`):

| Key | Calls | What it is |
|---|---|---|
| proc:SNOMED:265764009 | 258,555 | Dialysis |
| med:RXNORM:314076 | 238,094 | Lisinopril 10 mg |
| lab:LOINC:33914-3 | 222,229 | eGFR |
| med:RXNORM:308136 | 173,628 | Amlodipine 2.5 mg |
| med:RXNORM:310798 | 171,471 | Hydrochlorothiazide 25 mg |
| enc:SNOMED:185349003 | 157,448 | Encounter (check-up) |
| lab:LOINC:8480-6 | 134,881 | Systolic blood pressure |
| lab:LOINC:8462-4 | 111,930 | Diastolic blood pressure |
| med:RXNORM:106892 | 106,362 | Insulin (Humulin 70/30) |
| lab:LOINC:72514-3 | 101,682 | Pain score |
| enc:SNOMED:185347001 | 95,606 | Encounter (problem-focused) |
| lab:LOINC:2339-0 | 84,398 | Blood glucose |
| lab:LOINC:4548-4 | 80,639 | HbA1c |
| med:RXNORM:245314 | 75,461 | Albuterol nebulizer |
| med:RXNORM:205923 | 70,270 | Erythropoietin injection (dialysis patients) |
| med:RXNORM:896209 | 69,704 | Fluticasone/salmeterol |
| lab:LOINC:2345-7 | 68,896 | Glucose (serum) |
| lab:LOINC:2160-0 | 58,660 | Creatinine (serum) |
| lab:LOINC:38483-4 | 57,807 | Creatinine (blood) |
| lab:LOINC:70274-6 | 43,265 | Questionnaire score |
| enc:SNOMED:50849002 | 38,984 | Emergency visit |
| med:RXNORM:860975 | 36,111 | Metformin extended release |
| lab:LOINC:8867-4 | 31,106 | Heart rate |
| enc:SNOMED:162673000 | 30,238 | General physical exam |
| lab:LOINC:19926-5 | 29,541 | FEV1/FVC |
| lab:LOINC:39156-5 | 28,442 | BMI |
| med:RXNORM:630208 | 27,041 | Albuterol nebulizer (another strength) |
| lab:LOINC:18262-6 | 23,258 | LDL |
| enc:SNOMED:185345009 | 22,663 | Encounter (symptom-focused) |
| cond:SNOMED:314529007 | 19,365 | "Medication review"-type record |

Most of what remains is **common, highly repeated records** (dialysis, antihypertensive refills, vital signs, outpatient visits) touching text criteria that depend on them, such as "poorly controlled blood pressure" or "rapid decline in kidney function". To go lower, text criteria must depend less on this high-frequency data, or be translated into rules.

## 19. Candidate list: ruled out / candidate, N items left to confirm

This is the view the web demo will use. At the end of R4 replay (2026-11-01), 156,857 pairs:

| | Pairs |
|---|---|
| Ruled out (ineligible) | 79,896 |
| Candidates (possibly eligible + eligible) | 76,961 |
| of which fully confirmed (eligible, 0 items left) | 2,266 |
| 1 item left to confirm | 4,825 |
| 2 items left to confirm | 5,776 |
| 3 or more items left to confirm | 64,094 |

Items still to confirm among candidates, by kind:

| Kind | Items | Candidate pairs with this kind | Candidate pairs with only this 1 item left |
|---|---|---|---|
| Text, waiting for the LLM | 181,832 | 61,271 | 429 |
| Can only be confirmed by a person (human) | 170,534 | 61,311 | 2,434 |
| Not in the data (unobservable) | 209,116 | 58,215 | 875 |
| "Parts that cannot be judged" in rules | 62,248 | 38,795 | 1,087 |
| Rule computes "unknown" (mostly a missing lab) | 12,575 | 10,188 | 0 |
| Unclear whether inclusion or exclusion | 24,179 | 2,791 | 0 |

- 5,322 candidate pairs are waiting only for confirmation by a person or another data source (no text criteria, no "unknown" from rules).
- Of the 4,825 pairs with 1 item left to confirm, half (2,434) are missing only one "can only be confirmed by a person" criterion. This is the list to show a study coordinator first.
- Every state change in `status_changes.parquet` carries `to_confirm` (the number of items left to confirm after the change).

How the candidate list of a "typical" trial changes (the trial at the median of end-of-run candidate counts, NCT07655037):

| Item | Number |
|---|---|
| Candidates at the start of replay | 130 |
| Candidates at the end of replay | 463 |
| Added per month (median) | 5 |
| Removed per month (median) | 2 |
| Most added / removed in one month | 19 / 9 |
| Months with changes, out of 119 | 118 |

Candidate counts of the 100 trials at the end: min 0, lower quartile 196, median 463, upper quartile 1,261, max 5,136. Monthly additions and removals per trial are in `candidate_flow_monthly.csv`; monthly pair counts of the three states are in `trial_status_counts_monthly.csv` (now with an extra "candidate" column).

## 20. Consistency and real-run verification (v2)

Compared with full recompute (every 6 simulated months, 5% of patients sampled, 20 checkpoints). With the cascade on, only trial states and non-stale criterion results are compared (stale text criteria exist only in pairs already ruled out, and by design are not asked):

| Run | Criterion results compared | Stale text criteria not compared | Trial states compared | Mismatches |
|---|---|---|---|---|
| R0 | 1,928,751 | 0 | 153,638 | 0 |
| R1 | 1,603,541 | 0 | 129,109 | 0 |
| R2 | 1,331,308 | 272,233 | 129,109 | 0 |
| R3 | 1,754,033 | 0 | 129,109 | 0 |
| R4 | 1,530,465 | 223,568 | 129,109 | 0 |
| R4 configuration, 1,000 people, **timers off** | 182,850 | 27,688 | 15,419 | **Criteria 1,779, all time-dependent rules; trial states 1,427** |

The trial states of the per-event and by-batch engines are the same at every checkpoint.

Real-run verification: once per configuration, on 300 people sampled again from the 1,000-person sample (seed 6894). B1, B2, B3 each run two real engines, "no cascade" and "cascade", and our two are also actually run; every engine counts cache hits with real "whole record" cache keys and real "by dependency key" hashes.

| Configuration | Events | Numbers compared | All identical | Time |
|---|---|---|---|---|
| R0 | 233,664 | 67 | Yes | 15 minutes |
| R1 | 233,664 | 67 | Yes | 15 minutes |
| R2 | 233,664 | 67 | Yes | 14 minutes |
| R3 | 233,664 | 67 | Yes | 24 minutes |
| R4 | 233,664 | 67 | Yes | 24 minutes |

Details for the R4 configuration (actually run = counted; the table shows the actually run numbers):

| Engine | Rule evaluations | LLM: no cache | Whole-record cache | Cache by dependency key | Initial + newly added | Result changes |
|---|---|---|---|---|---|---|
| B1 | 26,516,163 | 15,545,245 | 15,545,245 | 466,929 | 7,167 | 11,612 |
| B1+cascade | 26,516,163 | 4,772,623 | 4,772,623 | 163,287 | 3,641 | 11,612 |
| B2 | 3,193,290 | 1,904,832 | 1,904,832 | 136,251 | 7,167 | 6,823 |
| B2+cascade | 3,193,290 | 597,496 | 597,496 | 48,399 | 3,641 | 6,823 |
| B3 | 1,103,237 | 672,501 | 672,341 | 127,435 | 7,167 | 6,577 |
| B3+cascade | 1,103,237 | 220,970 | 220,889 | 44,610 | 3,641 | 6,577 |
| ours_event | 129,755 | 163,457 |  | 163,457 | 3,641 | 11,730 |
| ours_burst | 98,704 | 48,986 |  | 48,986 | 3,641 | 7,922 |

Each configuration compares 67 numbers (every baseline, every cache, cascade on or off, our two approaches; evaluation counts for rule / text / unobservable / human, result changes, timers, initial evaluation). **All 5 configurations are identical item by item.**
On 300 people: B2 cascade + by dependency key 48,399 calls, ours (by batch) 48,986 calls, the same conclusion as on the full data.
In the unit tests, the same comparison also covers, on synthetic data, the three gates `window` / `now` / `none` and "tracking / not tracking after death".

## 21. Speed and memory (R4)

R4 was re-run once on its own to measure speed (results exactly the same as the first time):

| Item | Number |
|---|---|
| Processes | 20 (this machine has 24 cores) |
| Total time | 196 s |
| Events per second (wall clock) | 97,831 |
| Events processed per CPU second | 6,593 (R0 with v1 rules: 2,284) |
| CPU total over all processes | 3,332 s |
| Per partition on average: reading history 6.3 s, initial evaluation 0.7 s, replay 48.5 s | |
| Max memory per process | 685 MB |
| At most at the same time about | 20 × 0.7 GB ≈ 13.7 GB (this machine has 31 GB) |
| State-change table | 18.8 MB |

It is more than twice as fast as v1 because the criteria each event must evaluate dropped from 68 on average to about 1 (`*` is gone).
R0 (v1 rules) took 510 s this time, versus 380 s originally in v1: part of this is the extra bookkeeping in this version (counting cascade and cache for the baselines), and part is that the real-run verification was running at the same time. The two were not measured separately.

## 22. What we can and cannot say

**Can say:**
1. The dependency index cuts re-evaluation of **rule criteria** to 3% of rechecking everything per batch and 0.4% of rechecking everything per event, with no delay in results and 0 mismatches against full recompute; timers are required (turning them off gives over 1,400 errors).
2. LLM calls fell from v1's 183 million to 3.73 million (about US$4,100 or 35 GPU days; 10 years; 8,181 patients), **mainly through two things**: writing text-criterion dependencies down to specific codes at translation time (−93%), and the cascade (−68%). Both depend on our criterion format and engine.
3. A naive cache of the kind "re-ask when the whole record changes" is almost useless; to save LLM calls you must know which data each criterion depends on.

**Cannot say:**
1. "Asks the LLM far fewer times than the baseline." Given the same cache by dependency key and cascade, B2 asks as often as we do (3.69 million vs 3.73 million), and B3 even a little less (but 12 hours to 9 days late).
2. Numbers like "98% saved", unless it is also made clear that the baseline has no cache.
3. The judging of text criteria here is always "unknown". Real LLM answers would rule out some pairs (so the cascade would save more), and would also make some pairs change state a few more times.

**In one sentence**: the value of this system is "accurate, timely, and with LLM calls pushed down to an affordable level". But the part that was pushed down could also be achieved by an equally smart batch process; we beat it on timeliness, on two orders of magnitude fewer rule evaluations, and on the fact that the dependency information it needs is supplied by our format in the first place.

## 23. How to re-run (v2)

```powershell
$P1 = "data\processed\rules\pilot\criteria_rules.jsonl"
$P2 = "data\processed\rules\pilot_v2\criteria_rules.jsonl"
$A  = "--sample", "0", "--workers", "20", "--consistency-fraction", "0.05"
.venv\Scripts\python jobs\06_local_replay.py --rules $P1 @A --gate window --keep-dead --run-name R0_pilot_v1_window_keepdead
.venv\Scripts\python jobs\06_local_replay.py --rules $P1 @A --run-name R1_pilot_v1_now_untrack
.venv\Scripts\python jobs\06_local_replay.py --rules $P1 @A --cascade --run-name R2_pilot_v1_now_untrack_cascade
.venv\Scripts\python jobs\06_local_replay.py --rules $P2 @A --run-name R3_pilot_v2_now_untrack
.venv\Scripts\python jobs\06_local_replay.py --rules $P2 @A --cascade --run-name R4_pilot_v2_now_untrack_cascade

# Baseline with timers off (R4 configuration, 1,000 people)
.venv\Scripts\python jobs\06_local_replay.py --rules $P2 --sample 1000 --workers 12 --cascade --no-timers --no-status-changes --run-name R4_pilot_v2_1000p_cascade_notimers

# Real-run verification (R4 configuration; for other configurations use the matching options)
.venv\Scripts\python jobs\06_local_replay.py --rules $P2 --sample 1000 --workers 1 --consistency-fraction 0 --no-status-changes --verify-baselines 300 --cascade --run-name R4_pilot_v2_1000p_verify
```

New options: `--cascade` (cascade), `--keep-dead` (keep tracking after death, i.e. the v1 behaviour); the gate now defaults to `--gate now`.
New outputs: `llm_calls_by_key.csv` (our by-batch LLM calls, by dependency key), `candidate_flow_monthly.csv` (monthly additions and removals of candidates per trial); `metrics.json` adds `affordability`, `llm_causes_ours_burst`, `ours_text_counters`, and `eligibility` adds the candidate view.

## 24. Connecting to Spark (update)

One step for one patient is still the pure function `patient_step(context, patient JSON state, one batch of events)` (`src/ctm/replay/step.py`). The context now carries two switches:

- `lazy_text=True` (cascade): for pairs that are ruled out, text criteria are only marked "stale", with their ids stored in the `stale` list of the JSON state; they are asked in the step where the pair stops being ruled out. So **LLM calls happen inside this step**, which may come from a batch of events or from the step where a timer is due.
- `untrack_at_death=True`: at death each pair reports "ineligible" once; after that the JSON state no longer holds pairs, results or timers, only the record facts.

The connection is the same as in v1: a stateful operator grouped by `patient_id` (`transformWithStateInPandas`), whose state is this JSON; for each patient, call `patient_step` on each batch in time order; register event-time timers with `next_wakeup`, and when due call `patient_step(..., None, until=time)`; broadcast the rules to every executor and build the context once; write state changes to PostgreSQL in `foreachBatch`.
The test `tests/replay/test_step.py` shows, under the settings "cascade on / off" and "tracking / not tracking after death", that saving to JSON and reading back step by step gives exactly the same result as running in memory throughout.
