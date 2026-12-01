# 10 Local replay of the full rule set (R5)

Written 2026-11-25. Rules: the full conversion of scope A (`data/processed/rules/full_a/`, see `09_full_conversion.md`).
Configuration as in R4: batch processing, candidate gate `now` (the disease/age/sex check that decides which pairs are tracked), patients no longer tracked after death, cascade on, **no LLM answers at all** (text criteria are always "unknown").
Result directories: `data/processed/replay/R5_*`. No LLM was called and Docker was not used.

## 1. Conclusions first

1. **The full rule set runs to completion.** Five diseases, 1,795 trials, 27,331 criteria, 22,901 patients, 19.19 million replay events: 16 processes, **1 hour 46 minutes**, at most 715 MB per process.
2. **20 times more (patient, trial) pairs to track**: 3.72 million pairs tracked at some point, 3.13 million pairs at the end of the replay (R4 had only 157,000 pairs).
3. **At the end of the replay**: 1.706 million pairs ruled out (54%); 1.426 million candidate pairs, of which only 15,046 are fully confirmed, 29,463 have 1 item left, 88,141 have 2 items left, and **1.293 million (91%) have 3 or more items left**.
4. **90.43 million LLM requests in total** (1,423 per tracked patient per year). But **if only the latest request per (patient, criterion) is asked**, there are only **6.2 million** (6.9%).
5. **Requests are spread out; there is none of the v1 situation where "a few `*` criteria take the bulk".** The single top criterion takes only 0.84%, the top 30 take 10%, and it takes 332 criteria to reach half. By dependency style: specific codes (≤100 keys) 67.5%, "whole class" style (such as `cond:*`) 19.4% (only 258 criteria), more than 100 keys 11.2%, `*` 1.9%.
6. **Fair baselines** (with per-dependency-key caching and cascade added): B2 needs 90.07 million requests, we need 90.43 million, **almost the same** (same conclusion as R4). Our criterion evaluations are only 1.7% of B2's (rules 3.0%).
7. **Consistency**: 5% of patients sampled, 20 checkpoints, 33.81 million criterion results, 2.6 million trial statuses, **0 inconsistencies**. 1,000-patient sample with timers turned off: 73,789 errors in time-dependent rules, 57,023 errors in trial status.
8. **Speed**: 3,010 events per second (R4 had 97,831 with 20 processes). Per CPU second it is 29 times slower, mainly because each event has 25 times more criteria to re-evaluate.
9. **Judging workload** (Section 9): for all patients, asking only the latest gives 6.2 million requests; a local model needs about **783 GPU hours (33 days)**, all-cloud batch about **US$8,680**, local first + 31% cloud review about **US$2,691**. Looking only at candidate pairs with "≤2 items left" at the end: 65,000 requests, 8 hours, US$91.

## 2. Scale: measure a sample first, then run everything

| | 1,000-patient sample | All 22,901 patients |
|---|---|---|
| Processes / partitions | 14 / 70 | 16 / 320 (assigned by estimated workload, heavy ones first) |
| Time | 673 seconds | 6,374 seconds (1 hour 46 minutes) |
| Total CPU | 3,037 seconds | 86,647 seconds |
| Max memory per process | 647 MB | 715 MB |
| Main process memory | 1.0 GB | 6.7 GB (see below) |
| Patients ever tracked | 363 | 8,602 |
| Pairs tracked at the end | 139,978 | 3,131,651 |
| State per patient (JSON, 10% sampled) | mean 590 KB; tracked patients 1.72 MB; max 4.7 MB | mean 510 KB; tracked 1.41 MB; untracked 79 KB; max 5.2 MB |

- Two small problems appeared during the full run and have been fixed (only in the replay code):
  - **A partition with a few especially heavy patients drags to the end.** How heavy a patient is depends not only on the event count but also on the number of trials the patient may be tracked for. `--balance` now estimates it as "replay events × (1 + number of trials for the diseases the patient has had)", and heavy partitions run first. Even so, the slowest partition still took 32 minutes.
  - **The main process collected the results of all 320 partitions before merging, growing to 6.7 GB.** It now merges each partition as it arrives (`run_and_merge`), with exactly the same results (shown by tests); the full run was not re-run with the new code, so the new main-process memory has not been measured.
- The full run did not write the status-change table (`--no-status-changes`), because the full run would have about 30 million rows; the 1,000-patient sample did write it.

## 3. Tracked pairs and the state at the end of the replay (all patients)

| | Pairs | Share at end |
|---|---|---|
| Ever tracked | 3,720,114 | |
| Removed after death | 588,463 | |
| Tracked at end | 3,131,651 | 100% |
| Ruled out | 1,705,540 | 54.5% |
| Candidate | 1,426,111 | 45.5% |
| Candidate, fully confirmed (eligible) | 15,046 | |
| Candidate, 1 item left | 29,463 | |
| Candidate, 2 items left | 88,141 | |
| Candidate, 3 or more items left | 1,293,461 | |

Items still to confirm among candidates (one pair can have several):

| Kind | Items | Candidate pairs with this kind | Candidate pairs with only this 1 item left |
|---|---|---|---|
| Not in the data (unobservable) | 4,774,277 | 1,201,532 | 5,537 |
| Text, waiting for the LLM | 3,521,993 | 1,117,910 | 8,200 |
| Can only be confirmed by a human (human) | 3,414,095 | 1,169,374 | 5,834 |
| "Part that cannot be judged" inside a rule | 1,508,681 | 813,895 | 7,478 |
| Cannot tell inclusion from exclusion | 367,052 | 31,253 | 0 |
| Rule evaluates to "unknown" (mostly missing labs) | 352,941 | 272,592 | 2,414 |

156,299 candidate pairs wait only for a human or another data source (no text criteria, no rule "unknown").

### What rules pairs out

By the class of the "failing criteria" among ruled-out pairs (age/sex/race = rules that look only at demographics; time-dependent = rules whose result changes over time; clinical = other rules):

| Failing criteria | Ruled-out pairs | Share |
|---|---|---|
| Clinical rules only | 925,275 | 54.3% |
| Time-dependent rules only | 291,008 | 17.1% |
| Clinical + time-dependent | 229,385 | 13.4% |
| Clinical + demographic | 106,887 | 6.3% |
| Demographic only (age, sex, race) | 102,048 | 6.0% |
| Clinical + demographic + time-dependent | 30,833 | 1.8% |
| Demographic + time-dependent | 20,104 | 1.2% |

Only 6% are ruled out by age/sex alone: the candidate gate already blocks most by age and sex; what remains are finer age lines in the rules (for example 18 to 65 years, while the candidate gate uses the age range from the trial registration).

### Which criteria changed during the replay

| | In tracked trials | Evaluated during replay | Result changed |
|---|---|---|---|
| Rules | 9,849 | 9,796 | 8,220 (83%) |
| Of which only age/sex/race | 1,450 | | 726 (50%) |
| Of which time-dependent | 1,995 | | 1,872 (94%) |
| Of which other | 6,404 | | 5,622 (88%) |
| Text / not in the data / only a human can confirm | 5,406 / 6,756 / 4,522 | | 0 (no answers given, so by design always "unknown") |

1,629 rules never changed even once from start to end; the 215 rules mentioned in `09` whose thresholds lie outside the patients' data range are part of these.

## 4. By disease (all patients)

Each trial is counted only under its main disease, so the rows add up to the total. Note: trials that enroll several diseases at once (105 of them) also bring in patients with other diseases, so the "patients ever tracked" rows overlap.

| Disease | Trials | Patients ever tracked | Pairs ever tracked | Ruled out | Candidate | Candidate 0 / 1 / 2 / 3+ left | LLM requests | Per patient per year | Latest only |
|---|---|---|---|---|---|---|---|---|---|
| Type 2 diabetes | 604 | 6,093 | 1,387,242 | 732,381 | 437,930 | 9,204 / 11,419 / 28,895 / 388,412 | 28,247,087 | 605 | 1,895,731 |
| Hypertension | 353 | 7,586 | 1,265,629 | 580,422 | 510,310 | 4,329 / 10,310 / 32,370 / 463,301 | 24,339,562 | 433 | 1,978,893 |
| Chronic kidney disease | 326 | 3,379 | 458,767 | 238,017 | 126,695 | 0 / 4,491 / 5,224 / 116,980 | 22,956,219 | 988 | 599,363 |
| Asthma | 233 | 3,536 | 191,805 | 67,356 | 112,965 | 0 / 3,219 / 6,676 / 103,070 | 4,646,095 | 199 | 515,289 |
| COPD | 279 | 2,192 | 416,671 | 87,364 | 238,211 | 1,513 / 24 / 14,976 / 221,698 | 10,243,940 | 750 | 1,210,773 |
| **Total** | **1,795** | **8,602** | **3,720,114** | **1,705,540** | **1,426,111** | 15,046 / 29,463 / 88,141 / 1,293,461 | **90,432,903** | **1,423** | **6,200,049** |

- Chronic kidney disease has the most requests per patient per year (988): dialysis patients have the most records, and the single key dialysis (`proc:SNOMED:265764009`) causes 9.76 million requests.
- COPD has almost no pairs with "1 item left" (24 pairs), but 1,513 pairs are fully confirmed and 14,976 pairs have 2 items left.
- base: 1,670 per patient per year; enriched: 1,016.

## 5. Where the LLM requests concentrate

| | Count | Share |
|---|---|---|
| All requests | 90,432,903 | 100% |
| Replay start + newly entering pairs | 5,539,677 | 6.1% |
| This batch of records touched data it depends on | 83,325,804 | 92.1% |
| Timer fired, pair no longer ruled out, follow-up request | 986,988 | 1.1% |
| Rule changed, pair no longer ruled out, follow-up request | 580,434 | 0.6% |
| (Saved by the cascade: text criteria were touched 265 million times, 90.43 million requests were asked) | 174,198,631 | |

By criterion: of 5,420 text criteria, 5,076 were asked.

| Top N criteria | 1 | 10 | 30 | 100 | 300 | 1,000 |
|---|---|---|---|---|---|---|
| Share of all requests | 0.84% | 4.8% | 10.4% | 24.4% | 47.3% | 78.8% |

By dependency style:

| Style | Criteria | Requests | Share |
|---|---|---|---|
| Specific codes, ≤100 keys | 4,560 | 61,009,498 | 67.5% |
| "Whole class" (such as `cond:*`) | 258 | 17,530,681 | 19.4% |
| Specific codes, >100 keys | 577 | 10,146,102 | 11.2% |
| `*` (any record) | 25 | 1,746,622 | 1.9% |

The criteria with the most requests are almost all of the "other serious illness / chronic disease / acute illness" kind, with dependencies written as "whole class":

| Criterion | Requests | Dependency | Original text (excerpt) |
|---|---|---|---|
| NCT06575465:exc:1 | 757,130 | whole class, 3 | Individuals with other chronic diseases that might interfere with the study |
| NCT04454203:exc:12 | 506,600 | whole class, 6 | any clinically significant disease or condition that, in the opinion… |
| NCT07011147:exc:6 | 485,903 | whole class, 3 | History of bariatric surgery within 12 months… |
| NCT06274710:inc:1 | 455,519 | whole class, 5 | CKD patients … greater than a 10% risk of requiring dialysis |
| NCT06904690:inc:2 | 404,007 | whole class, 4 | No acute or untreated medical problems |
| NCT07247162:exc:20 | 377,202 | whole class, 6 | any significant acute illness within 3 weeks… |
| NCT06322056:exc:1 | 299,550 | specific, 445 | Resistant hypertension or poorly controlled hypertension… |
| NCT06614101:exc:1 | 290,482 | specific, 68 | Ongoing respiratory infection. |

The full per-criterion data is in `llm_requests_by_criterion.csv`, and per trial in `trials_detail.csv`.

Records that trigger the most: dialysis 9.76 million, eGFR 4.57 million, lisinopril 4.03 million, outpatient encounter 3.38 million, insulin 2.95 million, systolic blood pressure 2.89 million, hydrochlorothiazide 2.65 million, diastolic blood pressure 2.60 million, amlodipine 2.56 million.

**How to reduce:** there is no single criterion where "one change saves most of it". Three things can be done, ordered by how much they save:
1. **Ask only the latest** (the judge side already has `--latest-only`): 90.43 million → 6.2 million, the biggest cut.
2. The 258 "whole class" criteria take 19%: replace styles like `cond:*` with specific disease codes, or simply classify them as `human` ("the investigator considers there is a serious illness" should be judged by a human anyway).
3. The 577 with more than 100 keys take 11%: mostly of the "any cardiovascular disease" kind; remove common high-frequency records (dialysis, antihypertensive refills, vital signs) from the dependencies, or split them into rules.

## 6. Fair baselines (all patients)

LLM calls (including initial computation and newly entering pairs):

| Approach | No cache | Cascade + per-dependency-key cache |
|---|---|---|
| B1 re-check everything per event | 25.12 billion | 281 million |
| B2 re-check everything per batch | 3.17 billion | **90.07 million** |
| B3 nightly batch | 1.15 billion | 79.34 million |
| Ours (per event) | | 281 million |
| Ours (per batch) | | **90.43 million** |

Criterion evaluations (replay part):

| Approach | All criterion evaluations | Of which rules | Ours (per batch) as a share |
|---|---|---|---|
| B1 | 136.3 billion | 53.4 billion | 0.21% (rules 0.37%) |
| B2 | 17.1 billion | 6.68 billion | 1.68% (rules 2.96%) |
| B3 | 6.11 billion | 2.38 billion | 4.7% (rules 8.3%) |
| Ours (per event) | 567 million | 288 million | |
| Ours (per batch) | 287 million | 198 million | |

As in R4: when the baselines get the same per-dependency-key cache and cascade, our number of LLM requests is almost the same as B2 (0.4% more, because we ask again immediately when a pair is no longer ruled out), and B3 is 12% fewer (but results arrive 12 hours to several days late). What we save is rule computation and latency, not LLM calls.

The counting method is the same as R0–R4. Actually running the baselines under the full rule set is slow (an actual B1 run on 1,000 patients takes 5.7 billion criterion evaluations), so they were actually run only on 30 patients as a check: all 67 numbers match (see the note at the end).

## 7. Consistency

| Run | Criterion results compared | Trial statuses compared | Inconsistent |
|---|---|---|---|
| All patients, 5% sampled (1,161 patients per checkpoint), 20 checkpoints | 33,807,745 (plus 3,626,737 stale text criteria not compared) | 2,599,818 | **0** |
| 1,000 patients, 20% sampled | 8,530,407 | 651,914 | **0** |
| 1,000 patients, 20% sampled, **timers off** | 8,497,904 | 651,914 | criteria **73,789** (all time-dependent rules), trial status **57,023** |
| Cancer sample, all patients, 10% sampled | 1,553,316 | 93,585 | **0** |

The trial statuses of the per-event and per-batch engines are the same at every checkpoint. The `pilot_v2` 1,000-patient R4 configuration was re-run once, and every metric matches the earlier run (`R5_check_pilot_v2_1000p_cascade`).

## 8. Speed: why slower than R4

| | R4 (pilot_v2, 100 trials) | R5 (full_a, 1,795 trials) | Ratio |
|---|---|---|---|
| Processes | 20 | 16 | |
| Events per second (wall clock) | 97,831 | 3,010 | 1/32 |
| Events per CPU second | 6,593 | 226 | 1/29 |
| Pairs tracked at end | 156,857 | 3,131,651 | 20 |
| Criteria touched per event on average (per-event engine) | 1.16 | 29.4 | 25 |
| Our (per batch) criterion evaluations | 11.76 million | 287 million | 24 |

The slowdown is simply because there is more to do: 20 times more pairs, and 25 times more criteria to re-evaluate per event. Three more points:
- This run also ran the per-event engine at the same time (only for the B1 and "ours (per event)" baselines), whose workload is 2 times that of the per-batch engine; production needs only the per-batch engine.
- The baseline (B1–B3) bookkeeping has to maintain "ruled out or not" for every tracked pair, so this part grows with the number of pairs.
- A few patients are especially heavy (several diseases, tens of thousands of records), and one partition ran for up to 32 minutes, stretching the tail.

Engine changes that could be made but were not made in this step (in `ctm.match`, the engine core, outside the replay code):
1. **Evaluate identical rule expressions only once.** The 9,863 rules contain only 5,392 distinct expressions ("age ≥18" alone appears in 325 trials). Evaluating once per (patient, expression) and then distributing to each criterion could cut rule computation by about half.
2. **Do not store evidence in results.** Each tracked patient's state averages 1.4 MB, mostly the evidence of each result. Storing the status and the next change time is enough, and evidence can be computed on demand; memory and Spark state would both be much smaller.
3. Run only the per-batch engine in the production configuration.

## 9. Judging workload (for setting the judge budget)

Assumptions (all from existing measurements, no new calls):
- **Latest only**: for each (patient, criterion) asked at least once in the 10 years, ask only its latest request (the judge's `--latest-only`). Older versions in between are not asked.
- Local model: 2.2 judgments per second (measured 2.0–2.4, 4-way parallel).
- Cloud: batch about US$0.0014 per call (structured request).
- Local first + cloud review: the local model answers everything, and answers that would rule a patient out (measured about 31%) are sent to the cloud again; local is free, so cost = 31% × count × 0.0014.
- The text criteria here have no real answers. Real answers include "not met", which rules out more pairs, and the cascade would then save more requests, so these numbers are **high** estimates.

| Scope | Latest requests | Local GPU (2.2/s) | All-cloud batch | Local first + 31% cloud review |
|---|---|---|---|---|
| (a) All patients | 6,200,049 | 782.8 hours (32.6 days) | $8,680.07 | $2,690.82 |
| (a′) All patients, only pairs still tracked at the end | 5,384,881 | 679.9 hours (28.3 days) | $7,538.83 | $2,337.04 |
| (b) 1,000-patient sample | 266,160 | 33.6 hours (1.4 days) | $372.62 | $115.51 |
| (c) Only candidate pairs with ≤2 items left at the end | 64,932 | 8.2 hours | $90.90 | $28.18 |
| (Reference) all requests, not only the latest | 90,432,903 | 11,418 hours (476 days) | $126,606.06 | $39,247.88 |

(a) by disease:

| Disease | Latest requests | Local GPU | All-cloud batch | Local + 31% review |
|---|---|---|---|---|
| Type 2 diabetes | 1,895,731 | 239.4 hours (10.0 days) | $2,654.02 | $822.75 |
| Hypertension | 1,978,893 | 249.9 hours (10.4 days) | $2,770.45 | $858.84 |
| Chronic kidney disease | 599,363 | 75.7 hours (3.2 days) | $839.11 | $260.12 |
| Asthma | 515,289 | 65.1 hours (2.7 days) | $721.40 | $223.64 |
| COPD | 1,210,773 | 152.9 hours (6.4 days) | $1,695.08 | $525.48 |
| Total | 6,200,049 | 782.8 hours | $8,680.07 | $2,690.82 |
| Cancer sample (separate) | 372,166 | 47.0 hours | $521.03 | $161.52 |

## 10. Cancer sample (reported separately)

150 trials (breast, colorectal, lung 50 each), 2,812 criteria, all patients, same configuration:

| | Value |
|---|---|
| Time | 484 seconds (6 processes), 39,650 events per second |
| Patients ever tracked | 1,797 |
| Pairs ever tracked / tracked at end | 102,225 / 70,649 |
| Ruled out / candidate | 22,782 / 47,867 |
| Candidate 0 / 1 / 2 / 3+ left | **0** / 566 / 2,695 / 44,606 |
| LLM requests / latest only / with ≤2 items left | 9,426,349 / 372,166 / 3,936 |
| Per tracked patient per year | 982 |
| Fair baseline B2 (cascade + per dependency key) | 9,400,971 |
| Consistency | 0 inconsistencies |

- **Not a single eligible pair**: cancer criteria rely heavily on stage, ECOG and number of prior lines of therapy, which our data does not have.
- Requests are more concentrated: 46 criteria take half, the top 30 take 35%. Criteria with more than 100 keys take 34%, "whole class" 17%. The top one is "history of trauma or major surgery" (260,000 requests).
- **The lung cancer numbers are not reliable.** Only 91 patients are newly diagnosed with lung cancer during the replay and alive (about 100 alive in total). The 45 trials that enroll only lung cancer have only 12,857 pairs, but 5.03 million requests (53% of the cancer sample), 391 per pair, 10 times breast cancer: a few patients on chemotherapy have especially many records (chemotherapy drugs `RXNORM:1736854`, `583214` and chemoradiation procedures each cause 1.5–2 million requests). With so few patients, the average is driven mostly by these few people; the other 5 lung cancer trials that enroll several cancers at once also bring in breast and colorectal cancer patients. Lung cancer can only be read as individual cases and cannot be extrapolated.

## 11. Surprises

1. **Requests are very spread out.** The v1 problem was 246 `*` criteria; this time only 25 `*` remain, taking 1.9%, and the top criterion takes only 0.84%. There is no "fix one place" remedy; the most effective is asking only the latest (−93%).
2. **Requests per pair per year are about the same as R4** (3.3 vs 2.8). The total grew 24 times, almost entirely because the number of pairs grew 20 times: the full rule set did not make each criterion "more expensive", there are just more criteria.
3. **91% of candidates still have 3 or more items left**, and only 1.1% are fully confirmed. What is missing is mainly "not in the data" and "only a human can confirm", which an LLM cannot solve.
4. Among ruled-out pairs, only 6% are ruled out by age/sex alone; more than half are by clinical rules.
5. Trials that enroll several diseases at once blur "how many patients each disease has": asthma trials bring in many COPD patients, and the three groups of cancer trials cover almost the same set of patients.
6. One patient can hold up a process for more than half an hour (several diseases, tens of thousands of records, thousands of trials).

## 12. How to re-run

```powershell
# 1,000-patient sample (about 11 minutes)
.venv\Scripts\python jobs\06_local_replay.py --rules full_a_conv3 --sample 1000 --workers 14 --parts 70 --balance --cascade --consistency-fraction 0.2 --run-name R5_full_a_conv3_1000p
# Same as above, timers off
.venv\Scripts\python jobs\06_local_replay.py --rules full_a_conv3 --sample 1000 --workers 14 --parts 70 --balance --cascade --no-timers --consistency-fraction 0.2 --no-status-changes --run-name R5_full_a_conv3_1000p_notimers
# All patients (about 1 hour 50 minutes; about 0.7 GB per process, about 11.5 GB for 16 processes)
.venv\Scripts\python jobs\06_local_replay.py --rules full_a_conv3 --sample 0 --workers 16 --parts 320 --balance --cascade --consistency-fraction 0.05 --no-status-changes --run-name R5_full_a_conv3_all
# Cancer sample (about 8 minutes)
.venv\Scripts\python jobs\06_local_replay.py --rules full_a_cancer --sample 0 --workers 6 --parts 60 --balance --cascade --consistency-fraction 0.1 --no-status-changes --run-name R5_full_a_cancer_all
```

New: `--rules` accepts a rule set name (`full_a_conv3`, `full_a_cancer`, `pilot_v2`, `pilot`, `handwritten`); `--balance`; `metrics.json` has a new `full_rule_set` (overall, by disease, request concentration, which criteria changed, state size); new files `llm_requests_by_criterion.csv`, `trials_detail.csv`.

## Note: actual-run check on the full rule set

Another 30 patients were drawn from the 1,000-patient sample (seed 6894; 23,670 events, 3,276 batches), and B1, B2, B3 (each with cascade on / off) and both of our approaches were all actually run with the full rule set, with caches using real hashes. All 67 numbers (evaluation counts per criterion class, result changes, LLM calls under three cache modes, initial computation, timers) **match the counts exactly**. It took 41 minutes in a single process. The results are in `data/processed/replay/R5_full_a_conv3_verify_30p.json`.

Among these 30 patients: B2 cascade + per dependency key 67,138 calls, ours (per batch) 67,595; rule evaluations B2 6.52 million, ours 230,000.
