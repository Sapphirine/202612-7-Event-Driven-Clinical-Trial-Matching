# Experiment 1: what re-checking only the affected criteria saves

## Question

When a record arrives, our engine looks up which criteria depend on that kind of data and re-evaluates only those, plus any timers that are due. How much work does that save compared with re-checking every tracked criterion, and does it save LLM requests?

## Setup

| | |
|---|---|
| Patients | all 22,901 synthetic patients; 19.19M events replayed over ten simulated years (2016-11-01 to 2026-11-01) |
| Trials | 1,795 trials, 27,331 criteria (the five chronic diseases), all converted rules |
| Runner | offline replay (`jobs/06_local_replay.py`), no Kafka, per-batch engine |
| Model answers | none: text criteria stay "unknown", and every place where a question would be asked is counted |
| Hardware | one laptop, 16 worker processes; 1 h 46 min |

The engine processes all records of one patient with the same timestamp as one batch. It tracks a (patient, trial) pair only after the candidate gate (disease, age and sex, using only what is known at that moment), stops tracking a patient after death, and uses the cascade: once a rule rules a pair out, the pair's text criteria are not sent to the model.

Three baselines are counted from the same event log:

| Baseline | When it re-checks | What it re-checks |
|---|---|---|
| Per record | on every record | every tracked criterion of the patient |
| Per batch | on every batch (same patient, same second) | every tracked criterion of the patient |
| Nightly | once a day | every tracked criterion of every patient with a record that day |

For the fair comparison each baseline also gets the cascade and a cache keyed by the data each criterion depends on, so it asks the model again only when that data changed. The counts were checked by actually running all baselines on 300 patients of the 1,000-patient sample with the 100-trial pilot rule set (third command below): all 67 counted numbers match.

## Result

**Rule work falls to under 2% of the per-batch baseline, but LLM requests do not fall: a baseline given the same dependency cache and cascade asks the model as often as we do (0.4% fewer).** The saving in model calls comes from the dependency information and the cascade, which our rule format provides and which the fair baseline borrows. What the dependency index adds on its own is far fewer rule evaluations, no delay, and correct time-driven changes (see [Experiment 2](2_consistency.md)).

| Approach | LLM requests, no cache | LLM requests, cascade + dependency cache | Criterion evaluations | Of which rules |
|---|---|---|---|---|
| Per record | 25.12 billion | 281M | 136.3 billion | 53.4 billion |
| Per batch | 3.17 billion | 90.07M | 17.1 billion | 6.68 billion |
| Nightly | 1.15 billion | 79.34M | 6.11 billion | 2.38 billion |
| Ours, per batch | | 90.43M | 287M | 198M |

- Our criterion evaluations are 1.68% of the per-batch baseline's (rules 2.96%) and 0.21% of the per-record baseline's.
- We ask 0.4% more than the per-batch baseline because we ask again as soon as a pair stops being ruled out. The nightly baseline asks 12% fewer, but its results arrive 12 hours to several days late.
- 90.4M requests is the real workload of ten years. Asking only the latest request per (patient, criterion) leaves 6.2M; that is what makes judging a final state affordable, not a saving of the method.
- Requests are spread out: the most frequent criterion accounts for 0.84%, and 332 criteria make up half. The 258 criteria whose dependencies name a whole category (for example any diagnosis) account for 19.4%.

The same comparison on the 100-trial pilot rule set showed where the model requests went down. Starting from rules whose text criteria depended on "any record", writing concrete dependencies at conversion time cut requests by 93%, and the cascade by another 68%: from 183M to 3.73M over ten years. With the same cache and cascade, the per-batch baseline needed 3.69M.

At the end of the replay 3.13M pairs are tracked: 54.5% ruled out, and of the 1.43M candidates 91% have three or more items left to confirm, mostly data the records do not contain or items only a person can confirm.

## What it does not show

- No model answers were used. Real answers would rule some pairs out and shrink every arm through the cascade; whether they shrink the arms differently is not measured. A short segment with real model calls was designed and priced (US$0.37 to US$1.84 expected for 30 to 100 patients) but not run: the counts per arm are already exact for a judge that never rules a pair out, and a segment with 5 to 14 requesting patients could not settle the difference.
- Synthea produces a limited set of codes, so many criteria are never triggered and the share saved looks larger than it would on real records; 1,629 rules never changed during the replay.
- The baselines are counted, not run at scale; only the 300-patient run executes them.

## Reproduce

```powershell
# full rule set, all patients (about 1 h 50 min, about 0.7 GB per process)
.venv\Scripts\python jobs\06_local_replay.py --rules full_a_conv3 --sample 0 --workers 16 --parts 320 --balance --cascade --consistency-fraction 0.05 --no-status-changes --run-name R5_full_a_conv3_all
# pilot rule set, final configuration
.venv\Scripts\python jobs\06_local_replay.py --rules data\processed\rules\pilot_v2\criteria_rules.jsonl --sample 0 --workers 20 --consistency-fraction 0.05 --cascade --run-name R4_pilot_v2_now_untrack_cascade
# executed baselines on a small sample
.venv\Scripts\python jobs\06_local_replay.py --rules data\processed\rules\pilot_v2\criteria_rules.jsonl --sample 1000 --workers 1 --consistency-fraction 0 --no-status-changes --verify-baselines 300 --cascade --run-name R4_pilot_v2_1000p_verify
```

Counts per approach are in `metrics.json` of each run under `data/processed/replay/<run-name>/`.
