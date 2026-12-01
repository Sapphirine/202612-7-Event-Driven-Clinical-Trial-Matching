# E6893 course project idea: real-time clinical trial matching

English title: Event-Driven Clinical Trial Matching: Compiling Eligibility Criteria into Rules for Incremental Re-evaluation over Patient Event Streams

## In one sentence

Build a system that **continuously watches the records of tens of thousands of patients. As soon as someone gets a new diagnosis, lab result or medication, it automatically decides which clinical trials that patient can now join, and it re-checks only the few eligibility criteria that the new record affects.**

## Background

Before a new drug reaches the market it goes through clinical trials, which must recruit eligible patients. Every trial has a long list of eligibility criteria, such as an age range, time since diagnosis, some measurement above a threshold, or no recent use of some drug. About 600,000 clinical trials are registered worldwide today, and sponsors often cannot recruit enough patients.

Current approaches, including TrialGPT from the US National Institutes of Health in 2024, check one patient's situation in a single pass. But a patient's situation keeps changing: a lab value that fails today may pass next month. If we want to watch tens of thousands of patients continuously, and have a large model re-check every criterion each time a new record arrives, the cost is too high.

Our idea has two steps:

1. Most eligibility criteria, such as age, diagnosis, lab values and medications, can be translated into rules. The translation is done once; after that, judging with rules costs almost nothing.
2. When a patient gets a new record, re-check only the criteria related to that record. The results of all other criteria stay unchanged.

**An example**: Zhang San is 58 and has type 2 diabetes. A trial requires HbA1c between 7% and 10%, no insulin use, and adequate kidney function.

| Time | Zhang San's new record | What the system does | Result |
|---|---|---|---|
| January | HbA1c 6.8% | Re-checks only the "HbA1c" criterion | Not eligible |
| February | Visit for a cold, tooth extraction | These two records touch no eligibility criterion; does nothing | Unchanged |
| March | HbA1c 8.2% | Re-checks only this criterion | Becomes eligible |
| May | Starts insulin | Re-checks only the "no insulin use" criterion | Not eligible again |

## How the system works

**Prepared in advance (offline)**

1. Download all trial records, about 600,000 trials and about 10 GB. This is public US government data. Use Spark to split the eligibility criteria into individual criteria, close to 10 million in total.
2. Decide whether each criterion can be translated into a rule. Method: a large model first labels tens of thousands of sampled criteria; these labels train a small classifier, which Spark then runs over all criteria.
3. Pick a few disease areas: diabetes, hypertension, chronic kidney disease, asthma and COPD, and a few common cancers. For the trials in these areas that are currently recruiting, use a large model to translate their criteria into rules, for example "age ≥ 18", "HbA1c between 7% and 10%", "no insulin in the past 6 months".
4. Build a dependency index: record which kind of data each criterion cares about, such as which diagnosis, which lab test, which drug. When a patient gets a new record of some kind, a lookup in the index tells us which criteria to re-check.

**At run time (online)**

1. Use Synthea to generate 10,000 to 20,000 synthetic patients, and replay several years of their encounters, diagnoses, lab results and medication records into Kafka in time order.
2. Spark Structured Streaming groups new records by patient and uses the dependency index to find the affected criteria.
3. Criteria that can be translated into rules are executed directly. Criteria that cannot are sent to a large model: a local model judges first, and the uncertain ones go on to a cloud model. Where the record has no relevant information, the criterion is marked "needs human review".
4. Update each patient's match state and store it in the database.

**Web pages**

- **Dashboard**: the inflow rate of patient records, how many patients currently qualify for each trial, matches gained and lost, curves of large-model call counts and cost, processing latency
- **Patient page**: open a patient to see their record timeline, plus a criterion checklist and evidence for each trial
- **Query page**: paste a free-text description of a case and match it on the spot. This page and the evaluation use the same system

## Data

| Data | Content | Scale |
|---|---|---|
| ClinicalTrials.gov | US government clinical trial registry | About 600,000 trials, about 10 GB, close to 10 million eligibility criteria |
| Synthea synthetic patients | Open-source synthetic health record generator; produces diagnoses, lab results, medications and encounter records, each with a date | Generate 10,000 to 20,000 patients, estimated at tens of GB, not yet measured |
| TREC Clinical Trials track 2021, 2022 | Free-text patient descriptions, plus expert labels of "eligible / excluded / not relevant" | 75 and 50 patients; 2021 has 35,832 "patient-trial pair" labels |
| TrialGPT public labels | Medical experts' judgment of each eligibility criterion | 1,015 per-criterion labels |

**3V**

- **Volume**: trial registry about 10 GB, close to 10 million criteria; synthetic patient records tens of GB
- **Velocity**: patient events are replayed by timestamp, with adjustable replay speed; we measure how many records per second the system can process
- **Variety**: semi-structured trial JSON and free-text criteria; tabular patient records, with diagnoses coded in SNOMED, lab tests in LOINC and drugs in RxNorm; plus free-text case descriptions

All data is public and free and contains no real patient information. All accuracy is measured against expert labels that others have already produced; we do no manual labeling.

## Tech stack

| Stage | What we use | Matching course part |
|---|---|---|
| Data cleaning, splitting, whole-registry statistics | Python, Spark | HW1 to HW3 |
| Classifier for whether a criterion can be translated | Sentence embeddings plus Spark MLlib | Machine learning part of the course |
| Patient event replay | Kafka | Stream processing part of the course |
| Real-time processing | Spark Structured Streaming | Stream processing part of the course |
| Local model | 7 to 8B quantized model | HW4 |
| Cloud model and tiered calls | Low-cost API model | Lecture 9 |
| Storage | PostgreSQL | |
| Backend and web pages | FastAPI, plus dashboard | HW3 |

Everything runs on one laptop; no paid cloud is needed.

## Experiments and expected results

| Experiment | What is compared | Expected |
|---|---|---|
| 1. How much is saved | Four approaches: re-check everything every time; cache per "patient plus criterion" and invalidate the whole patient on any new record; one nightly batch run; our dependency index. Compare large-model call counts, cost, and latency from a new record to the match update | Orders of magnitude fewer than re-checking everything, clearly fewer than per-patient caching, cost close to the nightly batch but much more timely. This is the main conclusion and the one we are most confident about |
| 2. Does it miss anything | Share of results where our approach disagrees with re-checking everything | Close to 0; criteria with time windows are reported separately |
| 3. Is it accurate | Per-criterion judging on TrialGPT's 1,015 labels, ranking on TREC 2021; compare three approaches: local model, cloud model, rules plus large model | Published results are 87% per criterion (GPT-4) and a ranking quality of 0.73. We expect rules plus a low-cost cloud model to reach above 80% per criterion; the local model will be lower, and we report it as it is |
| 4. How much can be translated | Share of criteria in the whole registry that can be translated into rules, grouped by disease and year | Prior work computed this on only a few dozen trials, giving 55% to 74%. We compute it at whole-registry scale for the first time |
| 5. System metrics | How many records per second can be processed, how long it takes to process all trials, where the bottleneck is | Give concrete numbers |

## Class demo

1. Open the dashboard and start replaying records: records scroll by, match counts change
2. Look at two curves: large-model calls for re-checking everything keep rising; ours are almost flat
3. Open a patient and see that after some lab test they became eligible for a trial; expand to see which criterion changed and what the evidence is
4. Speed up the replay and watch the system's throughput and latency
5. Paste a case description live and match it

## Why this topic

- **Full 3V**: volume, velocity and variety all have real content
- **Safe results**: the call savings are almost certain to hold; accuracy has existing expert labels, so we do not need to label anything ourselves
- **Something of our own**: a literature search found no one who has measured, at whole-registry scale, the share of criteria that can be translated into rules; nor anyone who has published the approach of "re-check only the affected criteria" with data on how many calls it saves
- **Close to the course**: Spark, Kafka stream processing, local models, tiered calls and dashboards are all taught in class
- **Within the instructor's example areas**: health

## Known issues

- **Translating criteria into queries is not new.** Work such as Criteria2Query from Prof. Weng's group at Columbia has done it. We use it as a tool, cite their work, and do not claim it as our innovation.
- **Synthetic patients have no ground truth.** So accuracy is measured only on TREC and TrialGPT; synthetic patients are used only to measure system metrics.
- **Synthea has only tables, no free-text notes.** Many criteria that cannot be translated will be judged "insufficient information". We count what share of criteria falls in this group and report it as it is.
- **We do not yet know whether a small local model is usable.** Prior work tested only GPT-4 and GPT-3.5, and GPT-3.5 was already clearly worse. In the first week we try it on the 1,015 labels.
- **Synthea's generation speed and output size are not yet measured.** It needs Java 17, which must be installed separately.
- **Required disclaimer**: this is a research prototype and does not constitute medical advice.

## Schedule and division of work

| Time | What we do |
|---|---|
| November 13 | Present the proposal in class (about 5 PPT slides) |
| 11/14 to 11/20 | Download data, split criteria with Spark, generate synthetic patients, try local and cloud models on the 1,015 labels |
| 11/21 to 11/27 | Translate criteria into rules, compute whole-registry statistics, run the TREC evaluation |
| 11/28 to 12/4 | Real-time pipeline, dependency index, the baselines, dashboard |
| 12/5 to 12/11 | Run experiments, polish the demo; report and demo in class on December 11 |
| Before December 18 | Submit report, code, video |

**Division of work**: each person owns one part of the system and the experiments for that part.

| Time | Zihan Deng: criteria processing pipeline | Yuxi Luo: real-time stream | Wentao Li: accuracy and serving |
|---|---|---|---|
| 11/14 to 11/20 | Download trial registry, split criteria with Spark | Generate Synthea patients, Kafka replay | Prepare TREC and TrialGPT labels, trial runs of local and cloud models |
| 11/21 to 11/27 | Large model translates criteria into rules, train the "translatable or not" classifier | Spark Streaming, dependency index | Extract patient information from free-text cases, TREC evaluation |
| 11/28 to 12/4 | Whole-registry translatable-share statistics (Experiment 4) | The baselines, cost and consistency experiments (Experiments 1, 2) | Match store, API, dashboard |
| 12/5 to 12/11 | System integration, demo script | Throughput test (Experiment 5) | Accuracy results (Experiment 3), demo pages |
| Before 12/18 | Report: introduction, data, methods | Report: system, cost results | Report: related work, accuracy results |

In class each person presents their own part, and each person also records their own segment of the video.
