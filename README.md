# Event-Driven Clinical Trial Matching

Course project for EECS E6893 Big Data Analytics (Columbia University, Fall 2026).
Team: Zihan Deng, Yuxi Luo, Wentao Li.

The system keeps every patient's clinical-trial matches up to date from a stream of medical records, using eligibility rules compiled from the ClinicalTrials.gov registry. A patient's match status changes when a new record arrives, when a time window closes, or when a trial is amended, so we treat each of these as an event and recompute only the criteria that event can affect.

## Architecture

```mermaid
flowchart LR
  REG["ClinicalTrials.gov registry"] --> BATCH["Spark batch: split criteria"]
  BATCH --> CONV["Rule conversion (LLM)"]
  CONV --> RULES[("Rule set")]
  SYN["Synthea patients"] --> KAFKA["Kafka"]
  UPD["Daily trial updates"] --> KAFKA
  KAFKA --> STREAM["Spark Structured Streaming<br/>per-patient state, dependency index, timers"]
  RULES --> STREAM
  STREAM --> PG[("PostgreSQL")]
  PG --> WEB["API + web pages"]
  PG -. "free-text criteria" .-> JUDGE["LLM judge"]
  JUDGE -. "answers" .-> KAFKA
```

Criteria that the converter cannot express as rules are sent to the LLM judge; its answers come back through Kafka as one more kind of event on the patient key. The stream's output equals an offline replay of the same events row by row: for all 22,901 patients on the full rule set that is 16.3M status changes with no difference ([validation](docs/validation.md#stream-against-offline-replay)). The design is described in [docs/architecture.md](docs/architecture.md).

## Web console

Four read-only pages show the stream while it runs: the pipeline with the trace of a sent record, and each patient's timeline and matches ([docs/web.md](docs/web.md)).

![Live page: pipeline diagram with the trace of one sent record, key figures and throughput, latency and match charts](docs/figures/web_live.png)

![Patient page: timeline of records and match changes, the selected month's changes and the patient's matches](docs/figures/web_patient.png)

## What is in the data

| Data | Size |
|---|---|
| ClinicalTrials.gov registry, snapshot of 2026-11-24 | 613,368 trials, 7.46M criteria |
| Converted to rules (type 2 diabetes, hypertension, chronic kidney disease, asthma, COPD) | 1,795 trials, 27,331 criteria |
| Synthetic patients (Synthea 4.0.0) | 22,901 patients, 26.6M records, 19.19M of them replayed over ten simulated years |
| Evaluation sets | TrialGPT criterion annotations (1,015), TREC 2021 Clinical Trials (75 topics) |

## Results

Six experiments, each with its setup, limits and commands in [docs/experiments/](docs/experiments/README.md). Checks that are not experiments (stream against offline replay, rule conversion, cost) are in [docs/validation.md](docs/validation.md).

| # | Question | Answer | Note |
|---|---|---|---|
| 1 | Does re-checking only what an event affects save work? | Criterion evaluations drop to 1.7% of a re-check-everything baseline, but LLM requests do not: given the same dependency cache and cascade, the baseline needs the same number within 0.4%. | [1](docs/experiments/1_savings.md) |
| 2 | Does the incremental engine miss changes? | 0 differences from full recomputation on a 5% patient sample (35.7M criterion results). With timers off, 304,299 results are wrong, all on time-dependent rules. | [2](docs/experiments/2_consistency.md) |
| 3 | How accurate is the LLM judge? | Haiku 5.5 scores 81.8% on 545 expert-labelled criteria, meeting the 81% bar set in advance only narrowly (Sonnet 5.5: 84.2%). On 20 TREC 2021 topics our ranking (NDCG@10 0.67) is no better than TrialGPT-style linear scoring of the same answers (0.68). | [3](docs/experiments/3_judge_accuracy.md) |
| 4 | What share of registry criteria can become rules? | About 26% (plausible range 25-32%), relative to our converter's labels. The first labelling check failed its gate; a revised one passed narrowly and agreed (25.8%) without narrowing the range. The slow decline by year could not be confirmed. | [4](docs/experiments/4_convertible_share.md) |
| 5 | How many events per second does the stream sustain? | Full rule set, all patients, one laptop: 1,000 events/s sustained (median latency 83 s); 1,400 is the first failing rate. A cloned 2x population sustained 500 but not 800. | [5](docs/experiments/5_throughput.md) |
| 6 | Which patients do trials exclude, and has that changed? | Adult trials with an upper age limit: 39% in 1999-2005, about 54-55% since 2011. 45% of trials exclude pregnant or breastfeeding women. Descriptive only. | [6](docs/experiments/6_exclusions.md) |

Cloud model spending for the whole project is capped at US$60; about US$51 has been spent, split almost evenly between rule conversion and judging ([cost table](docs/validation.md#cost)).

## Quick start

**1. See it run.** Nothing to install: any Python 3.12 or newer, no packages, Docker, data or API key.

```
python scripts/quickstart.py
```

Every command in this section works unchanged in PowerShell, cmd, Git Bash and macOS or Linux shells, run from the cloned folder; `python` may be `py` on Windows or `python3` on macOS/Linux. In about a second the matching engine streams 20 generated patients through hand-written rules and prints every status change, then the next commands:

```
Event-driven clinical trial matching: quickstart (seed 7)
Rules     71 criteria in 7 trials: 49 rules, 9 free text (model), 10 not in the record, 3 not about the patient
Patients  20 synthetic (5 die), 140 patient-trial pairs tracked
Events    608 in 193 visits, 2024-01-01 to 2026-01-01 (simulated time)
```

**2. Set up and run the tests.** Needs internet access for pip and about 1.5 GB of disk.

```
python scripts/bootstrap.py
```

It creates `.venv`, installs the pinned packages and the project, runs the test suite and the quickstart, and ends with `Set up in ... Next:` and the next commands spelled for your shell. The first run takes about four minutes (install 1-2 minutes, tests about 2 minutes, with about 1,140 passed and some skipped because Kafka and PostgreSQL are not needed); running it again is safe and skips the install when nothing changed. `python scripts/bootstrap.py --no-tests` leaves out the tests. If a step fails it prints the command, its last lines of output and the likely fix.

**3. Live demo.** The 1,000-patient sample replayed through Kafka and Spark while the web pages watch, at http://127.0.0.1:8893/. This step needs much more than steps 1 and 2:

- Docker running, with the `ctm-kafka` and `ctm-postgres` containers healthy and the `ctm-spark` image built ([docs/setup/02_runtime.md](docs/setup/02_runtime.md));
- the processed data under `data/`: the converted rule set, patient events and patients ([docs/setup/06_live_demo.md](docs/setup/06_live_demo.md));
- about 11 GiB of free memory and 90 GiB of free disk on the data drive.

```
python scripts/demo_live.py preflight
python scripts/demo_live.py start
```

The script runs itself with `.venv` (step 2 creates it), whichever `python` starts it. `preflight` checks everything above, starts nothing, and prints `OK` or `FAIL` with a fix for each item; `start` runs the same checks first and prints the address when the pages are ready.

The full pipeline (downloads, Synthea, Spark jobs, model keys in `.env`) is described in the setup guides listed in [docs/README.md](docs/README.md).

## Repository layout

```
src/ctm/    the package: trials (ingest, splitting), patients, rules, state, match (engine),
            convert (LLM rule conversion), judge (LLM judge), replay, stream, trialupd, store, api, analysis
jobs/       numbered Spark and batch jobs, 01 ingest to 13 trial updates
scripts/    downloads, Synthea, smoke tests, experiment runners, demo tools
web/        dashboard, patient and query pages (plain HTML/CSS/JS)
tests/      unit tests, one folder per package
docker/     Spark image
docs/       architecture, rule format, experiments, validation, setup guides
data/       local data, not tracked
```

## Limitations

- Patients are synthetic. They carry no eligibility labels, so match accuracy on patients is not measured, and some rules never fire because Synthea does not produce the values they test.
- Judge accuracy is measured only on TrialGPT's 545-criterion test split and 20 of the 75 TREC 2021 topics, with wide intervals and no comparison with TrialGPT's published numbers.
- Checks of rule conversion, keyword rules and model disagreements were done internally by the team, not by clinicians.
- Most equivalence checks with model answers used a stub judge. Real answers cover the 1,000-patient sample and, across all patients, the pairs with at most two items left; a row-level comparison with real answers exists for 7,078 patients, not all 22,901.
- Only a small part of the population is judged by a model (the US$60 cap). Without answers, 91% of candidate pairs have three or more items left to confirm, mostly items the records cannot decide.
- Everything ran on one Windows 11 laptop, with Kafka, Spark and PostgreSQL sharing it. The full-population stream ran in several segments with settings changed between them.
- Experiment 2 on the full rule set covers a 5% patient sample. Experiment 4 is measured against our converter's labels, not ground truth. Registry trends do not control for country, phase or sponsor.
- Updated trials are matched at one simulated time and are not followed by timers afterwards.
- During a live replay the judge worker has answered with the real model only in two short runs (78 calls); the equivalence checks do not cover those answers.
- Not yet done: a run on macOS, the Experiment 1 segment with real model calls, and the Sonnet audit of rule-out answers.

## Data sources and licences

- ClinicalTrials.gov (U.S. National Library of Medicine): public data; we cite the source and the snapshot date and imply no endorsement.
- Synthea 4.0.0: open-source synthetic patient generator. No real patient data is used.
- TrialGPT criterion annotations (Jin et al., Nature Communications 2024): U.S. government work, public domain.
- TREC Clinical Trials Track 2021 (NIST): evaluation data for research use (Roberts et al.).

Terms are summarised in [docs/setup/01_data.md](docs/setup/01_data.md#licences-and-terms-of-use).

## Disclaimer

This is a research prototype. It is not medical advice and must not be used for clinical decisions.
