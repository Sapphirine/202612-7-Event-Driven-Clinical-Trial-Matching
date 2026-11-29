# Event-Driven Clinical Trial Matching

Course project for EECS E6893 Big Data Analytics (Columbia University, Fall 2026).

Team: Zihan Deng, Yuxi Luo, Wentao Li

## What it does

The system keeps every patient's clinical-trial matches up to date. When a patient gets a new record (a diagnosis, a lab result, a prescription), or when a new trial is posted, it updates who is eligible for which trial, and it re-checks only the eligibility rules that the new information can affect.

- **Offline**: Spark reads the full ClinicalTrials.gov registry (about 613K trials, 10.6 GB), splits eligibility text into single criteria, and an LLM converts criteria into executable rules. An index links each kind of patient data to the rules that use it.
- **Online**: patient records and daily trial updates flow through Kafka. Spark Structured Streaming looks up the index, re-checks the affected rules, and writes match states to PostgreSQL. Criteria that cannot be converted go to a local model first and to a cloud model when the local one is unsure.
- **Web**: a dashboard, a patient page, and a query page.

## Status

Work in progress. As of 2026-11-29:

- **Done**
  - Registry pipeline: 613,368 trials split into 7.46M criteria, with registry-wide statistics.
  - Synthetic patients: 22,901 people, 26.6M events, replayable in time order.
  - Rule format v1.1 and matching engine (dependency index, timers, cascade). It matches full recomputation exactly.
  - Converter v2, piloted on 100 trials: 34% of criteria become executable rules.
  - Local replay over ten simulated years with an ablation and a counted-and-executed comparison against three baselines.
  - Streaming pipeline (Kafka, Spark Structured Streaming, PostgreSQL). Its output equals the offline replay for all 22,901 patients, at about 29,600 events/s on 16 cores.
  - Web layer: a read-only FastAPI service on 127.0.0.1:8893 with a dashboard, a patient page and a query page. The model answers shown come from a stub, and the dashboard's auto-refresh has not yet been watched during a live replay.
  - Judging service for text criteria: Claude Haiku 5.5 with adaptive thinking (effort low) does the bulk, and Claude Sonnet 5.5 handles a small audit sample and re-checks rule-out answers. On TrialGPT's expert annotations (545-criterion test split) Haiku with thinking scores 81.8% with 2.75% wrong rule-outs, against 84.2% for Sonnet and 72.1% for the local model; the pre-set bar is met only narrowly. Total cloud spend is capped at US$60.
  - Judge answers fed back into the stream asynchronously. Engine with answers equals full recomputation, and the stream equals the offline replay fed the same answers, through four interruptions. These checks used a stub judge, not a model.
  - Full conversion, scope A: 1,795 trials and 27,331 criteria for the five non-cancer diseases. 25.6% became full rules and 10.5% partial rules, for US$20.51.
  - Replay on the full rule set (1,795 trials, 22,901 patients, no model answers): 3.13M patient-trial pairs tracked at the end, 0 mismatches against full recomputation, 90.4M LLM requests over ten simulated years. The fair baseline needs the same number of LLM requests within 0.4%, and throughput fell to about 3,000 events/s because of the larger rule set.
  - Streaming on the full rule set for the 1,000-patient sample: identical to the offline replay (684,563 status changes, 156,262 final pairs, 0 differences), about 2,500 events/s. A batch drain for judge requests (budget guard, dry run, resume after a crash, one question per pair per round) is verified with a stub judge for the equivalence checks. One small real-model smoke test also ran: Haiku 5.5 answered 380 tasks through the stream for US$0.0465, and a batch interrupted by a forced kill was resumed without a second submission.
  - Bulk judging of the 1,000-patient sample with Haiku 5.5 (every pending text criterion on candidate pairs). It used 112,979 paid requests and cost US$12.07. Text answers ruled out 21,403 of 50,014 pairs, and the stream equals the offline replay fed the same real answers. Synthetic patients have no gold labels, so this measures workload and outcomes, not accuracy.
  - Full-population stream on the full rule set (22,901 patients, 19.19M events): equal to the offline replay (16,314,423 status changes, all counters, end-of-window and per-trial tables identical). It finished on the evening of 2026-11-26 (local time) over several resumes with setting changes in between (about 2.8 h measured in total), after fixes for memory (parallel staged sink, fewer Python workers) and disk growth.
  - All-patient judging of pairs with at most 2 items left (Haiku 5.5 only, no Sonnet audit): 45,143 pairs, 58,624 paid requests, US$7.78 against an estimate of US$6.42. The measured price per paid request (US$0.000133) was 24% above the one used for the estimate. Of the 45,143 pairs, 27,468 were ruled out and 1,473 have no items left. With the same answers, the stream and the offline replay give identical final pairs on the 7,078 patients that received an answer (3,472,899 pairs, 0 differences); of 15,416,652 status-change rows on each side, 2 differ, only in which criteria the row lists (a timer and an event in the same second are recorded in one call by the stream and in two by the offline engine). Status and items left were not affected in these rows; this is shown on this data, not proved in general. No row-level comparison over all 22,901 patients exists. Synthetic patients have no gold labels, so there is no accuracy figure.
  - Bounded host memory: an earlier comparison script loaded about 32M rows into memory, reached 61 GB and exhausted the host. The comparison now runs in chunks (2.78 GB peak on the same input), and heavy host commands run under a hard memory cap (a Windows Job Object, 8 GB).
  - TREC 2021 ranking on 20 of the 75 topics (random, seed 6893), Haiku 5.5 only, Batch API, run on 2026-11-29: 51,004 paid requests, US$3.63 against an estimate of US$3.40 (the mean price per request was 6.8% above the estimate). No request errored; 64 answers could not be parsed (0.13%) and were not re-asked, so 69 of 3,958 pairs are left out and 3,889 are scored. NDCG@10 is 0.6698 [0.5604, 0.7658] with our scoring, 0.6785 [0.5588, 0.7873] with TrialGPT-style linear scoring of the same answers, and 0.3897 for random order (95% intervals by resampling topics). AUROC eligible vs excluded (topic mean) is 0.6947 with our scoring and 0.7495 with linear scoring. There is no paired significance test and no comparison with TrialGPT's published numbers; with 20 topics the intervals are wide. Details in [docs/results/15_trec2021_ranking.md](docs/results/15_trec2021_ranking.md).
  - Cloud spend so far: US$50.35 of the US$60 cap (judging US$26.07, rule conversion US$24.28), about US$9.65 left.
- **Not done yet**: a Sonnet audit of about 1,000 rule-outs (about US$1.4), pre-judging the demo patients (about US$3, a rough estimate with no measured basis at the current price), the trial-update stream consumer, experiments 4 to 6, the workshop slides (12-11), and the report and video (12-18).

The code is kept in a private GitHub repository.

## Setup

Everything runs on one Windows 11 laptop. Details, measured numbers and pitfalls are in [docs/setup/](docs/setup/) (Chinese):

| Note | Covers |
|---|---|
| [01_data.md](docs/setup/01_data.md) | ClinicalTrials.gov snapshot (613,368 trials), daily updates, TrialGPT and TREC evaluation data |
| [02_runtime.md](docs/setup/02_runtime.md) | Docker services: Kafka 4.3.2, PostgreSQL 18.7 (host port 5434), Spark (PySpark 4.2.1) in a container |
| [03_synthea.md](docs/setup/03_synthea.md) | Synthea 4.0.0 synthetic patients: settings, sizes, disease coverage, missing data |
| [04_models.md](docs/setup/04_models.md) | Local model (Ollama) and cloud model (Anthropic), smoke tests, cost estimates |

Quick start:

```powershell
copy .env.example .env                                   # then fill in ANTHROPIC_API_KEY
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt  # host tools; Spark is not installed here
docker compose up -d                                     # Kafka + PostgreSQL
docker compose --profile spark build spark               # Spark image, once
.venv\Scripts\python scripts\smoke\infra_smoke.py
docker compose run --rm spark python3 scripts/smoke/spark_batch_smoke.py
```

Data goes under `data/` and is not tracked; see `docs/setup/01_data.md` for the download scripts.

## Documents

- [docs/research_plan.md](docs/research_plan.md): design, research questions, experiments (Chinese)
- [docs/roadmap.md](docs/roadmap.md): schedule and checklists (Chinese)
- [docs/setup/](docs/setup/): environment and data setup notes (Chinese)
- [docs/design/](docs/design/): rule format specification (Chinese)
- [docs/results/](docs/results/): measured results of each stage: registry, patients, conversion pilot, local replay, streaming, web, judging, full conversion, full-rule-set replay, full-rule-set streaming, sample judging, full-population stream, all-patient judging (Chinese)
- [docs/proposal/](docs/proposal/): proposal slides and script presented on 2026-11-13

## Layout

```
src/ctm/
  trials/     registry ingest, criteria splitting
  patients/   Synthea CSV to patient events, code vocabulary
  rules/      rule format, schema, validation
  state/      per-patient state
  match/      matching engine: dependency index, timers, cascade
  convert/    LLM conversion of criteria into rules
  replay/     local replay and baseline counting
  stream/     Kafka replayer, Spark streaming job
  store/      PostgreSQL schema and sink
  api/        read-only FastAPI service for the web pages
web/        dashboard, patient and query pages (plain HTML/CSS/JS)
jobs/       numbered Spark / batch jobs (01 ingest ... 12 serve)
scripts/    data download, Synthea generation, smoke tests, streaming experiments
tests/      unit tests, one folder per package
docker/     Spark image
docs/       plan, roadmap, setup notes, design, results, proposal
data/       local data, not tracked
```

## Data sources

- ClinicalTrials.gov (U.S. National Library of Medicine), public registry
- Synthea 4.0.0, open-source synthetic patient generator; no real patient data is used
- TREC Clinical Trials Track 2021 and TrialGPT criterion-level annotations, for correctness checks

## Disclaimer

This is a research prototype. It is not medical advice and must not be used for clinical decisions.
