# Event-Driven Clinical Trial Matching

Course project for EECS E6893 Big Data Analytics (Columbia University, Fall 2026).

Team: Zihan Deng, Yuxi Luo, Wentao Li

## What it does

The system keeps every patient's clinical-trial matches up to date. When a patient gets a new record (a diagnosis, a lab result, a prescription), or when a new trial is posted, it updates who is eligible for which trial, and it re-checks only the eligibility rules that the new information can affect.

- **Offline**: Spark reads the full ClinicalTrials.gov registry (about 613K trials, 10.6 GB), splits eligibility text into single criteria, and an LLM converts criteria into executable rules. An index links each kind of patient data to the rules that use it.
- **Online**: patient records and daily trial updates flow through Kafka. Spark Structured Streaming looks up the index, re-checks the affected rules, and writes match states to PostgreSQL. Criteria that cannot be converted go to a local model first and to a cloud model when the local one is unsure.
- **Web**: a dashboard, a patient page, and a query page.

## Status

Work in progress. Layer 0 (setup) is done as of 2026-11-24: the registry snapshot and evaluation data are downloaded, Kafka, PostgreSQL and Spark run in Docker and pass smoke tests, Synthea pilots are measured, and both LLM tiers (local Qwen3 8B via Ollama, cloud Claude Sonnet 5.5) are tested. Layer 1 (small end-to-end run) is next.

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
- [docs/proposal/](docs/proposal/): proposal slides and script presented on 2026-11-13

## Planned layout

```
src/        pipeline code (batch, streaming, rules, LLM service, API)
web/        dashboard
tests/      unit tests
scripts/    download and run scripts
data/       local data, not tracked
docs/       plans, proposal, report
```

## Data sources

- ClinicalTrials.gov (U.S. National Library of Medicine), public registry
- Synthea 4.0.0, open-source synthetic patient generator; no real patient data is used
- TREC Clinical Trials Track 2021 and TrialGPT criterion-level annotations, for correctness checks

## Disclaimer

This is a research prototype. It is not medical advice and must not be used for clinical decisions.
