# Event-Driven Clinical Trial Matching

Course project for EECS E6893 Big Data Analytics (Columbia University, Fall 2026).

Team: Zihan Deng, Yuxi Luo, Wentao Li

## What it does

The system keeps every patient's clinical-trial matches up to date. When a patient gets a new record (a diagnosis, a lab result, a prescription), or when a new trial is posted, it updates who is eligible for which trial, and it re-checks only the eligibility rules that the new information can affect.

- **Offline**: Spark reads the full ClinicalTrials.gov registry (about 613K trials, 10.6 GB), splits eligibility text into single criteria, and an LLM converts criteria into executable rules. An index links each kind of patient data to the rules that use it.
- **Online**: patient records and daily trial updates flow through Kafka. Spark Structured Streaming looks up the index, re-checks the affected rules, and writes match states to PostgreSQL. Criteria that cannot be converted go to a local model first and to a cloud model when the local one is unsure.
- **Web**: a dashboard, a patient page, and a query page.

## Status

Work in progress. Planning is done; implementation starts 2026-11-24.

## Documents

- [docs/research_plan.md](docs/research_plan.md): design, research questions, experiments (Chinese)
- [docs/roadmap.md](docs/roadmap.md): schedule and checklists (Chinese)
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
- Synthea, open-source synthetic patient generator; no real patient data is used
- TREC Clinical Trials Track 2021 and TrialGPT criterion-level annotations, for correctness checks

## Disclaimer

This is a research prototype. It is not medical advice and must not be used for clinical decisions.
