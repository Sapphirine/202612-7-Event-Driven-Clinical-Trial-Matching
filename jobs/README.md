# Pipeline jobs

The numbered steps of the pipeline. Each file's docstring has the exact commands and options; `--help`
lists the rest. "Spark container" means `docker compose run --rm spark python3 jobs/<file>` (the image in
`docker/spark/`); "host" means the project venv. Paths are relative to the repository root; `data/` is
not in the repository (see `scripts/download_data.py` and `docs/setup/`).

| Step | File | What it does | Runs on | Inputs | Outputs |
|---|---|---|---|---|---|
| 01 | `01_ingest_trials.py` | ClinicalTrials.gov study JSON to one row per study | Spark container | `data/raw/ctgov/ndjson/part-*.jsonl` | `data/processed/trials/` (Parquet), `data/processed/stats/job01_ingest.json` |
| 02 | `02_split_criteria.py` | Split each study's eligibility text into criterion rows (`ctm.trials.split`) | Spark container | `data/processed/trials/` | `data/processed/criteria/` (Parquet), `data/processed/stats/job02_split*.json` |
| 03 | `03_registry_stats.py` | Registry-level statistics over trials and criteria | Spark container | `data/processed/trials/`, `data/processed/criteria/` | `data/processed/stats/*.csv`, `job03_stats.json` |
| 04 | `04_build_patient_events.py` | Synthea CSV to the patient table, the monthly event files and the code vocabulary; runs the data checks | Spark container | Synthea CSV folders (`data/synthea/...`, from `scripts/gen_synthea.py`) | `data/processed/patients/`, `data/processed/events/`, `events/_MANIFEST.json`, `data/processed/vocab/` |
| 05 | `05_convert_criteria.py` | Convert criteria into rule format v1 with the model (subcommands `catalogue` ... `assemble`, `stats`, `sanity`); spend capped by `--max-usd` | host | `data/processed/criteria/`, `data/processed/trials/`, vocabulary; API key from `.env` | `data/processed/rules/<set>/criteria_rules.jsonl`, `trials.json`, `data/processed/rules/spend_ledger.jsonl` |
| 06 | `06_local_replay.py` | Offline replay of patient events through the matching engine, five strategies accounted (no Kafka, no database, no model) | host | `data/processed/events/`, `data/processed/patients/`, a rules JSONL (e.g. `tests/replay/fixtures/handwritten_rules.jsonl`) | `data/processed/replay/<run>/` (metrics, monthly series, status changes) |
| 07 | `07_replay_to_kafka.py` | Create the topics; replay events in global time order into Kafka (`patient-events`), paced or as fast as possible; end-of-replay tick | host or Spark container | `data/processed/events/`, `data/processed/patients/`; Kafka | Kafka topic `patient-events`; replayer state file (`--state`) |
| 08 | `08_stream_match.py` | Streaming matcher: Kafka to Spark Structured Streaming (`transformWithState`) to PostgreSQL (`init-state`, `run`, `clean`) | Spark container | Kafka `patient-events`; events and rules for the starting state | PostgreSQL schema (default `stream`); checkpoint in `/scratch/ctm_stream/<name>/` |
| 09 | `09_judge.py` | Answer judge requests from a file (local and/or cloud tier), resumable | host | requests JSONL or Parquet (`ctm.judge.contract`) | answers JSONL (`--out`), `data/processed/judge/cache.sqlite`, `data/processed/judge/spend_ledger.jsonl` |
| 10 | `10_judge_requests.py` | Regenerate the judge requests of the R4 configuration with their fact views and count the distinct ones | host | `data/processed/events/`, `data/processed/patients/`, rules `pilot_v2` | `data/processed/judge/r4/` (`counts.json`, `per_criterion.csv`, `sample_requests.jsonl`) |
| 11 | `11_judge_bridge.py` | Judge bridge: open judge tasks in PostgreSQL to a judge (stub by default) to answer messages on Kafka | host or Spark container | PostgreSQL schema (`--schema`) written by step 08 with `--async-judge` | answer messages on `patient-events` |
| 12 | `12_serve.py` | Web pages and read-only API (FastAPI + uvicorn) on 127.0.0.1 (default port 8893) | host | PostgreSQL schema with the stream tables (`--schema`), the rule set the stream ran with (`--rules`) | HTTP: `/`, `/patient`, `/query`, `/api/docs` |
| 13 | `13_trial_updates.py` | Trial update stream: new and changed trials matched against existing patients (`produce`, `estimate` on the host; `snapshot`, `run` in the container) | host and Spark container | fetched update days (`scripts/fetch_trial_updates.py`), Kafka `trial-updates`, patient states | PostgreSQL schema (default `stream_trialupd`), `data/processed/stream/trial_updates/<name>_batches.jsonl` |

Without any data, `scripts/quickstart.py` runs the matching engine of steps 06 and 08 on the hand-written
rule fixtures and synthetic patients in a few seconds.
