# Helper scripts

`quickstart.py` and `bootstrap.py` run with any Python 3.12 or newer from anywhere; `bootstrap.py` builds the
project venv. Run the others from the repository root with that venv (`.venv/bin/python` or `.venv\Scripts\python`). Each
script's docstring has its commands and options; `--help` lists the rest. Most scripts need the data in
`data/` and some need the Docker services (Kafka, PostgreSQL, the Spark image); the ones that call a
model API spend money and say so in their docstring. Heavy host-side scripts are meant to run under
`run_capped.py`.

## Demo

| Script | Purpose |
|---|---|
| `quickstart.py` | Five-minute tour: the matching engine on the hand-written rule fixtures and synthetic patients; standard library only, so it runs right after cloning (no install, Docker, data or API key) |
| `bootstrap.py` | One-command setup: creates or reuses `.venv`, installs the pinned packages and `ctm` with the dev extra, runs the tests and the quickstart, prints the next commands (`--no-tests`, `--python PATH`, `--recreate`) |
| `demo_live.py` | Live demo: the whole pipeline on 1,000 patients, with records sent from the web page (`start`, `status`, `stop`, `reset`) |
| `demo_live_judge.py` | Live demo judge: answers pending free-text criterion questions one at a time while the live stream runs |
| `demo_bundle.py` | Export the data the demo needs and restore it on another machine |
| `web_simulate_live.py` | Re-play a finished run into a scratch schema batch by batch, to test the live dashboard without Spark or Kafka |

## Data preparation

| Script | Purpose |
|---|---|
| `download_data.py` | Download the raw datasets into `data/raw/` |
| `ctgov_zip_to_ndjson.py` | Stream the ClinicalTrials.gov bulk zip into NDJSON shards (input of job 01) |
| `verify_data.py` | Check the downloaded data (after the two scripts above) |
| `gen_synthea.py` | Generate a Synthea population (CSV) and profile it (input of job 04) |
| `fetch_trial_updates.py` | Fetch ClinicalTrials.gov studies updated on given days (the trial update stream) |
| `convert_trial_updates.py` | Convert the criteria of trial updates that have no conversion yet (model API) |
| `web_load_events.py` | Load patient events from the event Parquet into PostgreSQL for the patient page |
| `web_snapshot.py` | Copy the streaming result tables into a private schema for web development |
| `web_scale_fixture.py` | Fill schema `web_dev` with a full-population-sized fixture to time the API at scale |

## Experiments

| Script | Purpose |
|---|---|
| `exp1_segment_estimate.py` | Experiment 1, short segment: count what each arm would ask the judge and what it would cost |
| `ask_order_analysis.py` | How many paid requests "one criterion per pair per round, stop at the first rule-out" would have needed |
| `exp4_translatable.py` | Experiment 4: share of registry criteria the converter would turn into an executable rule |
| `exp4_label_sample.py` | Experiment 4, paid validation sample: registry criteria labelled by the model (Batch API) |
| `exp5_clone_population.py` | Experiment 5: build the cloned load-test population (load testing only, never for matching results) |
| `exp5_ladder.py` | Experiment 5: drive one stream run at fixed arrival rates and record everything |
| `exp5_report.py` | Experiment 5: per-step tables, memory and disk peaks, figures from the `exp5_ladder.py` files |
| `exp6_registry_stats.py` | Experiment 6, aggregation pass: who is excluded, registry-wide (streamed, no Spark) |
| `exp6_registry_charts.py` | Experiment 6, figures and precision of the recognition rules from the hand-check verdicts |
| `judge_trialgpt.py` | Judge accuracy on TrialGPT's criterion-level expert annotations |
| `judge_haiku.py` | The smaller model as a judging tier, on the rows the larger one was measured on |
| `judge_structured.py` | Structured-facts check: both judge tiers on about 200 real judge requests |
| `judge_audit.py` | Audit delivered judge answers: re-ask a random sample and report agreement |
| `trec_rank.py` | TREC Clinical Trials 2021 ranking with the note-based judge |
| `trec_scoring_analysis.py` | TREC 2021: paired comparison of trial scorings, ties, bounds (stored answers only, no API calls) |
| `stream_acceptance.py` | Acceptance test: 1,000 patients through Kafka, Spark and PostgreSQL against the offline replay, with a kill and restart |
| `stream_async.py` | Asynchronous judging end to end (stream, judge bridge, Kafka), checked against the offline replay |
| `stream_full_rules.py` | The stream on the full rule set: 1,000-patient run, measurements, comparison with the offline run |
| `stream_drain_check.py` | Batch drain on the full-rule-set stream (stub batch judge), checked against the offline replay |
| `stream_compare.py` | Compare what the streaming job wrote to PostgreSQL with an offline replay run |
| `stream_compare_aggregate.py` | Compare a stream run with an offline run that kept no status-change table |
| `stream_sink_compare.py` | Compare the stored results of two stream runs table by table |
| `stream_judge_estimate.py` | No-cost estimate of a judging drain on a stream schema |
| `stream_sample_report.py` | Read-only report of the paid sample drain: money, batches, results on the stream |
| `stream_skew.py` | How much watermark delay a multi-partition topic would need (why `patient-events` has one partition) |
| `stream_state_stats.py` | Size of the per-patient state in a streaming checkpoint (Spark container) |
| `trial_updates_check.py` | Checks of the trial update consumer (job 13): correctness against a from-scratch evaluation, idempotence |

## Benchmarks

| Script | Purpose |
|---|---|
| `stream_perf.py` | Performance runs of the streaming job (full population, scaling, paced demo) |
| `stream_readbench.py` | Kafka read and parse cost alone (Spark container) |
| `judge_bench_local.py` | Local judging throughput on the GPU at several client concurrencies |
| `web_bench.py` | Response times of every API call the pages make |
| `smoke/spark_io_bench.py` | Spark I/O benchmark on about 1 GB of synthetic nested JSON lines |

## Operations

| Script | Purpose |
|---|---|
| `run_capped.py` | Run a command with a hard memory cap on its whole process tree (Windows Job Object; best effort elsewhere) |
| `stream_mem_watch.py` | Memory watchdog for a stream run (PSS per process group, VM memory, progress, disk) with optional stop rules |
| `stream_mem_summary.py` | Summarize a `stream_mem_watch.py` log: peaks, minimum available memory, swap |
| `data_archive.py` | Park large, unused data files on a remote machine and bring them back |
| `smoke/infra_smoke.py` | Smoke test for Kafka and PostgreSQL from the host |
| `smoke/spark_batch_smoke.py` | Spark batch smoke test: JSON lines to Parquet and back, counts must match |
| `smoke/spark_stream_smoke.py` | Spark streaming smoke test: Kafka to Structured Streaming to an upsert into PostgreSQL |
| `smoke/llm_local_smoke.py` | Smoke test for the local judging tier (Ollama, OpenAI-compatible endpoint) |
| `smoke/llm_cloud_smoke.py` | Smoke test for the cloud tier (Messages API over httpx; model API) |
| `smoke/llm_batch_smoke.py` | Smoke test for the Message Batches API (model API) |
| `smoke/llm_cost_plan.py` | Cost plan for the cloud-tier workloads (arithmetic only, no API calls) |
| `smoke/_common.py`, `smoke/llm_common.py` | Shared settings and helpers of the smoke scripts |
