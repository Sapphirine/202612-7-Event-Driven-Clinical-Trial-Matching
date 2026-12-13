# Helper scripts

`quickstart.py` and `bootstrap.py` run with any Python 3.12 or newer from anywhere; `bootstrap.py` builds the
project venv. Run the others from the repository root with that venv (`.venv/bin/python` or
`.venv\Scripts\python`). Each script's docstring has its commands and options; `--help` lists the rest. Most
scripts need the data in `data/` and some need the Docker services (Kafka, PostgreSQL, the Spark image); the
ones that call a model API spend money and say so in their docstring. Heavy host-side scripts are meant to run
under `run_capped.py`. Run names used in the examples are explained in [docs/runs.md](../docs/runs.md).

The scripts stay in one flat folder because they locate the repository from their own path and are referenced
by that path from the docs, the `Makefile` and CI. The **Use** column says who needs a script:

- **user**: setting up, running the pipeline or the demo, or reproducing a reported result;
- **provenance**: one-off checks, comparisons and measurements behind numbers in [docs/validation.md](../docs/validation.md)
  and the experiment notes; kept so that those numbers can be traced, not needed to use the system.

## Getting started

| Script | Use | Purpose |
|---|---|---|
| `quickstart.py` | user | Five-minute tour: the matching engine on the hand-written rule fixtures and synthetic patients; standard library only, so it runs right after cloning (no install, Docker, data or API key) |
| `bootstrap.py` | user | One-command setup: creates or reuses `.venv`, installs the pinned packages and `ctm` with the dev extra, runs the tests and the quickstart, prints the next commands (`--no-tests`, `--python PATH`, `--recreate`) |

## Pipeline helpers

Inputs of the numbered jobs in [jobs/](../jobs/README.md).

| Script | Use | Purpose |
|---|---|---|
| `download_data.py` | user | Download the raw datasets into `data/raw/` |
| `ctgov_zip_to_ndjson.py` | user | Stream the ClinicalTrials.gov bulk zip into NDJSON shards (input of job 01) |
| `verify_data.py` | user | Check the downloaded data (after the two scripts above) |
| `gen_synthea.py` | user | Generate a Synthea population (CSV) and profile it (input of job 04) |
| `fetch_trial_updates.py` | user | Fetch ClinicalTrials.gov studies updated on given days (the trial update stream) |
| `convert_trial_updates.py` | user | Convert the criteria of trial updates that have no conversion yet (model API) |
| `web_load_events.py` | user | Load patient events from the event Parquet into PostgreSQL for the patient page |
| `web_snapshot.py` | user | Copy the streaming result tables into a private schema for web development |

## Demo

| Script | Use | Purpose |
|---|---|---|
| `demo_live.py` | user | Live demo: the whole pipeline on 1,000 patients, with records sent from the web page (`preflight`, `start`, `status`, `memory`, `judge`, `stop`, `reset`); see [docs/demo.md](../docs/demo.md) |
| `demo_live_judge.py` | user | Live demo judge: answers pending free-text criterion questions one at a time while the live stream runs (started by `demo_live.py`) |
| `demo_bundle.py` | user | Export the data the demo needs into one folder and restore it on another machine; see [docs/setup/05_restore_demo.md](../docs/setup/05_restore_demo.md) |
| `web_simulate_live.py` | provenance | Re-play a finished run into a scratch schema batch by batch, to test the live dashboard without Spark or Kafka |

## Experiments

One note per experiment in [docs/experiments/](../docs/experiments/README.md); Experiments 1 and 2 run
`jobs/06_local_replay.py` directly.

| Script | Use | Purpose |
|---|---|---|
| `judge_trialgpt.py` | user | Experiment 3: judge accuracy on TrialGPT's criterion-level expert annotations |
| `judge_haiku.py` | user | Experiment 3: the smaller model as a judging tier, on the rows the larger one was measured on |
| `trec_rank.py` | user | Experiment 3: TREC Clinical Trials 2021 ranking with the note-based judge |
| `trec_scoring_analysis.py` | user | Experiment 3: paired comparison of trial scorings, ties, bounds (stored answers only, no API calls) |
| `exp4_translatable.py` | user | Experiment 4: share of registry criteria the converter would turn into an executable rule |
| `exp4_label_sample.py` | user | Experiment 4: labelling checks and the registry subsample labelled by the model (Batch API) |
| `exp5_ladder.py` | user | Experiment 5: drive one stream run at fixed arrival rates and record everything |
| `exp5_clone_population.py` | user | Experiment 5: build the cloned load-test population (load testing only, never for matching results) |
| `exp5_report.py` | user | Experiment 5: per-step tables, memory and disk peaks, figures from the `exp5_ladder.py` files |
| `exp6_registry_stats.py` | user | Experiment 6, aggregation pass: who is excluded, registry-wide (streamed, no Spark) |
| `exp6_registry_charts.py` | user | Experiment 6, figures and precision of the recognition rules from the hand-check verdicts |
| `exp1_segment_estimate.py` | provenance | Experiment 1, short segment with real model calls (designed, not run): what each arm would ask the judge and what it would cost |
| `ask_order_analysis.py` | provenance | How many paid requests "one criterion per pair per round, stop at the first rule-out" would have needed |

## Validation and provenance checks

Behind [docs/validation.md](../docs/validation.md).

| Script | Use | Purpose |
|---|---|---|
| `stream_acceptance.py` | provenance | Acceptance test: 1,000 patients through Kafka, Spark and PostgreSQL against the offline replay, with a kill and restart |
| `stream_async.py` | provenance | Asynchronous judging end to end (stream, judge bridge, Kafka), checked against the offline replay |
| `stream_full_rules.py` | provenance | The stream on the full rule set: 1,000-patient run, measurements, comparison with the offline run |
| `stream_drain_check.py` | provenance | Batch drain on the full-rule-set stream (stub batch judge), checked against the offline replay |
| `stream_compare.py` | provenance | Compare what the streaming job wrote to PostgreSQL with an offline replay run |
| `stream_compare_aggregate.py` | provenance | Compare a stream run with an offline run that kept no status-change table |
| `stream_sink_compare.py` | provenance | Compare the stored results of two stream runs table by table |
| `trial_updates_check.py` | provenance | Checks of the trial update consumer (job 13): correctness against a from-scratch evaluation, idempotence |
| `stream_judge_estimate.py` | provenance | No-cost estimate of a judging drain on a stream schema |
| `stream_sample_report.py` | provenance | Read-only report of the paid sample drain: money, batches, results on the stream |
| `stream_skew.py` | provenance | How much watermark delay a multi-partition topic would need (why `patient-events` has one partition) |
| `stream_state_stats.py` | provenance | Size of the per-patient state in a streaming checkpoint (Spark container) |
| `judge_structured.py` | provenance | Structured-facts check: both judge tiers on about 200 real judge requests |
| `judge_audit.py` | provenance | Audit delivered judge answers: re-ask a random sample and report agreement |

## Benchmarks

| Script | Use | Purpose |
|---|---|---|
| `stream_perf.py` | provenance | Performance runs of the streaming job (full population, scaling, paced demo) |
| `stream_readbench.py` | provenance | Kafka read and parse cost alone (Spark container) |
| `judge_bench_local.py` | provenance | Local judging throughput on the GPU at several client concurrencies |
| `web_bench.py` | provenance | Response times of every API call the pages make |
| `web_scale_fixture.py` | provenance | Fill schema `web_dev` with a full-population-sized fixture to time the API at scale |
| `smoke/spark_io_bench.py` | provenance | Spark I/O benchmark on about 1 GB of synthetic nested JSON lines |

## Operations

| Script | Use | Purpose |
|---|---|---|
| `run_capped.py` | user | Run a command with a hard memory cap on its whole process tree (Windows Job Object; best effort elsewhere) |
| `smoke/infra_smoke.py` | user | Smoke test for Kafka and PostgreSQL from the host |
| `smoke/spark_batch_smoke.py` | user | Spark batch smoke test: JSON lines to Parquet and back, counts must match |
| `smoke/spark_stream_smoke.py` | user | Spark streaming smoke test: Kafka to Structured Streaming to an upsert into PostgreSQL |
| `smoke/llm_cloud_smoke.py` | user | Smoke test for the cloud tier (Messages API over httpx; model API) |
| `smoke/llm_batch_smoke.py` | user | Smoke test for the Message Batches API (model API) |
| `smoke/llm_local_smoke.py` | user | Smoke test for the optional local judging tier (Ollama, OpenAI-compatible endpoint) |
| `smoke/llm_cost_plan.py` | user | Cost plan for the cloud-tier workloads (arithmetic only, no API calls) |
| `smoke/_common.py`, `smoke/llm_common.py` | user | Shared settings and helpers of the smoke scripts |
| `stream_mem_watch.py` | provenance | Memory watchdog for a stream run (PSS per process group, VM memory, progress, disk) with optional stop rules |
| `stream_mem_summary.py` | provenance | Summarize a `stream_mem_watch.py` log: peaks, minimum available memory, swap |
