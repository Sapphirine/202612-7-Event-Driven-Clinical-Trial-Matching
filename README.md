# Event-Driven Clinical Trial Matching

Zihan Deng, Yuxi Luo, Wentao Li. Course project for EECS E6893 Big Data Analytics, Columbia University, Fall 2026 (project 202612-7).

The system keeps every patient's clinical-trial matches up to date from a stream of medical records, using eligibility rules compiled from the ClinicalTrials.gov registry. A patient's match status changes when a new record arrives, when a time window closes, or when a trial is amended. Each of these is treated as an event, and only the criteria that event can affect are recomputed.

- [Overview](#overview) · [Architecture](#architecture) · [Requirements](#requirements) · [Quick start](#quick-start) · [Data](#data) · [Repository layout](#repository-layout)
- [Results](#results) · [Reproducing the results](#reproducing-the-results) · [Demo](#demo) · [Limitations](#limitations)
- [Data sources and licences](#data-sources-and-licences) · [Citation](#citation) · [Acknowledgements](#acknowledgements)

## Overview

| Data | Size |
|---|---|
| ClinicalTrials.gov registry, snapshot of 2026-11-24 | 613,368 trials, 7.46M criteria |
| Converted to rules (type 2 diabetes, hypertension, chronic kidney disease, asthma, COPD) | 1,795 trials, 27,331 criteria |
| Synthetic patients (Synthea 4.0.0) | 22,901 patients, 26.6M records, 19.19M of them replayed over ten simulated years |
| Evaluation sets | TrialGPT criterion annotations (1,015), TREC 2021 Clinical Trials (75 topics) |

Main components:

- **Offline rule conversion.** Spark splits the registry's eligibility text into single criteria; a language model (Claude Sonnet 5.5) converts each criterion of the five chronic diseases into an executable rule in a three-valued [rule format](docs/design/rule_format.md), or marks it as free text, not observable in the data, or for a person to confirm.
- **Incremental matching engine.** Per patient, a dependency index maps each kind of record to the criteria that read it, and event-time timers fire when a result changes with time alone (a birthday, a closing look-back window).
- **Streaming pipeline.** Kafka, Spark Structured Streaming (`transformWithState` with RocksDB state) and PostgreSQL, with one merge transaction per micro-batch so that a batch re-run after a crash is not written twice.
- **Language-model judge.** Free-text criteria are answered asynchronously by Claude Haiku 5.5; answers return through Kafka as one more kind of event on the patient key and are applied only if the patient's facts have not changed since.
- **Web console.** Four read-only pages show the pipeline, each patient's timeline and matches, and each trial's candidates ([docs/web.md](docs/web.md)).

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

The stream's output equals an offline replay of the same events row by row: for all 22,901 patients on the full rule set that is 16.3M status changes with no difference ([validation](docs/validation.md#stream-against-offline-replay)). The design is described in [docs/architecture.md](docs/architecture.md).

![Live page: pipeline diagram with the trace of one sent record, key figures and throughput, latency and match charts](docs/figures/web_live.png)

![Patient page: timeline of records and match changes, the selected month's changes and the patient's matches](docs/figures/web_patient.png)

## Requirements

| To | Needs |
|---|---|
| Run the quickstart | Python 3.12 or newer; nothing else (standard library only) |
| Run the test suite | Python 3.12 or newer (3.13 is used for development and CI), internet access for pip, about 1.5 GB of disk |
| Run the pipeline or the live demo | Docker with Kafka 4.3.2, PostgreSQL 18.7 and the Spark image (PySpark 4.2.1, OpenJDK 21) from `docker-compose.yml`; the processed data under `data/` (from the [data package](#data)); for the live demo about 11 GiB of free memory and 90 GiB of free disk |
| Rebuild everything from the sources | additionally Java 17 or newer for Synthea and an Anthropic API key for rule conversion and judging (paid); data sizes are listed in the setup guides |

All results were produced on one Windows 11 laptop (24 cores, 31.4 GB of memory) with Docker Desktop on the WSL 2 backend, which ran Kafka, Spark and PostgreSQL side by side. Exact package versions are pinned in `requirements.txt` (host) and `docker/spark/requirements.txt` (Spark image).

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

**2. Set up and run the tests.**

```
python scripts/bootstrap.py
```

It creates `.venv`, installs the pinned packages and the project, runs the test suite and the quickstart, and ends with `Set up in ... Next:` and the next commands spelled for your shell. The first run takes about four minutes (install 1-2 minutes, tests about 2 minutes, with about 1,140 passed and some skipped because Kafka and PostgreSQL are not needed); running it again is safe and skips the install when nothing changed. `python scripts/bootstrap.py --no-tests` leaves out the tests. If a step fails it prints the command, its last lines of output and the likely fix. `make setup`, `make test`, `make lint` and `make quickstart` do the same through the `Makefile`.

**3. Live demo.** The 1,000-patient sample replayed through Kafka and Spark while the web pages watch, at http://127.0.0.1:8893/. This step needs Docker and the processed data from the data package (see [Data](#data)).

```
python scripts/demo_live.py preflight
python scripts/demo_live.py start
```

The script runs itself with `.venv` (step 2 creates it), whichever `python` starts it. `preflight` checks every requirement, starts nothing, and prints `OK` or `FAIL` with a fix for each item; `start` runs the same checks first and prints the address when the pages are ready.

The full pipeline (downloads, Synthea, Spark jobs, model keys in `.env`) is described in the setup guides listed in [docs/README.md](docs/README.md).

## Data

The data is not in this repository. The processed data behind the demo and the reported numbers is published as one package, **ctm-data-v1**:

- Download: [ctm-data-v1 (Google Drive folder)](https://drive.google.com/drive/folders/15n0dI7APHRBSPENFZlGdDNEchyZERB37), with `ctm-data-v1.zip` and its checksum file `ctm-data-v1.sha256`. The folder is shared with Columbia University accounts; sign in with a Columbia account to download.
- `ctm-data-v1.zip`: 381,560,280 bytes (about 382 MB; about 538 MB unpacked).
- SHA-256 of the archive: `262478c344e132613ca8843e3cb68d93b2e595fe7920468d9777070bf566c2eb`

| Path in the package | Content |
|---|---|
| `README_DATA.md`, `LICENSES.md` | what every folder holds, snapshot dates, which file each reported number is read from; the licence and terms of every part |
| `MANIFEST.json`, `SHA256SUMS` | every file with its size, SHA-256 and the script that wrote it; the checksum list |
| `data/processed/` | the same layout as this repository's `data/`: rule sets, the 22,901 patients and the code vocabulary, the events of the 1,000-patient demo sample, judge answers, registry statistics, and the summaries of the replay, stream and experiment runs |
| `demo/` | a database-only demo bundle: PostgreSQL dumps of the stored run `stream_judge_1000` and of `web_dev.events`, with their `manifest.json` |

**Unpack and verify.** Put the two downloaded files in the repository root and run, on Linux or macOS:

```
sha256sum -c ctm-data-v1.sha256                  # macOS: shasum -a 256 -c ctm-data-v1.sha256
unzip ctm-data-v1.zip                            # creates ctm-data-v1/ (git-ignored)
(cd ctm-data-v1 && sha256sum -c --quiet SHA256SUMS)          # macOS: shasum -a 256 -c --quiet SHA256SUMS
mkdir -p data && cp -R ctm-data-v1/data/. data/
```

or in Windows PowerShell:

```powershell
(Get-FileHash ctm-data-v1.zip -Algorithm SHA256).Hash      # must equal the SHA-256 above
Expand-Archive ctm-data-v1.zip -DestinationPath .           # creates ctm-data-v1\ (git-ignored)
Get-Content ctm-data-v1\SHA256SUMS | ForEach-Object {
  $hash, $file = $_ -split '\s+', 2
  if ((Get-FileHash "ctm-data-v1\$file" -Algorithm SHA256).Hash -ne $hash.ToUpper()) { "FAILED $file" } }
New-Item -ItemType Directory -Force data | Out-Null; Copy-Item -Recurse -Force ctm-data-v1\data\* data\
```

The checks print nothing (or `OK` lines) when every file is intact. Copying merges into an existing `data/` and replaces files of the same name.

**Restore the demo database.** With Kafka and PostgreSQL running (`docker compose up -d`) and the project environment from step 2 of the Quick start (`.venv\Scripts\python` on Windows, `.venv/bin/python` elsewhere):

```
.venv/bin/python scripts/demo_bundle.py verify ctm-data-v1/demo
.venv/bin/python scripts/demo_bundle.py import ctm-data-v1/demo
.venv/bin/python scripts/demo_bundle.py serve       # stored run at http://127.0.0.1:8893/
```

`verify` checks both dumps against `demo/manifest.json`. `import` checks them again, restores them with `pg_restore` inside the `ctm-postgres` container and ends with `[check] all row counts match the manifest`; the bundle holds no files, because they are already in place from `data/`. A second import needs `--replace`. Then `python scripts/demo_live.py preflight` and `start` run the live demo ([docs/demo.md](docs/demo.md)). The full guide is [docs/setup/05_restore_demo.md](docs/setup/05_restore_demo.md).

**Not included**, and how to obtain it from the original sources with this repository's scripts ([docs/setup/](docs/README.md)):

- the ClinicalTrials.gov bulk archive and daily updates: `scripts/download_data.py ctgov`, `scripts/ctgov_zip_to_ndjson.py`, `scripts/fetch_trial_updates.py` (a new download is a newer snapshot with other counts);
- the processed registry (`data/processed/trials/`, `criteria/`): `jobs/01_ingest_trials.py` and `jobs/02_split_criteria.py`;
- the Synthea output and the full event table of all patients: `scripts/gen_synthea.py` with Synthea 4.0.0 and the documented seeds, then `jobs/04_build_patient_events.py`;
- the TrialGPT annotations and the TREC Clinical Trials data (not redistributed): `scripts/download_data.py eval`;
- per-event logs of the replay runs: re-run `jobs/06_local_replay.py` with the command lines of the experiment notes.

The spending ledgers are not published, so the cost figures in [docs/validation.md](docs/validation.md#cost) cannot be re-derived from the package. `README_DATA.md` inside the package lists every part with its size, and `LICENSES.md` gives the terms of each part; all patients in the package are synthetic.

## Repository layout

```
src/ctm/    the package: trials (ingest, splitting), patients, rules, state, match (engine),
            convert (LLM rule conversion), judge (LLM judge), replay, stream, trialupd, store, api, analysis
jobs/       numbered Spark and batch jobs, 01 ingest to 13 trial updates (jobs/README.md)
scripts/    downloads, Synthea, experiment runners, validation checks, demo tools (scripts/README.md)
web/        dashboard, patient and query pages (plain HTML/CSS/JS)
tests/      unit tests, one folder per package
docker/     Spark image
docs/       architecture, rule format, experiments, validation, setup guides (docs/README.md)
data/       local data, not tracked
```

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

Model calls for the whole project, rule conversion and judging together, cost US$50.73 under a fixed cap of US$60 ([cost table](docs/validation.md#cost)).

## Reproducing the results

Every reported number comes from one of the commands below. The summaries they wrote (run metrics, reports, statistics) are in the [data package](#data), so the numbers can be checked without re-running anything; `README_DATA.md` in the package names the file and field of each headline number. Cost figures are the exception: they come from the spending ledgers, which are not published. Each experiment note has the full command lines and options; the internal run names that appear in them (`full_a_conv3`, `R5_full_a_conv3_all`, `exp5_l1`, ...) are explained in [docs/runs.md](docs/runs.md).

Shared inputs, built once in this order ([docs/setup/](docs/README.md)):

1. Registry: `scripts/download_data.py ctgov`, `scripts/ctgov_zip_to_ndjson.py`, then `jobs/01_ingest_trials.py` and `jobs/02_split_criteria.py` in the Spark container ([setup/01_data.md](docs/setup/01_data.md)).
2. Evaluation data: `scripts/download_data.py eval` ([setup/01_data.md](docs/setup/01_data.md)).
3. Patients: `scripts/gen_synthea.py generate` (two batches), then `jobs/04_build_patient_events.py` ([setup/03_synthea.md](docs/setup/03_synthea.md)).
4. Rules: `jobs/05_convert_criteria.py` (paid model calls) writes the rule set `full_a_conv3` ([jobs/README.md](jobs/README.md)).

| Result | Command(s) | Inputs | Paid | Reported in |
|---|---|---|---|---|
| Experiment 1: savings | `jobs/06_local_replay.py --rules full_a_conv3 --sample 0 ...` (offline replay, all patients) | events, patients, rule set `full_a_conv3` | no | [experiments/1_savings.md](docs/experiments/1_savings.md) |
| Experiment 2: consistency | `scripts/run_capped.py -- jobs/06_local_replay.py --sample 1145 --consistency-fraction 1.0 ...`, with and without `--no-timers` | same | no | [experiments/2_consistency.md](docs/experiments/2_consistency.md) |
| Experiment 3: judge accuracy | `scripts/judge_trialgpt.py`, `scripts/judge_haiku.py`; `scripts/trec_rank.py check/run/score`, `scripts/trec_scoring_analysis.py` | TrialGPT annotations, TREC 2021 curated set | yes | [experiments/3_judge_accuracy.md](docs/experiments/3_judge_accuracy.md) |
| Experiment 4: convertible share | `scripts/exp4_translatable.py train/apply/charts`; `scripts/exp4_label_sample.py` (labelling checks, registry subsample) | criteria Parquet, converter labels (`full_a`) | classifier no, labelling yes | [experiments/4_convertible_share.md](docs/experiments/4_convertible_share.md) |
| Experiment 5: throughput | `scripts/exp5_ladder.py init/run`, `scripts/exp5_clone_population.py`, `scripts/exp5_report.py` | events, patients, `full_a_conv3`; Kafka, PostgreSQL, Spark image | no | [experiments/5_throughput.md](docs/experiments/5_throughput.md) |
| Experiment 6: exclusions | `scripts/exp6_registry_stats.py`, `scripts/exp6_registry_charts.py` | trials and criteria Parquet, `full_a` rules, hand-check verdicts in `docs/figures/` | no | [experiments/6_exclusions.md](docs/experiments/6_exclusions.md) |
| Stream against offline replay | `scripts/stream_acceptance.py`, `scripts/stream_async.py acceptance`, `scripts/stream_full_rules.py run`, `scripts/stream_drain_check.py`, `scripts/stream_compare.py`, `scripts/stream_compare_aggregate.py` | offline replay runs of the same patients; Kafka, PostgreSQL, Spark image | no (stub judge) | [validation.md](docs/validation.md#stream-against-offline-replay) |
| Trial-update consumer | `jobs/13_trial_updates.py`, `scripts/trial_updates_check.py` | fetched update days (`scripts/fetch_trial_updates.py`) | no | [validation.md](docs/validation.md#stream-against-offline-replay) |
| Rule conversion checks | `jobs/05_convert_criteria.py stats`, `sanity`, `second-look` | rule sets `pilot_v2`, `full_a` | `second-look` yes | [validation.md](docs/validation.md#rule-conversion) |
| Judging the 1,000-patient sample and all patients | `jobs/11_judge_bridge.py` (Batch API drain), `scripts/stream_sample_report.py` | a finished stream schema | yes | [validation.md](docs/validation.md#cost) |
| Live demo measurements | `scripts/demo_live.py check`, `scripts/demo_live.py memory` | the live demo running | no (stub judge) | [validation.md](docs/validation.md#live-demo) |

Paid commands read `ANTHROPIC_API_KEY` from `.env` and stop at the spending cap given with `--max-usd`. Results that depend on model answers, a fresh registry download or a fresh Synthea run on another platform can differ slightly from the reported numbers.

## Demo

- **Quickstart** (no data, no Docker): `python scripts/quickstart.py`, as above.
- **Stored run**: the finished ten-year stream of the 1,000-patient sample with real model answers, served read-only by `jobs/12_serve.py` ([docs/web.md](docs/web.md)).
- **Live demo**: the same sample replayed through Kafka and Spark while the pages watch, with records sent from the page and an optional live model judge under a spending cap ([docs/demo.md](docs/demo.md)).

The demo needs the processed data of the 1,000-patient sample in `data/` and the demo database in PostgreSQL. Both come with the [data package](#data); they can also be built with the pipeline ([docs/setup/05_restore_demo.md](docs/setup/05_restore_demo.md)).

## Limitations

- Patients are synthetic. They carry no eligibility labels, so match accuracy on patients is not measured, and some rules never fire because Synthea does not produce the values they test.
- Judge accuracy is measured only on TrialGPT's 545-criterion test split and 20 of the 75 TREC 2021 topics, with wide intervals and no comparison with TrialGPT's published numbers.
- Checks of rule conversion, keyword rules and model disagreements were done internally by the team, not by clinicians.
- Most equivalence checks with model answers used a stub judge. Real answers cover the 1,000-patient sample and, across all patients, the pairs with at most two items left; a row-level comparison with real answers exists for 7,078 patients, not all 22,901.
- Only a small part of the population is judged by a model (the US$60 cap). Without answers, 91% of candidate pairs have three or more items left to confirm, mostly items the records cannot decide.
- Everything ran on one Windows 11 laptop, with Kafka, Spark and PostgreSQL sharing it. The full-population stream ran in several segments with settings changed between them. Nothing was run on macOS, and the Spark image was built and checked on amd64 only.
- Experiment 1 uses no model answers; a short segment with real model calls was designed and priced but not run. Experiment 2 on the full rule set covers a 5% patient sample. Experiment 4 is measured against our converter's labels, not ground truth. Registry trends do not control for country, phase or sponsor.
- The Sonnet re-check of answers that would rule a patient out is implemented but was not used in the paid runs, which used Haiku alone.
- Updated trials are matched at one simulated time and are not followed by timers afterwards.
- During a live replay the judge worker has answered with the real model only in two short runs (78 calls); the equivalence checks do not cover those answers.

## Data sources and licences

| Source | Use | Terms |
|---|---|---|
| ClinicalTrials.gov (U.S. National Library of Medicine), snapshot of 2026-11-24 and daily updates | trials and eligibility criteria | public data; cite the source and data date, imply no endorsement |
| Synthea 4.0.0 (The MITRE Corporation) | synthetic patients; no real patient data is used | generator under the Apache License 2.0; its output is synthetic |
| TrialGPT criterion annotations and curated TREC data (Jin et al., 2024) | judge evaluation | U.S. government work, public domain |
| TREC Clinical Trials Track 2021 (NIST) | ranking evaluation | published for research use; cite the track overview |
| Geist and Geist Mono fonts, shipped in `web/static/fonts/` | web pages | SIL Open Font License 1.1 (`web/static/fonts/OFL.txt`) |

Details are in [docs/setup/01_data.md](docs/setup/01_data.md#licences-and-terms-of-use). The code is released under the [MIT License](LICENSE).

## Citation

If you use this code, please cite it as below (also in [CITATION.cff](CITATION.cff)):

```bibtex
@software{deng_luo_li_2026_ctm,
  author       = {Deng, Zihan and Luo, Yuxi and Li, Wentao},
  title        = {Event-Driven Clinical Trial Matching},
  year         = {2026},
  note         = {Course project 202612-7, EECS E6893 Big Data Analytics, Columbia University},
  version      = {0.1.0},
  license      = {MIT}
}
```

Data and methods this work builds on:

```bibtex
@misc{clinicaltrialsgov,
  author       = {{U.S. National Library of Medicine}},
  title        = {ClinicalTrials.gov},
  howpublished = {\url{https://clinicaltrials.gov}},
  note         = {Bulk download and API v2, data as of 2026-11-24}
}

@article{walonoski2018synthea,
  author  = {Walonoski, Jason and Kramer, Mark and Nichols, Joseph and Quina, Andre and Moesel, Chris and
             Hall, Dylan and Duffett, Carlton and Dube, Kudakwashe and Gallagher, Thomas and McLachlan, Scott},
  title   = {Synthea: An approach, method, and software mechanism for generating synthetic patients and the
             synthetic electronic health care record},
  journal = {Journal of the American Medical Informatics Association},
  volume  = {25},
  number  = {3},
  pages   = {230--238},
  year    = {2018},
  doi     = {10.1093/jamia/ocx079}
}

@article{jin2024trialgpt,
  author  = {Jin, Qiao and Wang, Zifeng and Floudas, Charalampos S. and Chen, Fangyuan and Gong, Changlin and
             Bracken-Clarke, Dara and Xue, Elisabetta and Yang, Yifan and Sun, Jimeng and Lu, Zhiyong},
  title   = {Matching patients to clinical trials with large language models},
  journal = {Nature Communications},
  volume  = {15},
  pages   = {9074},
  year    = {2024},
  doi     = {10.1038/s41467-024-53081-z}
}

@inproceedings{roberts2021trecct,
  author    = {Roberts, Kirk and Demner-Fushman, Dina and Voorhees, Ellen M. and Bedrick, Steven and
               Hersh, William R.},
  title     = {Overview of the {TREC} 2021 Clinical Trials Track},
  booktitle = {Proceedings of the Thirtieth Text REtrieval Conference (TREC 2021)},
  publisher = {National Institute of Standards and Technology},
  year      = {2021}
}
```

## Acknowledgements

This project was carried out for EECS E6893 Big Data Analytics at Columbia University, Fall 2026, taught by Prof. Ching-Yung Lin. We thank the maintainers of ClinicalTrials.gov, Synthea, TrialGPT and the TREC Clinical Trials Track for making their data and tools openly available.

## Authors

Zihan Deng, Yuxi Luo, Wentao Li (Columbia University).

## Disclaimer

This is a research prototype. It is not medical advice and must not be used for clinical decisions.
