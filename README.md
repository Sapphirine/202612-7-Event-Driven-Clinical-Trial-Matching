# Event-Driven Clinical Trial Matching

Course project for EECS E6893 Big Data Analytics (Columbia University, Fall 2026).

Team: Zihan Deng, Yuxi Luo, Wentao Li (division of work in [docs/roadmap.md](docs/roadmap.md#division-of-work))

## What it does

The system keeps every patient's clinical-trial matches up to date. When a patient gets a new record (a diagnosis, a lab result, a prescription), or when a new trial is posted, it updates who is eligible for which trial, and it re-checks only the eligibility rules that the new information can affect.

- **Offline**: Spark reads the full ClinicalTrials.gov registry (about 613K trials, 10.6 GB), splits eligibility text into single criteria, and an LLM converts criteria into executable rules. An index links each kind of patient data to the rules that use it.
- **Online**: patient records and daily trial updates flow through Kafka. Spark Structured Streaming looks up the index, re-checks the affected rules, and writes match states to PostgreSQL. Criteria that cannot be converted go to a local model first and to a cloud model when the local one is unsure.
- **Web**: a dashboard, a patient page, and a query page.

## Status

Work in progress. As of 2026-12-02:

- **Done**
  - Registry pipeline: 613,368 trials split into 7.46M criteria, with registry-wide statistics.
  - Synthetic patients: 22,901 people, 26.6M events, replayable in time order.
  - Rule format v1.1 and matching engine (dependency index, timers, cascade). It matches full recomputation exactly.
  - Converter v2, piloted on 100 trials: 34% of criteria become executable rules.
  - Local replay over ten simulated years with an ablation and a counted-and-executed comparison against three baselines.
  - Streaming pipeline (Kafka, Spark Structured Streaming, PostgreSQL). Its output equals the offline replay for all 22,901 patients, at about 29,600 events/s on 16 cores.
  - Web layer: a read-only FastAPI service on 127.0.0.1:8893 with a dashboard, a patient page and a query page. Checked on 2026-12-03 on the stored real Haiku answers of the 1,000-patient sample (every endpoint matched SQL on the values checked; no call over 1 s, patient detail at most 89 ms) and during a live replay of 1,000 patients at 200 events/s for 6 minutes (dashboard data changed 125 times over 226 polls, 0 errors, cumulative numbers never went backwards). No model was called during the live run, so real answers arriving live are not yet seen; macOS is not yet tried. A schema built with the full rule set needs `jobs/12_serve.py --rules full_a_conv3`. Details in [docs/results/08_web.md](docs/results/08_web.md), Section 8.
  - Judging service for text criteria: Claude Haiku 5.5 with adaptive thinking (effort low) does the bulk, and Claude Sonnet 5.5 handles a small audit sample and re-checks rule-out answers. On TrialGPT's expert annotations (545-criterion test split) Haiku with thinking scores 81.8% with 2.75% wrong rule-outs, against 84.2% for Sonnet and 72.1% for the local model; the pre-set bar is met only narrowly. Total cloud spend is capped at US$60.
  - Judge answers fed back into the stream asynchronously. Engine with answers equals full recomputation, and the stream equals the offline replay fed the same answers, through four interruptions. These checks used a stub judge, not a model.
  - Full conversion, scope A: 1,795 trials and 27,331 criteria for the five non-cancer diseases. 25.6% became full rules and 10.5% partial rules, for US$20.51.
  - Replay on the full rule set (1,795 trials, 22,901 patients, no model answers): 3.13M patient-trial pairs tracked at the end, 0 mismatches against full recomputation, 90.4M LLM requests over ten simulated years. The fair baseline needs the same number of LLM requests within 0.4%, and throughput fell to about 3,000 events/s because of the larger rule set.
  - Streaming on the full rule set for the 1,000-patient sample: identical to the offline replay (684,563 status changes, 156,262 final pairs, 0 differences), about 2,500 events/s. A batch drain for judge requests (budget guard, dry run, resume after a crash, one question per pair per round) is verified with a stub judge for the equivalence checks. One small real-model smoke test also ran: Haiku 5.5 answered 380 tasks through the stream for US$0.0465, and a batch interrupted by a forced kill was resumed without a second submission.
  - Bulk judging of the 1,000-patient sample with Haiku 5.5 (every pending text criterion on candidate pairs). It used 112,979 paid requests and cost US$12.07. Text answers ruled out 21,403 of 50,014 pairs, and the stream equals the offline replay fed the same real answers. Synthetic patients have no gold labels, so this measures workload and outcomes, not accuracy.
  - Full-population stream on the full rule set (22,901 patients, 19.19M events): equal to the offline replay (16,314,423 status changes, all counters, end-of-window and per-trial tables identical). It finished on the evening of 2026-11-26 (local time) over several resumes with setting changes in between (about 2.8 h measured in total), after fixes for memory (parallel staged sink, fewer Python workers) and disk growth.
  - All-patient judging of pairs with at most 2 items left (Haiku 5.5 only, no Sonnet audit): 45,143 pairs, 58,624 paid requests, US$7.78 against an estimate of US$6.42. The measured price per paid request (US$0.000133) was 24% above the one used for the estimate. Of the 45,143 pairs, 27,468 were ruled out and 1,473 have no items left. With the same answers, the stream and the offline replay give identical final pairs on the 7,078 patients that received an answer (3,472,899 pairs, 0 differences); of 15,416,652 status-change rows on each side, 2 differ, only in which criteria the row lists (a timer and an event in the same second are recorded in one call by the stream and in two by the offline engine). Status and items left were not affected in these rows; this is shown on this data, not proved in general. No row-level comparison over all 22,901 patients exists. Synthetic patients have no gold labels, so there is no accuracy figure.
  - Bounded host memory: an earlier comparison script loaded about 32M rows into memory, reached 61 GB and exhausted the host. The comparison now runs in chunks (2.78 GB peak on the same input), and heavy host commands run under a hard memory cap (a Windows Job Object, 8 GB).
  - TREC 2021 ranking on 20 of the 75 topics (random, seed 6893), Haiku 5.5 only, Batch API, run on 2026-11-29: 51,004 paid requests, US$3.63 against an estimate of US$3.40 (the mean price per request was 6.8% above the estimate). No request errored; 64 answers could not be parsed (0.13%) and were not re-asked, so 69 of 3,958 pairs are left out and 3,889 are scored. NDCG@10 is 0.6698 [0.5604, 0.7658] with our scoring, 0.6785 [0.5588, 0.7873] with TrialGPT-style linear scoring of the same answers, and 0.3897 for random order (95% intervals by resampling topics). AUROC eligible vs excluded (topic mean) is 0.6947 with our scoring and 0.7495 with linear scoring. A paired comparison on the same answers (no API calls) shows the linear score ahead on AUROC eligible vs excluded by +0.0548 [0.0224, 0.0827] (permutation p = 0.0017); NDCG@10 and P@10 differences are not distinguishable from zero with 20 topics. The whole AUROC gap comes from ties: our score gives every ruled-out trial the same value. An added scoring, `ours_then_linear` (our score first, ties broken by the linear score), was chosen by a rule fixed in advance; on these 20 topics it ranks exactly like the linear score, so it brings no gain over that baseline. The 69 unscored pairs move any headline number by at most 0.005. There is no comparison with TrialGPT's published numbers; with 20 topics the intervals are wide. Details in [docs/results/15_trec2021_ranking.md](docs/results/15_trec2021_ranking.md).
  - Registry-wide statistics (Experiment 6), run on the host without Spark: among 438,588 adult interventional trials, the share with an upper age limit rose from 39.4% (1999-2005) to 50.1% (2006-2010) and has stayed at 53.7-55.4% since, with the clearest rise in the three cancers. Of 447,877 interventional trials with exclusion criteria, keyword rules find exclusions of pregnant or breastfeeding women in 44.9%, mental illness 26.2%, renal impairment 19.6%, hepatic impairment 17.1% and HIV 16.0%; rule precision 87-97% per population on 30 sampled rows each (checked internally, not by clinical experts), recall not measured. Numeric lab limits in the converted rules: 954 of 1,795 trials have one. All trends are descriptive. Details in [docs/results/16_registry_statistics.md](docs/results/16_registry_statistics.md).
  - Share of criteria the converter would turn into rules (Experiment 4): a TF-IDF and logistic-regression classifier trained on our converter's labels (30,143 rows) and run over all 7,464,625 registry criteria estimates 25.7% (95% 25.1-26.4%), 18.2% full rules. A domain-shift check gives 29.4% (26.9-31.7%), so the plausible range is about 25-32%. The labels are our converter's output, not ground truth, and the intervals exclude converter error and domain shift. The 30,000-criterion model-labelled validation sample was not run: the paid agreement check that had to come first (400 converter-labelled texts, a one-letter Haiku 5.5 labelling prompt, US$0.0039 on 2026-12-02) agreed with the converter on rule-versus-not for 77.3% (95% 72.9-81.1%), below the 0.85 gate fixed in advance, so the registry sample was not labelled. In our own reading of 60 of the 91 disagreements (not an expert review), 47 were labeller errors and 6 converter errors; correcting for the converter errors would move 25.7% to about 28% (roughly 26-32%), an estimate under stated assumptions, not a measurement. A revised prompt (`exp4-label-v2`) then passed the same gate narrowly on a second, disjoint set of 400 texts (0.8525, 95% 0.814-0.884; US$0.011), and a simple random subsample of 8,200 registry rows was labelled with it (US$0.19): the labeller calls 24.8% of the rows rules (95% 23.8-25.7%), which corrected onto the converter's scale with the check rates is 25.8% (95% 20.8-31.2%). This is consistent with the classifier's 25.7% but not sharper, because the interval comes almost entirely from the 400 check texts; the five year groups can neither confirm nor rule out the classifier's slow decline. Details in [docs/results/17_translatable_share.md](docs/results/17_translatable_share.md).
  - Consistency on the full rule set (experiment 2), run on the host on a 5% stratified sample (1,145 patients, seed 6893) with every patient compared against full recomputation at 20 checkpoints: with timers on, 35,668,662 criterion results and 2,725,597 trial statuses compared, 0 different. With timers off, 304,299 criterion results are wrong, all on time-dependent rules (time window 159,434, age boundary 93,805, minimum days 44,428, mixed 6,632), and 240,072 trial statuses; the wrong share of time-dependent results grows from 1.33% after 6 months to 8.83% after 10 years. All 22,901 patients with every patient compared were not run (about 6 hours per run under the memory cap). Details in [docs/results/18_consistency_full_rules.md](docs/results/18_consistency_full_rules.md).
  - Trial-update consumer, including its streaming path. New and changed trials from the daily registry updates are classified (new, changed, same as the base rule set, unchanged, left scope, out of scope), their criteria reuse existing rules (base rule set, then conversion cache, else "not yet converted"), and they are matched against every patient's state at one simulated time (2026-11-01). On the real updates of 2026-11-25 to 11-30 (3,561 trials), 35 versions are in scope; of their 552 criteria, 104 had no conversion. On 2026-12-02 we converted those 104 texts in one paid batch (US$0.17; 41 became rules), and the fully matchable versions went from 26 to 35 of 35. Against a from-scratch evaluation the consumer's pairs show 0 differences at 1,000 and at 22,901 patients, and replaying a day or re-running a committed batch changes nothing, first on the host with an in-memory store and then on the streaming path (Kafka, Spark Structured Streaming, PostgreSQL) on the real update days 2026-11-23 to 11-30 plus three constructed edits: 5,075 pairs at 1,000 patients and 112,049 at 22,901, 0 differences. A hard kill before and after the database commit leaves the same tables as an uninterrupted run, and a replayed day changes nothing. One day's updates (998 messages, 14 trial versions) went from message to committed rows in 8.2 s at 22,901 patients, of which 6.1 s is the evaluation. After the conversion the host check (1,000 and 22,901 patients) and the streaming path at 1,000 patients again show 0 differences; the 22,901-patient streaming run, the crash and restart test and the latency run were not repeated with the converted rules. Updated trials are not part of the per-patient stateful operator, so later time-driven changes for them are not followed. Details in [docs/results/19_trial_updates.md](docs/results/19_trial_updates.md).
  - Stream throughput with the full rule set (Experiment 5), on one laptop where Kafka, Spark, PostgreSQL and the producer share the machine: with all 22,901 patients and a fixed arrival rate, the highest sustained rate tried is 1,000 events/s (batches about 57 s, latency p50 83 s, p95 110 s); 1,400 events/s is the first failing rate (no rate in between was tried). A 2x population cloned from the real one, used only as load-test data, sustained 500 events/s and not 800 in a short window; 4x and 8 Kafka partitions were not run for lack of disk. 4 partitions read near the head of the log give results identical to 1 partition and to the offline replay; reading a backlog with several partitions was not repeated. Details in [docs/results/20_throughput_ladder.md](docs/results/20_throughput_ladder.md).
  - Demo on another machine: `scripts/demo_bundle.py` exports the demo data (the 1,000-patient schema with real Haiku answers, its events and rule set) with checksums and restores it elsewhere, and [docs/setup/05_demo_on_mac.md](docs/setup/05_demo_on_mac.md) describes the setup on a Mac. Not yet exercised on macOS.
  - Cloud spend so far: US$50.73 of the US$60 cap (judging US$26.28, rule conversion US$24.45), about US$9.27 left.
- **Not done yet**: a Sonnet audit of about 1,000 rule-outs (about US$1.4) and pre-judging the demo patients (about US$3, a rough estimate with no measured basis at the current price), both Wentao Li; running the demo setup on a Mac; the experiment 1 segment with real model calls (not run: counted at US$0.37-1.84 expected, and it would add little because the counts per arm are already exact); the workshop slides (12-11), and the report and video (12-18), each member for their own part.

The code is kept in a private GitHub repository.

## Setup

Everything has run on one Windows 11 laptop; the demo is planned on a Mac (see 05 below, not yet tried there). Details, measured numbers and pitfalls are in [docs/setup/](docs/setup/):

| Note | Covers |
|---|---|
| [01_data.md](docs/setup/01_data.md) | ClinicalTrials.gov snapshot (613,368 trials), daily updates, TrialGPT and TREC evaluation data |
| [02_runtime.md](docs/setup/02_runtime.md) | Docker services: Kafka 4.3.2, PostgreSQL 18.7 (host port 5434), Spark (PySpark 4.2.1) in a container |
| [03_synthea.md](docs/setup/03_synthea.md) | Synthea 4.0.0 synthetic patients: settings, sizes, disease coverage, missing data |
| [04_models.md](docs/setup/04_models.md) | Local model (Ollama) and cloud model (Anthropic), smoke tests, cost estimates |
| [05_demo_on_mac.md](docs/setup/05_demo_on_mac.md) | Running the demo on a Mac from a data bundle (`scripts/demo_bundle.py`); not yet verified on macOS |

Quick start:

```powershell
copy .env.example .env                                   # then fill in ANTHROPIC_API_KEY
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt  # host tools; Spark is not installed here
.venv\Scripts\python -m pip install -e .                 # the ctm package (needed by python -m ctm... and the web scripts)
docker compose up -d                                     # Kafka + PostgreSQL
docker compose --profile spark build spark               # Spark image, once
.venv\Scripts\python scripts\smoke\infra_smoke.py
docker compose run --rm spark python3 scripts/smoke/spark_batch_smoke.py
```

Data goes under `data/` and is not tracked; see `docs/setup/01_data.md` for the download scripts.

## Documents

- [docs/research_plan.md](docs/research_plan.md): design, research questions, experiments
- [docs/roadmap.md](docs/roadmap.md): schedule and checklists
- [docs/setup/](docs/setup/): environment and data setup notes
- [docs/design/](docs/design/): rule format specification
- [docs/results/](docs/results/): measured results of each stage: registry, patients, conversion pilot, local replay, streaming, web, judging, full conversion, full-rule-set replay, full-rule-set streaming, sample judging, full-population stream, all-patient judging, registry-wide statistics, share of translatable criteria, consistency on the full rule set (experiment 2), trial updates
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
  trialupd/   trial-update consumer: update messages, trial versions, matching against patient snapshots
  store/      PostgreSQL schema and sink
  api/        read-only FastAPI service for the web pages
  analysis/   registry-wide statistics (experiments 4 and 6)
web/        dashboard, patient and query pages (plain HTML/CSS/JS)
jobs/       numbered Spark / batch jobs (01 ingest ... 13 trial updates)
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
