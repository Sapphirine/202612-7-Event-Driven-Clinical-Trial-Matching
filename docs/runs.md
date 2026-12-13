# Run names

The commands in the experiment notes, `jobs/` and `scripts/` refer to rule sets, offline replay runs,
PostgreSQL schemas and Kafka topics by short internal names. This page explains them. Offline replay runs are
folders under `data/processed/replay/<run>/`; streaming runs are PostgreSQL schemas (one schema per run) with a
checkpoint under `/scratch/ctm_stream/<name>/` in the Spark container.

## Rule sets

| Name | Folder | What it is |
|---|---|---|
| `handwritten` | `tests/replay/fixtures/` | hand-written rules of a few trials, used by the tests and the quickstart |
| `pilot` | `data/processed/rules/pilot/` | first conversion of the 100-trial pilot (rule format v1) |
| `pilot_v2` | `data/processed/rules/pilot_v2/` | the 100-trial pilot converted again with converter v2 and rule format v1.1; default of the replay, the stream and the web service |
| `full_a_conv3` | `data/processed/rules/full_a/` | the full rule set: scope A, the recruiting interventional trials of the five chronic diseases (1,795 trials, 27,331 criteria), converter v3 with prompt `conv3-v1`; used by every result on the full rule set |
| `full_a_cancer` | `data/processed/rules/full_a/*_cancer_sample*` | a sample of cancer trials converted the same way; only used as extra training labels and as the domain-shift check of Experiment 4 |
| `dev`, `dev_v2`, `dev_v3` | `data/processed/rules/dev*/` | the 40 development criteria chosen by `jobs/05_convert_criteria.py select`, converted by each converter version |

## Offline replay runs (`jobs/06_local_replay.py --run-name`)

| Name | What it is |
|---|---|
| `R4_*` | the R4 configuration: rule set `pilot_v2`, candidate gate `now`, untracking at death, cascade. Also the default configuration of the stream (`jobs/08_stream_match.py`) and of `jobs/10_judge_requests.py` |
| `R4_pilot_v2_now_untrack_cascade` | R4 on all 22,901 patients; the pilot comparison of Experiment 1 and the reference data of the web pages |
| `R4_pilot_v2_1000p_stream_ref` | R4 on the 1,000-patient sample; the reference of the pilot stream acceptance test (`scripts/stream_acceptance.py`) |
| `R4_pilot_v2_1000p_verify` | R4 on 1,000 patients with `--verify-baselines`: the counted baselines of Experiment 1 also executed on a subset of the patients and compared |
| `R5_*` | the same configuration on the full rule set `full_a_conv3` |
| `R5_full_a_conv3_all` | all 22,901 patients; Experiment 1 and the reference of the full-population stream |
| `R5_full_a_conv3_1000p` | the 1,000-patient sample (seed 6893); reference of `scripts/stream_full_rules.py` |
| `exp2_full_1145p`, `exp2_full_1145p_notimers` | Experiment 2: the 5% stratified sample (1,145 patients), timers on and off |
| `AJ_*` | offline replays of the asynchronous-judging checks; `AJ_<name>_offline_schedule` is fed the answers that the stream applied in `scripts/stream_async.py` |
| `R5S_<name>_drain_offline_schedule` | offline replay fed the answers that the stream applied in `scripts/stream_drain_check.py` (the batch-drain check) |

## Stream schemas and runs

| Name | What it is |
|---|---|
| `stream` | default schema of `jobs/08_stream_match.py` and `ctm.store.apply`; the pilot acceptance run |
| `stream_demo_async` | `scripts/stream_async.py demo`: asynchronous judging at demo speed |
| `stream_full_1000` (run `full1000`, topic `patient-events-full`) | `scripts/stream_full_rules.py`: the stream on the full rule set, 1,000-patient sample, no answers |
| `stream_full_1000r` | the drain-free twin of the 1,000-patient run on the full rule set; its `judge_drain_pairs` table is the "before" state of the paid drain |
| `stream_judge_1000` | the 1,000-patient sample on the full rule set with real Haiku answers, after the ten-year replay; the stored run shown by the web pages and exported by `scripts/demo_bundle.py` |
| `stream_full_all` | the stream on all 22,901 patients and the full rule set, compared with `R5_full_a_conv3_all` by `scripts/stream_compare_aggregate.py` |
| `stream_fpop` | a full-population stream run watched by `scripts/stream_mem_watch.py` |
| `stream_p1000`, `stream_p1000d` | two 1,000-patient stream runs compared table by table by `scripts/stream_sink_compare.py` (the parallel sink against the driver sink) |
| `stream_perf*` | `scripts/stream_perf.py`: full-population and scaling performance runs; results in `data/processed/stream/perf/` (for example `full_all_l16_sp24_v3.json`, `paced_y3.json`) |
| `stream_trialupd*` | the trial-update consumer (`jobs/13_trial_updates.py`) |
| `stream_live` (topic `patient-events-live`, run `live`) | the live demo ([demo.md](demo.md)) |
| `web_dev` | the schema of the patient records the patient page reads (`web_dev.events`), also used for web development |
| `exp5_l1` | Experiment 5: the rate ladder, all patients, one Kafka partition |
| `exp5_p1`, `exp5_p4` | Experiment 5: one and four Kafka partitions read near the head of the log |
| `exp5_s2` | Experiment 5: the cloned population with twice the patients (load testing only) |

Experiment 5 run names must start with `exp5` and its topics with `patient-events-exp5`; `scripts/exp5_ladder.py`
refuses anything else, so it never touches other runs.
