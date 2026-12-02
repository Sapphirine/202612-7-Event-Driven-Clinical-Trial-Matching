# 19 Trial update stream: new and changed trials matched against the existing patients

Written 2026-12-01, updated 2026-12-02 (conversion of the outstanding texts, section 7). Rules `full_a_conv3` (1,795 trials) as the base rule set; real ClinicalTrials.gov update days 2026-11-23 to 2026-11-30.

> **Status.** Sections 2 to 7 come from running the consumer's batch logic **on the host, with an in-memory store** (`scripts/trial_updates_check.py local`). Section 6b comes from the **streaming path**, Kafka → Spark Structured Streaming (`foreachBatch`) → PostgreSQL, run on 2026-12-01 on the real update days 2026-11-23 to 11-30 (plus the constructed edits) at 1,000 and at 22,901 patients: results equal the from-scratch reference (0 differences), a hard kill before and after the database commit leaves the same tables as an uninterrupted run, and a replayed day changes nothing.
> On 2026-12-02 the 104 outstanding criteria texts of 2026-11-25 to 11-30 were converted (one paid batch, US$0.173; section 7). Sections 3 to 6b describe the state **before** that conversion; section 7 gives the counts after it and the reruns (host check at 1,000 and 22,901 patients, streaming path at 1,000 patients), again with 0 differences.

## Conclusions

1. **The consumer logic is correct on the real update days.** After every checked point, the pairs the consumer holds are identical to a from-scratch evaluation of the same trial versions: 0 differences at 1,000 patients and at all 22,901 patients, for both sets of days (2,627 / 2,702 / 2,373 pairs at 1,000 patients; 58,708 / 60,657 / 53,341 pairs at 22,901 patients; section 4, measured).
2. **It is idempotent.** Replaying a day that was already applied changes nothing, and re-running a batch id that was already committed writes nothing; both hold in all four runs (section 5, measured).
3. **About 1% of a day's updates concern us.** Of 3,561 trials updated on 2026-11-25 to 11-30, 35 versions are in scope and 2 trials left the scope; the rest are not interventional (837), not recruiting (1,637) or have none of the five focus diseases (1,052) (measured, `conversion_estimate_1125_1130.json`).
4. **Most criteria of the updates need no new conversion, but every new or changed trial had at least one that does.** Before the conversion of section 7, of 552 criteria of the in-scope versions, 424 are reused from the base rule set and 24 are assembled from the conversion cache; 104 (18.8%) are "not yet converted". 26 of the 35 in-scope versions can be matched completely without a new conversion; those 26 are exactly the versions equal to the base rule set, so none of the 9 new or changed trials could (section 3).
5. **Converting the outstanding criteria cost US$0.173 and closed the gap** (section 7, measured). The 104 texts went in one Batch API batch of 13 requests (US$0.117) plus one repair request (US$0.056, one text). The count from the full conversion's per-text price had said US$0.09 (pessimistic US$0.11); the difference is the shared prompt's cache write, paid once by the batch and once more by the repair request. After the conversion all 35 in-scope versions are fully matchable, 0 criteria are "not yet converted" (552 = 424 base + 128 cache), and the consumer still equals the from-scratch reference (0 differences at 1,000 and 22,901 patients on the host and at 1,000 patients on the streaming path).
6. **Cost of one update on the host**: evaluating a batch of 3 to 25 trial versions against 22,901 patients took 6.6 to 19.1 seconds; a day whose in-scope trials are all unchanged costs about 50 to 60 ms. The patient snapshot took about 4 minutes; peak memory of the all-patient runs 4.11 and 4.14 GB (section 6, measured on the host, not in Spark).
7. **The streaming path gives the same pairs** (section 6b, measured): 5,075 pairs at 1,000 patients and 112,049 at 22,901 patients over 2026-11-23 to 11-30 plus the edits, 0 differences against the reference, no bug found on the path. A micro-batch of one day's updates (998 messages, 14 trial versions) went from message to committed rows in 8.2 s at 22,901 patients, of which 6.1 s is the evaluation on 8 cores; the Spark snapshot of all patients takes 86 s.
8. **Limits** (section 8): updated trials are evaluated at one fixed simulated time, 2026-11-01T00:00:00Z (the end of the replay window); they are not part of the per-patient stateful operator, so later events and time-driven changes (age, look-back windows) are not followed for them; criteria without a conversion stay "not yet converted" (always pending) until the converter is run (a paid step run by hand, not part of the stream).

## 1. Design

### 1.1 What consumes what

```
data/raw/ctgov_updates/<day>.jsonl          (scripts/fetch_trial_updates.py, one study JSON per line)
   │  ctm.trialupd.study: study JSON -> flat record -> message {nct_id, op, ts, source, study}
   ▼
Kafka trial-updates (4 partitions, key = nct_id)        <- jobs/13 produce
   ▼
Spark Structured Streaming, foreachBatch                <- jobs/13 run
   │  driver:    ctm.trialupd.consumer.Consumer.process(batch_id, rows)
   │              -> resolve each trial's last message into a version (ctm.trialupd.resolve)
   │  executors: evaluate the versions against the patient snapshot (ctm.trialupd.match, mapInArrow)
   ▼
PostgreSQL, schema stream_trialupd (one transaction per micro-batch)
```

On the host, `scripts/trial_updates_check.py local` drives the same `Consumer` with the same resolver and evaluator; only the message source (the day files read directly, with synthetic partitions and offsets), the evaluation loop (a plain loop instead of Spark executors) and the store (`MemoryStore`, the same tables as dictionaries) differ.

Message format (`ctm.trialupd.study`): `{"nct_id", "op": "upsert" | "withdraw", "ts", "source": "ctgov:<day>", "study": {...}}`, where `study` holds the registry fields that scope and matching need (status, study type, conditions and MeSH terms, sex, age limits computed as in jobs/01, eligibility text). `ts` is the registry's last-update date. A message may instead carry already converted `criteria`, which are then used as they are. The producer keys by `nct_id`, so one trial's messages stay in order.

### 1.2 Where patient state comes from

Every patient's state is taken at one simulated time, `as_of` = 2026-11-01T00:00:00Z (the end of the replay window, the default of `--as-of`): the patient record plus the events of both phases (history and replay) up to `as_of`, none after death. One snapshot row per patient holds the candidate-gate fields (sex, birth date, death time, which focus-disease condition codes the patient ever had) in plain columns and the full state as compressed JSON. The gate is checked on the plain columns first; the state is decoded only for patients the gate admits to at least one of the batch's trials. In Spark this snapshot is built once per patient set (`jobs/13 snapshot`, `build_snapshot`) and read by every micro-batch; on the host the same rows are built with `host_snapshot`.

Evaluation (`TrialEvaluator`) uses the matching engine of the patient stream (`IncrementalEngine`) with the same configuration: candidate gate `now` at `as_of`, cascade on, pairs untracked at death, no judge answers (text criteria are pending).

### 1.3 How a trial version is classified

A trial version is the trial's gate fields (age limits, sex, focus diseases) plus its criterion records; its hash covers exactly what matching reads, so the same eligibility text and limits give the same hash. Scope is the scope of the full conversion (scope A): interventional, recruiting, at least one of the five focus diseases by the disease rule of jobs/03, and at least one criterion after splitting.

Per trial in a micro-batch only the last message counts. The previous version is the one this consumer applied before (`trial_versions`), else the base rule set's version, else none. Outcomes (`ctm.trialupd.consumer`):

| Outcome | When | What is written |
|---|---|---|
| `new` | in scope, not in the base rule set, never applied before | version, criteria, pairs, pair changes (all `new`) |
| `changed` | in scope, hash differs from the previous version | version, criteria, pairs replaced as a whole, pair changes (`new` / `changed` / `removed`) |
| `same_as_base` | first time seen, hash equals the base rule set's version | version, criteria, pairs (evaluated once); no pair changes |
| `unchanged` | hash equals the version applied before | log row only |
| `left_scope` | matched before (applied or in the base), now out of scope or withdrawn | every pair removed (kept in `pair_changes`) |
| `out_of_scope` | not in scope and never matched | log row only |
| `superseded` | a later message of the same trial in the same batch | log row only |
| `bad_message` | cannot be read | log row only |

When the previous version comes from the base rule set (not yet stored by the consumer), the base version is evaluated in the same call as the new one, in a separate group, so that the pair differences can be computed.

### 1.4 How the rules of a criterion are obtained

No model is called by the consumer. For each criterion after splitting, in this order (`Resolver.rule_for`):

1. **base**: the base rule set has the same criterion id with the same text hash, text and polarity; its record is reused as it is;
2. **cache**: the conversion output (`data/processed/rules/full_a/converted.jsonl`, keyed by text hash) has the text; the record is assembled exactly as jobs/05 `assemble` does, and used only if it validates;
3. **not yet converted**: otherwise. The criterion becomes a text criterion that depends on everything (`text_depends_on = ["*"]`), marked `meta.unconverted = true`. It is always pending ("unknown"), never dropped, and counted per pair (`unconverted` column).

A test on the real rule set checks that assembling every base criterion from the cache gives the same record as the base rule set (`tests/trialupd/test_real_rules.py`), so reusing a conversion never changes a rule.

### 1.5 Tables

PostgreSQL, the consumer's own schema (default `stream_trialupd`; the schemas of the patient stream are refused). Everything one micro-batch writes is committed in one transaction together with its row in `tu_batches`; a batch id that is already there is not written again.

| Table | Content |
|---|---|
| `tu_batches` | one row per micro-batch: messages, trials applied, versions evaluated, pairs written, pair changes, `as_of`, timings, outcome and criteria counts |
| `trial_versions` | current version per trial: hash, in scope, reason, update time, source, criteria counts by source (base / cache / not yet converted), number of pairs |
| `trial_criteria` | criterion records of the current version, with their source |
| `pair_status` | (patient, trial) result at `as_of`: status, blocking, failed, pending, to confirm, opaque pending, not yet converted |
| `pair_changes` | per batch and pair: `new` / `changed` / `removed`, status and blocking before and after, versions before and after |
| `update_log` | one row per Kafka message (partition, offset): outcome, version, Kafka timestamp, commit time, latency |

## 2. Runs

| Run | Days | Extra messages | Patients | Output |
|---|---|---|---|---|
| A, 1,000 | 2026-11-23, 11-24 | 3 constructed edits | 1,000 (sample, seed 6893) | `data/processed/stream/trial_updates/local_1000.json` |
| A, all | same | same | 22,901 | `local_all.json`, `local_all.log` |
| B, 1,000 | 2026-11-25 to 11-30 | none | 1,000 | `local_1125_1130_1000.json` |
| B, all | same | none | 22,901 | `local_1125_1130_all.json`, `local_1125_1130_all.log` |
| Counted conversion cost | A days; B days | | | `conversion_estimate.json`, `conversion_estimate_1125_1130.json` |

Each `local` run feeds, as one batch each: every day in order, then the edits (run A only), then the last day again, then the last day once more, then the last batch id again. Raw days in `data/raw/ctgov_updates/` (fetched counts equal the API's total count in every `<day>.meta.json`).

The 2026-11-23 and 11-24 updates are already contained in the registry snapshot the base rule set was built from (`research_plan.md`, 3.1). To have changed trials on those days, run A adds three **constructed** later versions of real in-scope trials of 2026-11-24 (NCT04392206, NCT06112418, NCT06495710; `edits.jsonl`, source labelled `edit:ctgov:2026-11-24`, made with `trial_updates_check.py make-edits`): a new first inclusion (which shifts the inclusion ids, so the other inclusions come from the conversion cache), the last inclusion removed, a new last exclusion, and the maximum age lowered to 70 years. The two new texts have no conversion. Run B uses only real updates.

## 3. The data

Per day (fetched counts from `<day>.meta.json`; 11-23 and 11-24 from the batches of `local_1000.json`; 11-25 to 11-30 from `per_day` of `conversion_estimate_1125_1130.json`):

| Day | Fetched | In scope | same as base / changed / new | Left scope | Criteria | base / cache / not yet converted | In-scope versions matchable without new conversion |
|---|---|---|---|---|---|---|---|
| 2026-11-23 | 1,166 | 14 | 14 / 0 / 0 | 0 | 159 | 159 / 0 / 0 | 14 of 14 |
| 2026-11-24 | 1,625 | 25 | 25 / 0 / 0 | 0 | 289 | 289 / 0 / 0 | 25 of 25 |
| 2026-11-25 | 1,135 | 10 | 10 / 0 / 0 | 0 | 130 | 130 / 0 / 0 | 10 of 10 (100%) |
| 2026-11-26 | 0 | | | | | | |
| 2026-11-27 | 1,120 | 13 | 6 / 2 / 5 | 2 | 235 | 136 / 21 / 78 | 6 of 13 (46.2%) |
| 2026-11-28 | 0 | | | | | | |
| 2026-11-29 | 0 | | | | | | |
| 2026-11-30 | 1,306 | 12 | 10 / 0 / 2 | 0 | 187 | 158 / 3 / 26 | 10 of 12 (83.3%) |
| **11-25 to 11-30** | **3,561** | **35** | **26 / 2 / 7** | **2** | **552** | **424 / 24 / 104** | **26 of 35** |
| Edits (run A) | 3 | 3 | 0 / 3 / 0 | 0 | 30 | 17 / 7 / 6 | 0 of 3 |

- Why trials are out of scope, 11-25 to 11-30: not interventional 837, not recruiting 1,637, no focus disease 1,052; 11-23 and 11-24: 660, 1,249, 843 (and 39 in scope). No trial was out of scope for having no criteria, and no trial appeared on two days of the same set (messages = distinct trials: 2,791 and 3,561).
- The 39 in-scope trials of 11-23 and 11-24 are all equal to the base rule set, as expected for days already in the snapshot. This is a check of the resolver: the same study taken from an update file and from the snapshot gives the same version hash.
- On 11-27 two trials of the base rule set left the scope; their pairs were removed.
- The 104 not yet converted criteria of 11-25 to 11-30 are 104 distinct texts (13,603 characters) in 9 trials. The 24 criteria from the cache are texts that already had a conversion under another criterion id (moved criteria or texts shared with other trials).
- The edits give 6 not yet converted criteria (the two added texts in each of the three trials) and 7 from the cache (the shifted inclusions).

Pair changes (from `pair_changes_total` and the batch rows):

| Run | Batch | new | changed | removed |
|---|---|---|---|---|
| A, 1,000 | edits applied | 0 | 137 | 75 |
| A, 1,000 | 11-24 again (edited trials back) | 75 | 137 | 0 |
| A, all | edits applied | 0 | 2,850 | 1,949 |
| A, all | 11-24 again | 1,949 | 2,850 | 0 |
| B, 1,000 | 11-27 | 337 | 105 | 119 |
| B, 1,000 | 11-30 | 162 | 0 | 0 |
| B, all | 11-27 | 7,435 | 2,212 | 2,500 |
| B, all | 11-30 | 3,561 | 0 | 0 |

## 4. Correctness against a from-scratch reference

The reference (`ctm.trialupd.reference`) does not share the consumer's path: patient states are rebuilt from the event Parquet files with pyarrow in chunks of 2,000 patients; every patient is added to a fresh `IncrementalEngine` whose candidate gate is the stream's gate (mode `now`) at `as_of`; every tracked pair is computed with `full_recompute` and, criterion by criterion, with `evaluate_criterion` + `trial_status`, and the two must agree. The expected trial versions are those of the last message of each trial over all sources fed so far. Compared: the set of in-scope versions held by the consumer, and every (trial, patient) pair with its version and all seven values (status, blocking, failed, pending, to confirm, opaque pending, not yet converted). Trials that left the scope must have no pairs.

| Run | Check point | Versions in scope | Versions equal | Pairs, reference | Pairs, consumer | Differences | Reference: eligible / possible / ruled out |
|---|---|---|---|---|---|---|---|
| A, 1,000 | after the edits | 39 | yes | 2,627 | 2,627 | 0 | 173 / 1,366 / 1,088 |
| A, 1,000 | at the end | 39 | yes | 2,702 | 2,702 | 0 | 173 / 1,388 / 1,141 |
| A, all | after the edits | 39 | yes | 58,708 | 58,708 | 0 | 3,819 / 30,991 / 23,898 |
| A, all | at the end | 39 | yes | 60,657 | 60,657 | 0 | 3,819 / 31,554 / 25,284 |
| B, 1,000 | at the end | 35 | yes | 2,373 | 2,373 | 0 | 0 / 1,456 / 917 |
| B, all | at the end | 35 | yes | 53,341 | 53,341 | 0 | 0 / 33,257 / 20,084 |

All four runs end with `"equal": true`. The unit tests (`tests/trialupd/`, 29 passed, including the PostgreSQL store test against the database and a crash before the commit) also cover: the evaluator against the from-scratch evaluation, snapshot rows against full states, two versions of one trial evaluated together, the last message of a batch winning, withdraw and leaving scope removing pairs, and bad or out-of-scope messages being logged only.

## 5. Idempotence

| Check | Run A, 1,000 | Run A, all | Run B, 1,000 | Run B, all |
|---|---|---|---|---|
| Last day replayed a second time: all in-scope trials `unchanged`, tables unchanged | yes (25 unchanged) | yes (25) | yes (12) | yes (12) |
| Last batch id run again: skipped as "committed before", tables unchanged | yes | yes | yes | yes |

"Tables unchanged" compares all pairs, all versions and the number of pair-change rows before and after (`replay_of_same_messages_changed_nothing`, `rerun_of_committed_batch_changed_nothing`). In run A the first replay of 11-24 after the edits is not a no-op: it restores the three edited trials (`changed` 3, `unchanged` 22), as it should. In PostgreSQL the second protection is the `tu_batches` row written in the same transaction; section 6b shows it on the streaming path.

## 6. Timings and memory (host, in-memory store)

| Run | Patients | Snapshot | Evaluation per batch (versions: seconds, pairs) | Total wall | Peak memory |
|---|---|---|---|---|---|
| A, 1,000 | 1,000 | 8.4 s | 14: 0.46 s, 864; 25: 0.62 s, 1,838; 3: 0.16 s, 137; 3: 0.38 s, 212 | 29.2 s | not recorded |
| A, all | 22,901 | 237.7 s | 14: 13.88 s, 19,360; 25: 19.06 s, 41,297; 3: 6.61 s, 2,850; 3: 10.04 s, 4,799 | 770.7 s | 4.11 GB (cap 6 GB) |
| B, 1,000 | 1,000 | 8.9 s | 10: 0.59 s, 786; 17: 0.61 s, 1,140; 12: 0.56 s, 671 | 23.6 s | not recorded |
| B, all | 22,901 | 239.0 s | 10: 13.96 s, 17,879; 17: 14.47 s, 24,946; 12: 13.23 s, 15,228 | 538.0 s | 4.14 GB (cap 5 GB) |

- Evaluation is single-process on the host. Its time depends more on how many patients the gate admits than on the number of versions (3 versions took 6.6 to 10.0 s, 25 versions 19.1 s).
- The 17 versions of 11-27 are the 15 trials applied plus the base versions of the 2 changed trials (evaluated for the diff). The 24,946 pairs evaluated include those base versions; 20,234 were written.
- Batches whose in-scope trials were all unchanged (1,306 or 1,625 messages, nothing evaluated) took 47 to 64 ms from building the batch to its commit in the in-memory store (logs). For the evaluated batches the same figure is 6.7 to 19.2 s, essentially the evaluation time. These are host figures; they are **not** the update-to-result latency of the streaming path.
- Total wall includes the snapshot and the reference evaluations. Peak memory is the whole process tree's committed memory under `scripts/run_capped.py` (log lines in the two `.log` files); the 1,000-patient runs did not record it.

## 6b. The streaming path: Kafka → Spark → PostgreSQL

Run on 2026-12-01 in the `spark` container (PySpark 4.2.1, `local[8]`, driver heap 4 GB, 16 shuffle partitions), one Spark job at a time. Summary in `data/processed/stream/trial_updates/stream_path_summary.json`; per-batch rows in `<run>_batches.jsonl`; comparisons in `stream_trialupd_compare_run1.json`, `stream_trialupd_compare_edits.json`, `stream_trialupd_all_compare.json`; table digests in `digest_tu1000*.json`.

Topics (new, the existing `trial-updates` was left empty): `trial-updates-run1` received 2026-11-23 to 11-30 (6,352 messages), then 2026-11-27 again (1,120), then the three constructed edits; `trial-updates-run2` received 2026-11-27 while a consumer was already running (latency run). Checkpoints under `/scratch/ctm_stream/trialupd/<run>/`.

| Run | Schema | Patients | What | Result |
|---|---|---|---|---|
| tu1000 | `stream_trialupd` | 1,000 | days 11-23 to 11-30 (7 batches of at most 1,000 messages) | 5,075 pairs = reference, 0 differences, 0 versions differing |
| tu1000, continued | same | 1,000 | 11-27 replayed (2 batches), then the edits (1 batch), trigger 1 s | replay: 15 trials `unchanged`, digests of `trial_versions`, `trial_criteria`, `pair_status`, `pair_changes` equal before and after; after the edits 5,000 pairs = reference, 0 differences |
| tu1000c | `stream_trialupd_crash` | 1,000 | days 11-23 to 11-30 with two hard kills (below) | digests equal to tu1000 before the replay |
| tuall | `stream_trialupd_all` | 22,901 | everything on `trial-updates-run1` (8 batches) | 112,049 pairs = reference, 0 differences, 0 versions differing |
| tulive | `stream_trialupd_live` | 22,901 | 11-27 produced into a running consumer (trigger 1 s) | latency below |

**Crash and restart.** Two test hooks end the driver process with exit code 137: `CTM_CRASH_BEFORE_COMMIT=3` (batch 3 evaluated, nothing committed) and `CTM_CRASH_AFTER_COMMIT=4` (batch 4 committed, Spark's checkpoint not yet). After the first restart batch 3 was evaluated again and committed; after the second, batch 4 was found in `tu_batches` and not written again ("committed before"), and the run finished. The four table digests and the `update_log` outcome counts equal those of the uninterrupted run.

**Latency and where the time goes** (22,901 patients, measured; latency = Kafka message timestamp to the `clock_timestamp()` just before the batch's commit, from `update_log`):

| Batch | Messages | Versions evaluated | Resolve | Evaluate (Spark) | Database | Batch total | Latency p50 (min to max) |
|---|---|---|---|---|---|---|---|
| live 1 | 998 | 14 | 0.21 s | 6.11 s | 0.09 s | 6.47 s | 8.22 s (8.16 to 8.29) |
| live 2 | 122 | 3 | 0.01 s | 2.84 s | 0.03 s | 2.89 s | 11.18 s (waited for batch 1) |

- The 1.7 s between the message and the start of batch 1 is the producer, the 1-second trigger and the Kafka read. The evaluation dominates; at 1,000 patients it is 0.3 to 0.6 s per batch after the first (the first batch of a run pays about 2.5 s for the Python workers).
- Batch runs over the whole topic: 1,000 patients 9.3 s for 6,352 messages and 76 evaluations; 22,901 patients 39.0 s for 7,475 messages, 3.4 to 6.6 s per batch with 3 to 14 versions. A batch with no in-scope change takes 15 to 270 ms.
- The latencies logged in the batch runs (86 s at 1,000 patients, up to 596 s at 22,901) are only the time the messages waited in the topic before the run started.
- Spark snapshot: 39.8 s for 1,000 patients, 86.4 s for 22,901 (10,467 of them have a focus-disease condition).
- Memory, sampled every 5 to 10 s with `docker stats` and `free` in the VM: Spark container at most 941 MiB (1,000 patients) and 824 MiB (22,901), VM used at most 8.3 GiB with at least 7.0 GiB available; host comparisons at most 2.24 GB. Short peaks between samples can be missed.
- No bug was found on the path; two test hooks (`CTM_CRASH_BEFORE_COMMIT`, `CTM_CRASH_AFTER_COMMIT`) and the `--snapshot` option of `run` (share one snapshot between runs) were added. The PostgreSQL store test (`tests/trialupd/test_store_db.py`) now runs against the database and passes.

## 7. Converting the outstanding criteria

### 7.1 Counted cost before the run

`jobs/13_trial_updates.py estimate` resolves the day files exactly as the consumer does (last message per trial), counts the distinct texts without a conversion, and prices them from what the full conversion actually cost: the translation ledger rows with purpose `convert3:pilot` (3,134 requests, US$18.1077; these are the five-disease batch and its repairs in the cost table of `09_full_conversion.md`), divided by the 24,133 distinct texts of that run (2,703,646 characters).

| Days | Distinct texts | Characters | By text (US$0.00075 each) | By characters | Expected (larger of the two) | Pessimistic |
|---|---|---|---|---|---|---|
| 2026-11-25 to 11-30 | 104 | 13,603 | US$0.078 | US$0.0911 | **US$0.0911** | US$0.1086 |
| 2026-11-23, 11-24 | 0 | 0 | 0 | 0 | 0 | 0 |

- Pessimistic uses the 95th percentile of the per-text share recorded with each conversion (US$0.0010442).
- Token counts at the measured per-text averages: 7,987 input, 295,682 cache-read, 10,410 output.
- The six not yet converted criteria of the constructed edits were not priced (the estimate was run on the update days only).
- At the time of this count no conversion had been run. `scripts/convert_trial_updates.py` prepares it with the settings of the full conversion (prompt `conv3-v1`, catalogue `cat-v3`, 10 texts per request, `max_tokens` 3000, 1-hour cache, Batch API, ledger purpose `convert3:trial-updates`, output to the overlay `data/processed/rules/trial_updates/converted.jsonl`, which jobs/13 reads after the base conversions). Its dry run gives 13 requests and a worst case of US$0.771 for the batch; at this size the shared prompt costs a cache write that the per-text average above does not contain, so the realistic range is about US$0.10 (every request reads the cache) to US$0.42 (none does). The converted trials take effect when their updates are sent again.

### 7.2 The conversion run (2026-12-02, paid)

`scripts/convert_trial_updates.py --days 2026-11-25 2026-11-30 --max-usd-delta 0.90 --expect-ledger 24.27829 --expect-items 104`. Model `claude-sonnet-5-5`, prompt `conv3-v1`, catalogue `cat-v3`, Batch API. Output: `data/processed/rules/trial_updates/converted.jsonl` (104 lines, 104 distinct text hashes), `batches.json` (one batch). Figures from those files and from the spend ledger.

| | Value |
|---|---|
| Texts sent | 104 (the 104 of section 3; the work list matched `--expect-items`) |
| Requests | 13 in one batch (10 texts per request, the last ones smaller), submitted 10:57, results 11:02 (about 5.5 minutes) |
| Valid at the first answer | 103 of 104 |
| Repair round | 1 text (an expression made only of opaque parts, which the validator refuses; the repair answered `unobservable`) |
| Failed after repair / fallback | 0 / 0 |
| Cost, batch (13 rows `convert3:trial-updates:batch`) | US$0.11677: 7,421 input, 262,716 cache-read, 21,893 cache-write (1 hour), 10,486 output tokens |
| Cost, repair (1 row `convert3:trial-updates:repair`) | US$0.05639, almost all a fresh 5-minute cache write of the 21,893-token prompt (ordinary request, does not share the batch's cache) |
| Cost, total | **US$0.17317**; ledger 24.27829 -> 24.45145 (worst-case reservation US$0.7713, cap US$0.90) |

The count of section 7.1 (US$0.09, pessimistic US$0.11) was below the actual cost because it is a per-text average from a run of 3,134 requests, where the cache write is spread thin; here the one batch write and the separate write of the single repair request are a large share: the request that wrote the cache cost US$0.0478, the 12 that read it US$0.0014 to 0.0095 each (ledger rows), and the repair US$0.0564. For small update batches a repair would be cheaper inside a batch or skipped; we did not change this.

Result by status (the rule format's statuses; "partial rule" = a rule with at least one opaque part):

| Status | Inclusion | Exclusion | All |
|---|---|---|---|
| rule (full) | | | 32 |
| rule (partial) | | | 9 |
| rule, together | 21 | 20 | 41 |
| text (judge reads the record) | 2 | 18 | 20 |
| unobservable (needs data we do not have) | 3 | 19 | 22 |
| human (needs a person) | 8 | 10 | 18 |
| not_patient (heading or not about the patient) | 1 | 2 | 3 |
| **All** | **35** | **69** | **104** |

Polarity is the polarity of the criterion the text was first seen under. 22 records list missing concepts. Every one of the 104 conversions assembles into a record that passes validation (none falls back to "not yet converted" in the resolver).

**Our own spot reading** (15 records, `random.sample` with seed 6893 over the file's line order; this is our reading as a team, not an expert or clinical review). We judged 13 of 15 as having a sensible status and rule, and 2 as acceptable but debatable:

- Agreed: active malignancy -> rule (any active cancer code); alcoholism or drug abuse within 2 years -> rule (two condition groups, 730-day look-back); "Randomisation criteria" (a heading) and an introduction line of a list -> not_patient; able to comply with visits, able to tolerate colonoscopy, able to attend follow-up, "deemed unsuitable by the investigator", severe GI disease "in the opinion of the investigator" -> human; history of psychiatric disorders, uncontrolled pulmonary disease, significant diabetic retinopathy -> text with plausible dependency lists; research biologics within 3 months -> unobservable.
- Debatable: "GOLD stage 1-3 COPD (FEV1 > 30% predicted)" -> unobservable, where a partial rule (COPD diagnosis checkable, FEV1 % predicted opaque) would keep more information; "anxiety, depression, mental or legal disabilities" -> partial rule whose anxiety part uses only the catalogue's "severe anxiety (panic)" code, narrower than the text.
- We did not see a wrong polarity, a wrong threshold or a rule that contradicts its text in the sample. The repaired text ("treatment with any medication for the indication of obesity") ended as unobservable, which we also find defensible (the indication of a drug is not recorded).

### 7.3 After the conversion: counts and reruns (no API call)

`jobs/13_trial_updates.py estimate` again (`conversion_estimate_1125_1130_after.json`): the 552 criteria of the 35 in-scope versions are now 424 base + **128 cache** (the 24 of before + the 104 new) + **0 not yet converted**; **35 of 35** in-scope versions are fully matchable (11-25: 10 of 10, 11-27: 13 of 13, 11-30: 12 of 12). Scope and kinds are unchanged (35 in scope: 26 same as base / 2 changed / 7 new; 2 left scope). Nothing remains to convert, so the counted cost is 0.

Host check, same commands as run B with new output names (`local_1125_1130_1000_conv.json`, `local_1125_1130_all_conv.json` and `.log`):

| Run | Versions in scope | Versions equal | Pairs, reference | Pairs, consumer | Differences | Reference: eligible / possible / ruled out | Before the conversion | Idempotence (replay, re-run batch id) |
|---|---|---|---|---|---|---|---|---|
| B, 1,000 | 35 | yes | 2,373 | 2,373 | 0 | 0 / 1,203 / 1,170 | 0 / 1,456 / 917 | yes, yes |
| B, all | 35 | yes | 53,341 | 53,341 | 0 | 0 / 27,752 / 25,589 | 0 / 33,257 / 20,084 | yes, yes |

The pairs are the same (the candidate gate does not depend on the rules); converted criteria move pairs from "possible" to "ruled out" (253 at 1,000 patients, 5,505 at 22,901). None becomes eligible: every one of the 9 new or changed trials still has text, unobservable or human criteria, which stay pending without judge answers. Pair-change counts are the same as before (1,000 patients: 499 new, 105 changed, 119 removed; 22,901: 10,996 / 2,212 / 2,500). Host runs: 1,000 patients 20.4 s, peak 2.85 GB; 22,901 patients 364 s (snapshot 162.9 s, the three evaluations 11.5 to 12.8 s), peak 5.27 GB (cap 8 GB, `run_capped`, whole process tree).

Streaming path (Kafka -> Spark -> PostgreSQL), 1,000 patients only, with new names so that the runs of section 6b stay as they are: topic `trial-updates-run3` (2026-11-23 to 11-30, 6,352 messages, then 2026-11-27 again, 1,120), schema `stream_trialupd_conv`, run and snapshot name `tuconv1000` (own snapshot and checkpoint), driver heap 4 GB. Files: `run_tuconv1000.log`, `run_tuconv1000_replay.log`, `tuconv1000_batches.jsonl`, `tuconv1000_snapshot.json`, `stream_trialupd_conv_compare.json`, `digest_tuconv1000.json`, `digest_tuconv1000_after_replay.json`.

| Check | Result |
|---|---|
| Resolver at start | 1,795 base trials, 27,174 cached conversions (the base conversions plus the 104 new) |
| Run over 11-23 to 11-30 | 7 batches, 7.7 s; evaluation 2.1 s for the first batch (Python workers start), 0.25 to 0.37 s after |
| Against the from-scratch reference | 74 versions in scope, 0 differing; **5,075 pairs = 5,075, 0 differences**; reference 173 eligible / 2,591 possible / 2,311 ruled out (section 6b before the conversion: 173 / 2,844 / 2,058) |
| Not yet converted in `trial_versions` (in scope) | 0 (schema `stream_trialupd` of section 6b: 110 = the 104 texts + the 6 of the constructed edits) |
| 11-27 replayed (2 batches) | 15 trials `unchanged`, 0 versions evaluated; digests of `trial_versions`, `trial_criteria`, `pair_status`, `pair_changes` equal before and after |
| Spark snapshot | 1,000 patients (449 with a focus-disease condition), 29.9 s |

The 173 eligible pairs at 1,000 patients belong to trials of 11-23 and 11-24 that equal the base rule set; they were not affected by the conversion. Memory of this run was not sampled.

## 8. Limitations

- **One fixed simulated time.** Updated trials are evaluated against patient states at 2026-11-01T00:00:00Z, the end of the replay window, while the update days are real dates (2026-11-23 to 11-30).
- **Not part of the per-patient stateful operator.** The trial update consumer runs beside the patient stream, not inside it. For an updated or new trial, later patient events and time-driven changes (a birthday crossing an age limit, a look-back window expiring) are not followed; the patient stream keeps using its own rule set and does not see the new versions.
- **New criteria texts wait for conversion.** A criterion without a base record or cached conversion is "not yet converted", always pending, and blocks a pair from becoming eligible. When a conversion is added to the cache, the trial's version changes only once its update is sent again.
- **No judge answers.** Text criteria (converted or not) are pending, as in the other no-answer runs.
- **Edits are constructed.** The changed trials of run A are edited copies of real trials; the real changed trials are the 2 of 11-27 in run B. No real `withdraw` message was seen (the registry days contain only current studies); withdraw is covered by unit tests only.
- **Ordering.** Within a batch the last message per trial wins and Kafka keeps one trial's messages in order; the consumer does not compare `ts`, so an older update produced after a newer one would replace it.

## 9. What was not measured or not verified

- The streaming path ran on the real days at both scales (section 6b); not measured there: a long-running consumer over many days, Spark executor-level memory (only container and VM samples), and the effect of the other jobs on latency (it ran alone).
- Peak memory of the host 1,000-patient `local` runs: not recorded.
- Correctness of the converted rules themselves and of eligibility for real patients: not in scope here (synthetic patients, no ground truth). For the 104 new conversions only our own reading of 15 records exists (section 7.2); no expert review.
- After the conversion the streaming path was rerun at 1,000 patients only; the 22,901-patient streaming run, the crash and restart test and the live latency run were not repeated with the converted rules (the host check at 22,901 patients was).
- The six not yet converted texts of the constructed edits (run A) were not converted; they are constructed, not registry text.
- How the conversion behaves on later update days (share needing a repair, cost per day) is known from this one batch only.

## 10. How to re-run

```powershell
# fetch update days (public API, no key)
.venv\Scripts\python.exe scripts\fetch_trial_updates.py 2026-11-25 2026-11-30

# constructed edits of three in-scope trials of 2026-11-24
.venv\Scripts\python.exe scripts\trial_updates_check.py make-edits --days 2026-11-24 --n 3 --out data\processed\stream\trial_updates\edits.jsonl

# host runs of the consumer logic (in-memory store), with the from-scratch check
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\trial_updates_check.py local --days 2026-11-23 2026-11-24 --edits data\processed\stream\trial_updates\edits.jsonl --sample 1000
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\trial_updates_check.py local --days 2026-11-23 2026-11-24 --edits data\processed\stream\trial_updates\edits.jsonl --sample 0
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 5 -- .venv\Scripts\python.exe scripts\trial_updates_check.py local --days 2026-11-25 2026-11-30 --sample 1000 --out local_1125_1130_1000.json
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 5 -- .venv\Scripts\python.exe scripts\trial_updates_check.py local --days 2026-11-25 2026-11-30 --sample 0 --out local_1125_1130_all.json

# counted conversion cost (no API call)
.venv\Scripts\python.exe jobs\13_trial_updates.py estimate --days 2026-11-23 2026-11-24
.venv\Scripts\python.exe jobs\13_trial_updates.py estimate --days 2026-11-25 2026-11-30 --out conversion_estimate_1125_1130.json

# tests
.venv\Scripts\python.exe -m pytest -q tests\trialupd

# streaming path (section 6b)
.venv\Scripts\python.exe jobs\13_trial_updates.py produce --days 2026-11-23 2026-11-30 --topic trial-updates-run1
docker compose run --rm -e SPARK_DRIVER_MEMORY=4g spark python3 jobs/13_trial_updates.py snapshot --name tu1000 --sample 1000
docker compose run --rm -e SPARK_DRIVER_MEMORY=4g spark python3 jobs/13_trial_updates.py run --name tu1000 --schema stream_trialupd --topic trial-updates-run1
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 5 -- .venv\Scripts\python.exe scripts\trial_updates_check.py compare --schema stream_trialupd --days 2026-11-23 2026-11-30 --sample 1000
.venv\Scripts\python.exe scripts\trial_updates_check.py digest --schema stream_trialupd
# crash and restart: add -e CTM_CRASH_BEFORE_COMMIT=3 (or CTM_CRASH_AFTER_COMMIT=4) to a run with its own --name and --schema
#   and --snapshot tu1000, run it again without the variable, then compare the digests
# all patients: snapshot --name tuall --sample 0 --partitions 32; run --name tuall --schema stream_trialupd_all; compare --sample 0
# conversion of the outstanding texts (paid; dry run first; run once on 2026-12-02, section 7.2)
.venv\Scripts\python.exe scripts\convert_trial_updates.py --days 2026-11-25 2026-11-30 --max-usd-delta 0.90 --expect-ledger 24.27829 --expect-items 104 --dry-run

# after the conversion (section 7.3, no API call)
.venv\Scripts\python.exe jobs\13_trial_updates.py estimate --days 2026-11-25 2026-11-30 --out conversion_estimate_1125_1130_after.json
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 8 -- .venv\Scripts\python.exe scripts\trial_updates_check.py local --days 2026-11-25 2026-11-30 --sample 1000 --out local_1125_1130_1000_conv.json
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 8 -- .venv\Scripts\python.exe scripts\trial_updates_check.py local --days 2026-11-25 2026-11-30 --sample 0 --out local_1125_1130_all_conv.json
.venv\Scripts\python.exe jobs\13_trial_updates.py produce --days 2026-11-23 2026-11-30 --topic trial-updates-run3
docker compose run --rm -e SPARK_DRIVER_MEMORY=4g spark python3 jobs/13_trial_updates.py snapshot --name tuconv1000 --sample 1000
docker compose run --rm -e SPARK_DRIVER_MEMORY=4g spark python3 jobs/13_trial_updates.py run --name tuconv1000 --schema stream_trialupd_conv --topic trial-updates-run3
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 8 -- .venv\Scripts\python.exe scripts\trial_updates_check.py compare --schema stream_trialupd_conv --days 2026-11-23 2026-11-30 --sample 1000 --out stream_trialupd_conv_compare.json
.venv\Scripts\python.exe scripts\trial_updates_check.py digest --schema stream_trialupd_conv --out digest_tuconv1000.json
# then produce --days 2026-11-27 --topic trial-updates-run3, run again, digest --out digest_tuconv1000_after_replay.json
```

Code: `src/ctm/trialupd/` (`study`, `resolve`, `match`, `consumer`, `store`, `spark`, `reference`, `estimate`), `jobs/13_trial_updates.py`, `scripts/trial_updates_check.py`, `scripts/convert_trial_updates.py`, `scripts/fetch_trial_updates.py`, `tests/trialupd/`. Small changes elsewhere: `ctm.replay.rulesets.trial_meta` (one trial record to its gate metadata, now shared by the replay and the consumer) and the description of the `trial-updates` topic in `ctm.stream.topics`.
