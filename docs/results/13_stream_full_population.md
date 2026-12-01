# 13 Stream over all patients (full rule set): it finished, the results match offline R5; judge cost estimate

## Conclusions

1. **The stored results are identical to offline R5.**
   - 16,314,423 state changes, the same on both sides.
   - The pairs at the end, the 43 counters, and the two per-trial tables are all identical.
   - Monthly status counts: the stream itself does not store them; the comparison script recomputes them from the state changes. With pairs removed at death placed in the month of the death event, all 360 cells are identical.
2. **It finished, but it was not one clean run**: a start + three resumed segments + one launch for the end time, with settings changed in between. The total time is the sum of the measured segments, about 2.8 hours.
3. **Cost estimate** (only an estimate; no model was called), $0.000107 per paid request:

| Selection | Pairs | Tasks | Paid requests | Cost |
|---|---|---|---|---|
| ≤1 item left | 8,200 | 8,200 | 7,835 | $0.84 |
| ≤2 items left | 45,143 | 62,785 | 60,043 | $6.42 |
| ≤3 items left | 95,990 | 122,815 | 117,368 | $12.56 |
| Ask everything | 1,132,424 | 2,713,422 | at most 2,595,944 | at most $278 |

   - Section 4 has the cache hits, the pessimistic price, the expected number of rule-outs, and the cost of Sonnet review.

## Final results (evening of 2026-11-26, local time; after the end time was processed)

1. **It finished, but it was not one clean run.**
   - A start + three resumed segments + one launch to process the end time, with settings changed in between.
   - The total time is the sum of the measured segments: about 2.8 hours, plus 3 minutes for the last launch; pauses between segments are not included.
2. **End time** (tick 2026-11-01T00:00:01Z):
   - Three batches, taking 83 seconds + 2 seconds + 2 seconds (measured). The first batch had to re-read the state of every patient from the checkpoint.
   - This batch wrote 21,859 state changes, the last batch 167.
   - This launch did not grow the virtual disk file (127.44 GB → 127.44 GB, decimal); it reused freed space. The previous launch grew it by 18 GB at the start.
3. **Final sizes and row counts** (measured):

| Item | Size / rows |
|---|---|
| `status_changes` | 16,314,423 rows (R5 `status_changes` is also 16,314,423), 6.3 GB |
| `pair_status` | 3,720,114 rows (of which still tracked 3,131,651 = eligible 15,046 + possible 1,411,065 + ruled out 1,705,540), 5.9 GB |
| `judge_latest` | 6,200,049 rows, 2.6 GB |
| schema `stream_fpop` | 15.8 GB in total (including indexes and the fetched fact views) |
| Checkpoint directory | 22 GB (the whole `fpop` directory 26 GB; after the launch used for the estimate) |
| Topic `patient-events-fpop` | 19,185,860 messages (19,185,859 events + 1 tick), 2.0 GB |
| Sink batches | `sink_batches` 53 rows (batches 0–52; 51 and 52 are from the launch used for the estimate, with no new state changes), 0 skipped reruns |
| Virtual disk file | 127.44 GB (118.68 GiB); D drive free 127.2 GiB |

4. **The gap in event counts (19,185,859 − 19,180,783 = 5,076) is reconciled.**
   - The stream counter `events_after_death` totals 5,076, exactly the same as offline R5.
   - R5's numbers: `events_received` 19,185,859, `events_applied` 19,180,783, `events_after_death` 5,076.
   - That is, these are events after the patient's death; both sides only count them and do not apply them.
5. **Aggregate comparison with R5 (all patients)** (`scripts/stream_compare_aggregate.py`):
   - Identical parts:
     - the 43 counters;
     - the status at the end, the distribution of candidates by "items left", the distribution of candidates' pending items by kind;
     - the final status per trial (1,790 trials, 5,370 cells), the per-trial detail (14,360 cells).
     - **All 360 cells of the monthly status counts are identical**: pairs removed at death are placed in the month of the patient's death event (kind = death in the event data).
       - Results in `data/processed/stream/full_rules/fpop_compare2.json`.
       - The report also gives the old placement: using `pair_status.sim_ts`, 8 cells differ.
   - **Limitation**: the stream does not store monthly counts.
     - For pairs removed at death, `pair_status.sim_ts` is the patient's clock when the row was last written, not the time of removal.
     - When the same batch also contains events after the death, `sim_ts` is later than the death. This time that affected 8 patients and 3,146 pairs.
     - So this column cannot be read as the removal time. The stream code was not changed this time.
   - In the first comparison (placing by `sim_ts`), **8 cells of the monthly status counts differed** (out of 360), all "ruled out", with the stream higher:

| Month | R5 | Stream (recomputed by script) | Difference |
|---|---|---|---|
| 2017-10 | 1,209,631 | 1,209,662 | +31 |
| 2017-11 | 1,219,396 | 1,219,435 | +39 |
| 2019-08 | 1,341,390 | 1,341,544 | +154 |
| 2022-01 | 1,464,412 | 1,465,784 | +1,372 |
| 2022-04 | 1,479,540 | 1,480,608 | +1,068 |
| 2023-05 | 1,528,641 | 1,528,649 | +8 |
| 2024-09 | 1,602,996 | 1,603,287 | +291 |
| 2025-07 | 1,646,774 | 1,646,988 | +214 |

   - **Cause**: the stream does not store "monthly counts"; the comparison script recomputes them from the state change table.
     - Pairs removed at death (588,463, the same as R5 `pairs_dropped_at_death`) have no state change rows.
     - The script uses `pair_status.sim_ts` (the patient's clock when the row was written) to decide the month in which they were removed.
     - For 8 patients (3,146 pairs), the same batch of 400,000 messages also contained events after their death. These events are only counted, not applied, but they push the patient's clock forward, so `sim_ts` falls in a month after the death.
   - **Verification**:
     - Using the time of the death event itself (the one with kind = death in the event data) to decide the removal month, all 360 cells are identical (0 cells differ).
     - Using `patients.death_date` to decide the month still leaves 2 cells different: for 2 patients the death event and `death_date` are not in the same month.
     - Script: `data/processed/stream/full_rules/fpop_month_diff.py` (not in version control).
   - The stored results themselves do not differ. What differed was the approximation used by the comparison script.
   - `scripts/stream_compare_aggregate.py` has been changed:
     - By default it uses the time of the death event; `per_month_row_clock` still gives the result using `sim_ts`.
     - Added 3 tests (`tests/stream/test_compare_aggregate_month.py`) that do not need the full data.

## 4. Judge cost estimate (2026-11-26, local time, only an estimate)

- Method:
  - Launch the stream once from the `fpop` checkpoint, and first fetch the fact views with `jobs/11_judge_bridge.py --dry-run --fetch-views --max-to-confirm 3`;
  - then run `scripts/stream_judge_estimate.py --max-to-confirm 1 2 3`, and compute "ask everything" separately.
  - `CTM_JUDGE_CLOUD` was not set; no judge was called and no money was spent.
- Cache: `data/processed/judge/cache.sqlite` (read-only), keys the same as in the sample run (`judge-v2`, the Haiku 5.5 batch service key).
- Tasks with no facts cost nothing (the judge service answers directly).
- Expected rule-outs:
  - for cached tasks, computed from the actual cached verdicts;
  - for paid tasks, using **the rates measured in the sample run**: inclusion criteria "not met" 36.7%, exclusion criteria "met" 15.9%;
  - criteria with "unknown polarity" are not counted as rule-outs.
- Prices: Haiku $0.000107 per paid request (pessimistic price at 1.5×); Sonnet review $0.00136 per rule-out.
- Batch count assumes 10,000 paid requests per batch; drain time uses the 12–15 minutes per batch measured on the sample (extrapolated).

| | ≤1 item left | ≤2 items left | ≤3 items left | Ask everything (reference) |
|---|---|---|---|---|
| Pairs | 8,200 | 45,143 | 95,990 | 1,132,424 |
| Latest requests | 8,200 | 64,932 | 133,298 | 3,615,493 |
| Distinct tasks | 8,200 | 62,785 | 122,815 | 2,713,422 |
| No facts (free) | 0 | 6 | 29 | known only for the 29 whose views were fetched (the other 2.59 million had no views fetched) |
| Cache hits | 365 | 2,736 | 5,418 | 117,449 |
| Paid requests | 7,835 | 60,043 | 117,368 | at most 2,595,944 |
| Cost ($0.000107) | $0.84 | $6.42 | $12.56 | at most $277.77 |
| Pessimistic (1.5×) | $1.26 | $9.64 | $18.84 | at most $416.65 |
| Expected rule-outs (cache actual + paid at sample rates) | 2,199 (225 + 1,974) | 18,234 (1,432 + 16,802) | 35,170 (2,555 + 32,615) | about 634,500 (27,739 + 606,785) |
| Sonnet review of all rule-outs | $2.99 | $24.80 | $47.83 | about $863 |
| Batches of 10,000 | 1 | 7 | 12 | 260 |
| Drain time (12–15 minutes per batch, extrapolated) | 12–15 minutes | 1.4–1.8 hours | 2.4–3.0 hours | 52–65 hours |

- In "≤3 items left", 2,086 of the paid requests are criteria with unknown polarity and are not counted in the rule-outs.
- "Ask everything" is a reference number:
  - fact views were fetched only for the "≤3 items left" part; for the other roughly 2.59 million tasks we do not know whether they have facts;
  - so the paid count and cost are upper limits (cache hits are looked up by facts hash and do not need views).
  - Extrapolating from the share without facts in ≤3 items (29 / 122,815), only a few hundred would be free.
- **Time to fetch fact views** (measured): 122,815 views, 141 seconds from sending the request to retrieving all of them.
  - This includes the first batch after the stream launch re-reading the state of all patients (about 20 seconds);
  - the batch that handled the view request took 67 seconds (stateful step 63 seconds).
  - A real drain also has to fetch the views the same way first.
- This launch did not grow the virtual disk file (127.44 GB unchanged). Fetching views does not change the results: state changes are still 16,314,423, `pair_status` is unchanged.
- Relation to the budget (facts, not a recommendation): total budget $60; so far the whole project has spent $38.93 (rule conversion ledger $24.28 + judge ledger $14.65), leaving about $21.07 within the cap.
  - "≤2 items left" with Haiku only ($6.42, pessimistic $9.64) fits;
  - "≤2 items left" plus Sonnet review of **all** expected rule-outs (about $31 in total) does not fit; review could only be sampled;
  - "≤3 items left" with Haiku only ($12.56, pessimistic $18.84) just fits; adding review of all rule-outs (about $60 in total, pessimistic $67) does not fit.

---

(The following was written when resumed segment 3 stopped and is kept as a record; the final numbers are the ones above.)

Written 2026-11-26/27. Rules `full_a_conv3`, all 22,901 patients, 19.19 million replay events. No model was called, no money was spent.

- First attempt (old sink): run `fullall`, stopped at batch 17. The schema, topic and checkpoint have all been deleted.
- Second attempt: run `fpop`, schema `stream_fpop`, topic `patient-events-fpop`.
  - It was not one clean run: it was split into a start and three resumed segments, with settings changed in between (memory, WAL, checkpoint retention, malloc arena).
  - So the total time below is the sum of the measured times of the segments, not the time of one continuous run.

| Segment | Batches | Settings | How it ended |
|---|---|---|---|
| Start | Initial state + batch 0 | Stateful operator and staging write in one job, heap 8g, `shared_buffers` 1GB | At batch 1 the JVM was killed by the system OOM killer (kernel record exists) |
| Resume 1 | Batches 1–27 | Two jobs, chunked staging, heap 4g, `shared_buffers` 256MB | Stopped by the "D drive free < 60 GB" rule |
| Resume 2 | Batches 28–44 | Added `MALLOC_ARENA_MAX=2`, WAL 4GB, checkpoint retention 3 batches / one snapshot every 5 batches | Stopped by the "virtual disk file growth > 10 GB" rule |
| Resume 3 | Batches 45–47 (including the last event in the topic) | Same as resume 2; Docker had been shut down and the virtual disk compacted before | Stopped by the "virtual disk file growth > 25 GB" rule (stopped cleanly after batch 47 was merged) |
| Not run | The tick at the end time (2026-11-01T00:00:01Z) and the timers it triggers | — | — |

## Conclusions

1. **All events were processed, but the run did not fully finish.**
   - Batch 47 read the last offset of the topic (19,185,859).
   - Applied events in `batch_metrics` total 19,180,783. The 5,076 missing are, as with 1,000 patients, events not counted as "applied" (for example events after death); they were not checked one by one here.
   - The end-time tick has not been written yet, and the last batch of timers it triggers has not run. With 1,000 patients this step took about 15–20 seconds (extrapolated, it is also short for the full population).
   - Under the rule "once stopped, do not launch again" it was not run. So the aggregate comparison with R5, the dry run and the cost estimate have not been done yet.
2. **Resume 3 took 650 seconds (measured)**:
   - per-batch totals 203 / 214 / 224 seconds (measured), of which compute + staging write 132 / 152 / 144 seconds, merge 71 / 63 / 81 seconds;
   - full rebuild of the 9 secondary indexes 37.8 seconds;
   - virtual disk file 99.92 GB → 127.44 GB (+27.5 GB, decimal; that is 93.06 → 118.68 GiB). Used space inside the virtual disk only rose from 89 GB to 92 GB.
3. **Memory is no longer a problem.** Throughout resume 2 (127 samples, one every 30 seconds):
   - VM available memory at least 3.9 GiB, swap at most 2.1 GiB;
   - JVM PSS at most 5.4 GiB (in resume 1 it was 7.3 GiB, plus 1.5–2.6 GiB of swap);
   - 16 Python worker processes, at most 5.0 GiB in total;
   - no new OOM records.
   - Resume 3 (22 samples): available memory at least 4.1 GiB, swap at most 1.9 GiB, JVM at most 4.8 GiB, Python total at most 5.0 GiB.
4. **Both stops were because the Docker virtual disk file was growing, even though the used space inside the disk barely changed.**
   - In the first 6 minutes of resume 3, the file grew by 18 GB (the first batch has to read the state of all patients from the checkpoint).
   - After compaction, writes all land in new locations.
   - In resume 2 the file size did not change for the first 60 minutes (207.42 GB). Then within 7 minutes it rose to 218.66 GB (+11.2 GB), and D drive free fell from 56.5 GB to 45.3 GB.
   - At the same time, used space inside the virtual disk fell from 95 GB to 89 GB (df): the checkpoint shrank from 31 GB to 20 GB, the WAL from 17 GB to 4 GB.
   - So the assumption "the roughly 84 GB already freed inside the virtual disk will be reused first" did not hold in the second half: the file system started writing to new locations.
   - Why it did not grow for the first 60 minutes and then suddenly grew was not worked out.
5. **Resume 2 was slower than resume 1; the cause was not isolated.**
   - Resume 2: 1,662 events/s, 208–269 seconds per batch (median 238), of which compute + staging write 139–178 seconds, merge 69–102 seconds.
   - Resume 1: 2,342 events/s, 121–204 seconds per batch.
   - Tables grow larger and merges grow slower; this is visible in both segments. In addition, resume 2 also changed `MALLOC_ARENA_MAX=2`, `max_wal_size` 4GB, and checkpoint retention 3 batches. Which of these slowed the compute phase (median 117 → 151 seconds) was not measured separately.
6. **Not done** (all of these need the end-time tick processed first):
   - aggregate comparison with R5 (all patients);
   - `--dry-run --fetch-views`;
   - cost estimates for "≤1/2/3 items left" and "ask everything".

## 1. Reductions made before resume 2 (step 1)

| Item | What changed | Measured result |
|---|---|---|
| PostgreSQL WAL | `max_wal_size` 16GB → 4GB (`docker-compose.yml`; no job was running when ctm-postgres was rebuilt, the data volume was not touched, all schemas were checked) | A plain CHECKPOINT did not shrink pg_wal (17 GB → 16 GB): the extra space is segments recycled in advance and kept for later use, and CHECKPOINT does not delete them. After using up these segments with `pg_logical_emit_message` + `pg_switch_wal()` and then CHECKPOINT, it became **4.1 GB** (256 segments); it was still 4.1 GB at the end of resume 2 |
| Checkpoint retention | `spark.sql.streaming.minBatchesToRetain` 10 → 3; `stateStore.minDeltasForSnapshot` 10 → 5 (environment variables `CTM_MIN_BATCHES_TO_RETAIN`, `CTM_MIN_DELTAS_FOR_SNAPSHOT`; defaults unchanged) | Checkpoint directory (`fpop/checkpoint`): **31 GB → 18 GB** (at batch 32 of resume 2) → **20 GB** at the end |
| JVM malloc arena | `MALLOC_ARENA_MAX=2` (only in the stream container) | 1,000-patient check (`p1000a`, 16 batches): results identical to the reference hashes column by column; JVM PSS at most 3,514 MiB (`p1000v` 4,406), throughput 2,410 / 2,686 events/s (`p1000v` 2,430 / 2,705). Adopted |
| Cleanup | Deleted `stream_p1000m`, `stream_p1000a` and their topics and checkpoints; emptied `/scratch/spark-local` | `stream_p1000` and the protected schemas were not touched |

### What the roughly 1.3 GB per batch in the checkpoint is

Breakdown when resume 1 stopped (31 GB):
- RocksDB changelog: 25.5 GB, 48 partitions, about 28 MB per partition per batch. Every patient touched has its whole state rewritten in every batch.
- SST files: 6.9 GB.
- Snapshot zip files: under 1 MB.

The retention rule is: starting from the oldest snapshot still needed, all later changelogs are kept. So with 10 batches retained and one snapshot every 10 batches, there were always 17–18 batches of changelog on disk.

After changing to 3 batches retained and one snapshot every 5 batches, the changelogs of batches 21–28 were cleaned up at batch 32. Deletion lags a little behind the creation of new snapshots, so there can be up to about 7 batches of changelog.

## 2. Memory

### 1,000 patients (48 partitions, 50,000 messages per batch, PSS, MiB)

| | Before the memory fix (`p1000m`) | After the memory fix (`p1000v`) | Plus arena=2 and checkpoint retention 3 (`p1000a`) |
|---|---|---|---|
| Python worker processes (count, total) | 32, 10,199 | 16, 5,291 | 16, 5,254 |
| JVM | 3,747 | 4,406 | 3,514 |
| PostgreSQL (anon + shared) | 1,074 | 350 | 357 |
| VM available memory, minimum | 487 | 4,214 | 5,131 |
| Swap, maximum | 3,123 | 462 | 447 |
| Throughput (all / excluding first batch, events/s) | 2,478 / 2,804 | 2,430 / 2,705 | 2,410 / 2,686 |
| Checkpoint size | 1.49 GB | 1.49 GB | 1.04 GB |

- Before the memory fix there were 32 Python processes because the stateful operator and the staging write were in the same Spark job; each task needed two processes at once, and after reuse both held the rules.
- Now each batch is split into two jobs: first `persist(DISK_ONLY)` + `count()`, then the staging write.
- Measurement method:
  - `scripts/stream_mem_watch.py` reads PSS from `/proc/<pid>/smaps_rollup` (shared pages are split proportionally, so the groups add up to the total).
  - PostgreSQL processes cannot have `/proc` read from docker exec, so the container cgroup's anon + shmem is used.

### All patients

| | Resume 1 (batches 1–27) | Resume 2 (batches 28–44) |
|---|---|---|
| Settings | heap 4g, `shared_buffers` 256MB | plus `MALLOC_ARENA_MAX=2`, WAL 4GB, retain 3 batches |
| Python worker processes, total maximum | 5,309 | 5,003 |
| JVM PSS maximum | 7,289 (plus 1.5–2.6 GiB in swap) | 5,446 |
| VM available memory, minimum | 1,905 | 3,878 |
| Swap, maximum | 4,096 (full from batch 7 on) | 2,089 |
| Container memory maximum (docker stats) | 12.35 GiB | 10.4 GiB |

- OOM records: the Docker VM's dmesg has two global OOMs related to this run; both killed java.
  - About 22:17:41 UTC, `fpop` batch 1: anon-rss 4.9 GB, triggered by postgres;
  - about 22:11:32 UTC, at the end of init-state: anon-rss 9.1 GB.
  - Neither of the two later resumed segments has new OOM records.
- Curve files: `data/processed/stream/full_rules/fpop_mem.jsonl` (resume 1), `fpop_mem2.jsonl` (resume 2), `fpop_mem3.jsonl` (resume 3). In the last two, each sample also carries the virtual disk file size and D drive free space.
- Docker was restarted before resume 3, so dmesg starts from scratch and contains no OOM records.

## 3. Numbers for all patients

| | Start | Resume 1 | Resume 2 | Resume 3 |
|---|---|---|---|---|
| Batches | 0 | 1–27 | 28–44 | 45–47 |
| Events (applied) | 400,000 | 10,800,000 | 6,800,000 | 1,190,000 |
| Wall clock | topic write 153 seconds + initial state 285 seconds + batch 0 142 seconds | 4,615 seconds | 4,096 seconds | 650 seconds |
| Speed | — | 2,342 events/s | 1,662 events/s | about 1,820 events/s (including startup) |
| Per batch (min / median / max) | 142 seconds | 121 / 168 / 204 seconds | 208 / 238 / 269 seconds | 203 / 214 / 224 seconds |
| Of which: compute + staging write | 105 seconds | 96–131 seconds | 139–178 seconds | 132–152 seconds |
| Of which: merge | 37 seconds | 25–78 seconds | 69–102 seconds | 63–81 seconds |
| Secondary index rebuild (9, `--bulk-indexes`) | — | 28.2 seconds (58% of the data) | 41.1 seconds (94%) | **37.8 seconds (all events)** |

- Output per batch: about 240,000–310,000 state changes, 1.58–1.98 million latest requests, 400,000–510,000 pairs.
- The wall-clock total is the sum of the measured segments, not one continuous run: start about 10 minutes + resume 1 77 minutes + resume 2 68 minutes + resume 3 11 minutes ≈ 2.8 hours. It does not include pauses between segments, nor the end-time tick (not run yet).
- Resumes 2 and 3 were slower than resume 1; the cause was not measured separately (see conclusion item 5).
- Sizes after resume 3 stopped (measured):

| Item | Size |
|---|---|
| schema `stream_fpop` | 15.6 GB (including indexes): `status_changes` 6.3 GB (16.29 million rows), `pair_status` 5.9 GB (3.72 million rows), `judge_latest` 2.6 GB (6.2 million rows) |
| Checkpoint `/scratch/ctm_stream/fpop/checkpoint` | 25 GB |
| Whole `/scratch/ctm_stream/fpop` (checkpoint + about 4 GB initial state) | 29 GB |
| Topic `patient-events-fpop` | 19,185,859 messages; the Kafka data directory is about 2.3 GB in total |

- These table sizes were measured before the end-time tick and are not final values.

### What each disk number means (one place)

- **Checkpoint 31 GB and 35 GB**: 31 GB is the checkpoint directory `fpop/checkpoint`; 35 GB is the whole `fpop` directory (checkpoint + about 4 GB initial state); both are the numbers when resume 1 stopped. At the end of resume 2 they were 20 GB and 24 GB.
- **The D drive numbers**: the watchdog uses decimal GB (10^9 bytes); PowerShell's `Get-PSDrive` uses GiB (2^30).
  - 59.6 GB: D drive free recorded by the watchdog when resume 1 first triggered the 60 GB rule (decimal).
  - 57.2 GB: value recorded by the watchdog when resume 1 stopped (decimal).
  - 52.7: value read by PowerShell after resume 1 stopped, in GiB, about 56.5 GB (decimal).
  - 56.5 GB at the start of resume 2, 45.3 GB when it stopped (both decimal).
- **Virtual disk file** `docker_data.vhdx`:
  - 207.42 GB (= 193.2 GiB) at the start of resume 2, 218.66 GB (decimal) when it stopped.
  - After that Docker was shut down and compacted: **203.65 GiB → 93.03 GiB**. The compaction was done manually, outside the run scripts; the run itself did not touch Docker.
  - 99.92 GB (93.06 GiB) at the start of resume 3, 127.44 GB (118.68 GiB) when it stopped, +27.5 GB.
  - D drive free: 164.1 GB at the start of resume 3 (watchdog, decimal; = 152.8 GiB), 127.2 GiB after it stopped.
- Rules for resume 3: D drive < 110 GiB (written in the watchdog as 118.1 GB decimal), virtual disk growth > 25 GB, available memory < 0.5 GiB for more than one minute, expected remaining time > 1 hour.
  - The one triggered was virtual disk growth: it reached +25.3 GB during batch 46. It stopped only after batch 47 finished merging.

## 4. Verification (1,000 patients, all passed)

- `p1000v` (after the memory fix) and `p1000a` (plus arena=2 and retention 3) against offline `R5_full_a_conv3_1000p`:
  - state changes 684,563 / 684,563;
  - pairs at the end 156,262, 0 different;
  - counter differences {};
  - `judge_latest` 266,160 rows.
- Identical column by column to `p1000m` (before the memory fix) (`scripts/stream_sink_compare.py`). MD5 equals the values recorded before `stream_p1000` was drained: pair_status `ddb753cd…`, judge_latest `0869cf35…`, status_changes `8d67acdf…`.
  - `stream_p1000` later had a drain with stub verdicts, so it was not compared directly.
- `p1000vk`: force-killed once after batch 5 staging and once after batch 9 merge; results identical to R5, identical column by column, `skipped_reruns` = 1.
- All 781 tests pass.

## 5. What is still needed to finish

- Only the end-time tick is left:
  - write one tick (`jobs/07_replay_to_kafka.py tick --topic patient-events-fpop --at 2026-11-01T00:00:01Z`);
  - then run `jobs/08 run` once more with the same settings to process the timers;
  - with 1,000 patients this step took 13–17 seconds; it has not been measured on the full population.
- Under the run rules, this step is a separate, deliberate launch.
- Then, to do:
  - aggregate comparison (`scripts/stream_compare_aggregate.py --schema stream_fpop --reference data/processed/replay/R5_full_a_conv3_all`);
  - with the stream running, `jobs/11 --dry-run --fetch-views --max-to-confirm 3`;
  - `scripts/stream_judge_estimate.py --max-to-confirm 1 2 3`;
  - the numbers for "ask everything".

## 6. State at the stop

- The stream container is not running; Kafka and PostgreSQL are running (`max_wal_size` 4GB, `shared_buffers` 256MB).
- `stream_fpop`:
  - batches 0–47 merged (`sink_batches` 48 rows, `skipped_reruns` 0);
  - the 9 secondary indexes rebuilt;
  - staging tables emptied.
- The checkpoint stopped with batch 47 committed; the topic has been read to the last offset.
- Topic `patient-events-fpop` kept; `/scratch/spark-local` emptied.
- `stream_p1000` and all protected schemas kept. `p1000m`, `p1000v`, `p1000vk`, `p1000a` all deleted (schema, topic, checkpoint).

## 7. Not measured

- The time of the end-time tick step and the final sizes after it.
- The aggregate comparison with R5 (all patients).
- Fact views, cache hits, and the cost estimates for "≤1/2/3 items left" and "ask everything".
- Which setting made the compute phase slower in resumes 2 and 3 (arena=2, WAL, and retained batches were not measured separately).
- Why the virtual disk file only started growing after minute 60 of resume 2, and why it grew fast right from the start after compaction.
- The per-event reasons why "applied" events are 5,076 fewer than the topic.
