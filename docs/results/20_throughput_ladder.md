# 20 Throughput of the stream with the full rule set: rate ladder, cloned 2x population, Kafka partitions (Experiment 5)

Written 2026-12-01. Rules `full_a_conv3` (1,795 trials, 27,331 criteria). No model was called and no money was spent (asynchronous
judging with no answers, as in results 11 and 13). Everything ran on one laptop (24 cores, 31.4 GB RAM) where Kafka, Spark,
PostgreSQL and the producer share the machine; Docker's VM has 15.3 GiB. Numbers come from `data/processed/stream/exp5/`
(not in version control): `summary.json`, `<run>_run.json`, `<run>_batches.json`, `<run>_mem.jsonl`, `compare_*.json`.

## Conclusions

1. **Highest sustained arrival rate (all 22,901 patients, 1 partition): 1,000 events/s; first failing rate: 1,400 events/s.**
   At 1,000 events/s the micro-batches settle at about 57 s and 56,000 events; an event is committed in PostgreSQL
   83 s after it is produced (median), 110 s at the 95th percentile, 120 s at most. At 1,400 events/s the backlog grows by
   about 250 events/s and batches keep growing (median 104 s, latency p95 200 s). At 1,800 events/s batches hit the cap of
   200,000 messages and the stream processes about 1,330 events/s.
2. **Why there is a ceiling.** The time of a micro-batch grows with its size roughly as size^0.72 (least-squares fit in log-log on 144
   batches: every batch with events of the four runs except each run's first one, which applied 414-557 events; figure 2): bigger batches are cheaper per event, because a patient's state is read and written once per batch.
   A fixed arrival rate therefore settles where `batch time = f(rate x batch time)`; that point exists up to about 1,300 events/s
   with the 200,000-message cap (the fit gives 153 s for 200,000 events). Above it the batch is capped and the backlog grows.
   The price of the higher rates is latency: about 1.5 batch times.
3. **Where the time goes**: the stateful step (Kafka read, shuffle, per-patient engine, state read/write) is 61-86% of a batch,
   the parallel staging write 4-9%, the single-transaction merge into PostgreSQL 7-35%. The merge share grows with batch size
   and with the size of the tables (it is 24% at 1,000 events/s and 32-35% at 1,400-1,800 events/s in the ladder, whose schema holds
   the 2.28 million initial pairs).
4. **Twice the patients (cloned load-test data) costs little at these rates.** With 45,802 patients the batch cost curve is the same
   (figure 2); 500 events/s is sustained (batch median 11 s, latency p50 16 s), 800 events/s was not sustained in its
   170-second window (backlog slope 91 events/s; the 1x run at 800 events/s had 31 events/s). RocksDB SST files 3.30 GB
   versus 2.02 GB at 1x, checkpoint 9.8 GB versus 6.5 GB for the same rate schedule, state memory reported by Spark about 1.05 GB
   in both (RocksDB is capped at 1 GB). **The 4x population (91,604 patients) was not run**: after the 2x run D: had 95.8 GiB free,
   at the 95 GiB limit of this experiment (section 6).
5. **4 Kafka partitions read near the head of the log give exactly the same results as 1 partition and as the offline replay.**
   With paced input (500 then 800 events/s) every batch reads everything available, the watermark never passes an unread event:
   0 rows dropped by the watermark, 0 late bursts, and on the 1,000-patient check 121,222 status changes identical to offline, 0
   different final pair states; all 600,538 status changes of the two schemas identical to each other. Throughput is the same
   within the noise (section 5). So the reason given in result 05 for one partition holds only for **catching up** (a backlog read
   with `maxOffsetsPerTrigger`); reading near the head, more partitions are safe. 8 partitions were not run (disk).
6. **Correctness of a ladder run**: the ladder run (all four rates, then the rest of the events to 2018-02-01 and an end tick)
   equals the offline replay on the 1,000-patient sample: 187,892 status changes identical, 103,224 final pair states and all
   103,224 `pair_status` rows identical, candidate picture identical.
7. **Memory was not the limit; disk was.** Spark container at most 11.0 GiB, Docker VM available memory at least 3.7 GiB during the
   stream runs, swap at most 2.6 GiB. Two init-state steps ran the VM low (section 6), and Docker's virtual disk grew by 23.9 GiB
   (119.4 -> 143.3 GiB) although every checkpoint, schema and topic of this experiment was deleted again.

## 1. What was run

| Run | Patients | Partitions | Initial rows in its schema | Rate schedule (events/s : seconds) | After the schedule |
|---|---|---|---|---|---|
| `exp5_cal` (calibration) | 22,901 | 1 | no | 400,000 events at once, then 1,000:240 | stopped |
| `exp5_l1` (ladder) | 22,901 | 1 | yes (init-state of this run) | 600:420, 1,000:420, 1,400:420, 1,800:420 | rest of the events before 2018-02-01 as fast as possible, end tick |
| `exp5_p1` | 22,901 | 1 | no (initial state of `exp5_l1`) | 500:300, 800:290 | rest before 2017-02-01, end tick |
| `exp5_p4` | 22,901 | 4 | no (initial state of `exp5_l1`) | 500:300, 800:290 | rest before 2017-02-01, end tick |
| `exp5_s2` | 45,802 (cloned 2x) | 1 | no (its own init-state, state only) | 500:300, 800:290 | stopped |
| `exp5_s4` | 91,604 (cloned 4x) | 1 | - | not run (disk) | - |
| `exp5_p8` | 22,901 | 8 | - | not run (disk) | - |

Every run starts from the starting state of 2016-11-01 (a new checkpoint), so every run begins at the start of the replay window
and works through simulated time from there; later ladder steps therefore also see larger patient states (the ladder ends at
simulated 2017-10, the 500/800 runs at simulated 2017-01).

### Settings (all runs)

| Setting | Value |
|---|---|
| Spark | `local[16]`, 48 shuffle partitions, Row interface (`transformWithState`), RocksDB state store with changelog checkpoints, memory cap 1 GB, zlib level 1 for the stored state |
| Driver heap | `SPARK_DRIVER_MEMORY=4g` |
| Memory settings of result 13 | two Spark jobs per batch (stateful step persisted to disk, then the staging write), chunked staging, `MALLOC_ARENA_MAX=2`, PostgreSQL `shared_buffers` 256MB and `max_wal_size` 4GB (as configured) |
| Checkpoint retention | `CTM_MIN_BATCHES_TO_RETAIN=3`, `CTM_MIN_DELTAS_FOR_SNAPSHOT=5` |
| New for this experiment | `CTM_PARQUET_READER_BATCH=256` (`spark.sql.parquet.columnarReaderBatchSize`): with the default 4,096 the first batch of a new checkpoint, which reads every patient's starting state, ran out of the 4 GB heap (`OutOfMemoryError: Java heap space` in the Parquet reader); the run that failed is in `data/processed/stream/exp5/failed/` |
| Query | trigger "0 seconds" (a batch starts as soon as the previous one ends), `maxOffsetsPerTrigger` 200,000, `minPartitions` 48, watermark delay 1 simulated second |
| Sink | parallel staging + one merge transaction per batch, `--judge-rows latest`, asynchronous judging without fact views (`--async-judge --no-facts-view`) |
| Producer | Windows host, `confluent_kafka`, idempotent, `acks=all`, `linger.ms` 20, LZ4, key = patient (murmur2) |
| Horizon | the `--tail-to` date for runs with an end tick, otherwise 2026-11-01 |

## 2. Method

**Fixed arrival rate.** `ctm.stream.replayer.RateSchedule` paces the producer by message count, not by simulated time:
message n is sent at `start + n / rate` (piecewise over the steps), still in global time order. `jobs/07_replay_to_kafka.py run --rate 1000:300,1500:300`
does the same from the command line.

**One run** (`scripts/exp5_ladder.py run`): create the topic with the chosen number of partitions; write one tick one second before the window
start (the first batch then loads every patient's starting state before any event arrives; 17-23 s); start the stream container and
`scripts/stream_mem_watch.py` (memory per process group, VM memory and swap, D: free space, virtual disk size, about every 15-20 s, with stop
rules: VM available memory under 1 GiB for 30 s, D: free under 102 GB = 95 GiB); wait for batch 0; send the schedule while recording
`(wall clock, messages sent)` about once a second; optionally send the remaining events up to `--tail-to`, wait until the stream has read
everything, send the end tick and wait until a batch with that watermark is committed; stop the stream with SIGTERM.

**Per-step numbers** (`ctm.stream.exp5`, `scripts/exp5_report.py`), over a measured window = [step start + 120 s warm-up, step end]:

| Number | Definition |
|---|---|
| Input rate | messages sent in the window / window length (producer timeline) |
| Processed rate | Kafka offsets consumed by the batches committed in the window / window length (end offsets from Spark's progress) |
| Backlog | messages in the topic minus the processed end offset; sampled right after every batch commit (the low point of the saw tooth). Start/end values in the tables are interpolated at the window edges and swing by up to one batch |
| Backlog slope | least-squares slope of the post-commit samples in the window |
| **Sustained** | backlog slope below 5% of the input rate, with at least 3 batches committed in the window; with fewer batches the step is "inconclusive" |
| Latency | for every event: commit time of its batch (Docker VM clock) minus its Kafka message timestamp (set by the producer on the host when the message is produced), minus the VM-host clock offset. The offset was measured before and after each run with `date` in a container bracketed by host time: between -6.5 and -0.8 ms, bracket uncertainty about 0.1 s. Quantiles come from per-batch histograms rounded to two significant digits (within 5%) |
| Batch time | Spark's `triggerExecution`; split into stateful step and staging (the stream's log) and merge (`sink_ms`) |

The definition of "sustained" was first written with a second condition, processed rate >= 95% of the input rate. In the ladder that
condition failed for 600 events/s (92%) while 1,000 events/s passed (108%): right after a rate change the batches are still growing towards
their new size (the processed rate lags) or a backlog left by the previous step is being worked off (it leads). The backlog slope does not
have this bias, so only it is used; the processed rate is still reported.

**Correctness** (`scripts/stream_compare.py`, chunked, under the 8 GB cap): an offline replay (`jobs/06_local_replay.py`, same R5
configuration, the 1,000-patient sample, seed 6893) up to the same end time (`--months 2016-11:2017-01` and `2016-11:2018-01`, i.e. up to
2017-02-01 and 2018-02-01), compared with the stream schema restricted to those 1,000 patients. In addition the two partition runs were
compared with each other on all patients in SQL (`compare_p1_p4_sql.txt`).

**Cloned population** (`scripts/exp5_clone_population.py`, `ctm.stream.loadgen`): **load-test data only, never used for any matching
result.** Every patient is repeated under a new id (`x<k>-` prefixed to `patient_id` and to every `event_id`; copy 0 keeps the original
ids), with the same events at the same times. Written one month at a time (peak 1.98 GB of host memory under the 6 GB cap, 34 s), all
history months and the replay months up to 2017-06: 29,603,064 history and 4,444,212 replay rows for 4 copies, 766 MB of Parquet.
The 2x population is the first two copies (`patients_x2.txt`). Its starting state was built with `init-state --no-initial-rows`
(state only, no reference tables or batch -1 rows: 245 s, 2.5 GB). The files were deleted after the runs.

## 3. Calibration

`exp5_cal`: 400,000 events written at once (a backlog), read in batches of the 200,000 cap: 97 s, 141 s and 104 s per batch
(stateful step + staging 78 / 123 / 89 s, merge 17 / 18 / 15 s), i.e. 1,400-2,100 events/s, first and least favourable batches. The
ladder rates were chosen around and above that (600 to 1,800), with 7-minute steps so that a window holds several batches of up to
about a minute.

## 4. Rate ladder (`exp5_l1`, 22,901 patients, 1 partition)

| Target rate (events/s) | 600 | 1,000 | 1,400 | 1,800 |
|---|---|---|---|---|
| Input rate in the window | 599.6 | 1,000.1 | 1,400.3 | 1,799.9 |
| Processed rate in the window | 553.9 | 1,076.9 | 1,146.9 | 1,333.3 |
| Batches committed in the window (300 s) | 11 | 6 | 3 | 2 |
| Batch time median / p95 (s) | 27.0 / 30.0 | 57.1 / 64.7 | 104.3 / 118.1 | 159.4 / 170.4 |
| Events per batch (median) | 15,956 | 55,877 | 107,927 | 199,953 (cap) |
| Patients touched per batch (median) | 1,366 | 3,423 | 5,760 | 8,181 |
| Stateful step / staging / merge, median (s) | 20.5 / 1.3 / 5.0 | 40.7 / 2.0 / 13.8 | 62.6 / 3.7 / 35.0 | 97.1 / 5.7 / 55.0 |
| Share of batch time: stateful / staging / merge | 75% / 5% / 19% | 72% / 4% / 24% | 63% / 4% / 32% | 61% / 4% / 35% |
| Latency p50 / p95 / max (s) | 39 / 53 / 58 | 83 / 110 / 120 | 130 / 200 / 220 | 250 / 320 / 330 |
| Backlog at window start -> end (messages) | 14,858 -> 28,552 | 81,201 -> 58,176 | 168,049 -> 244,066 | 294,707 -> 434,690 |
| Backlog slope (events/s; share of input) | 17.3 (2.9%) | 28.9 (2.9%) | 248.4 (17.7%) | 640.7 (35.6%) |
| Simulated time reached at the end of the step | 2016-12-25 | 2017-03-14 | 2017-06-10 | 2017-10-13 |
| Verdict | sustained | sustained | **not sustained** | inconclusive (2 batches), backlog growing |

- Rows dropped by the watermark, late bursts, duplicates: 0 in all 44 batches. After the schedule the remaining 72,261 events up to
  2018-02-01 were sent and the backlog (about 434,000) was worked off in batches of 200,000 (170 s each, merge 55-60 s); the run with its end tick
  ended 9 minutes after the schedule.
- Figure 1: `docs/figures/exp5_rate_ladder.png` (input and processed rate; latency p50/p95/max per step).

![rate ladder](../figures/exp5_rate_ladder.png)

## 5. Partitions and population size (500 then 800 events/s)

Same schedule, same starting state, no initial rows in the run's schema (so the merge works on smaller tables than in the ladder):

| Run | Rate | Batches in window | Batch time median (s) | Events per batch | Patients per batch | Latency p50 / p95 / max (s) | Backlog slope (events/s) | Verdict |
|---|---|---|---|---|---|---|---|---|
| 1x, 1 partition (`exp5_p1`) | 500 | 8 | 21.0 | 10,465 | 992 | 31 / 44 / 47 | 0.4 | sustained |
| 1x, 4 partitions (`exp5_p4`) | 500 | 19 | 9.8 | 4,936 | 514 | 14 / 19 / 22 | -1.7 | sustained |
| 2x cloned, 1 partition (`exp5_s2`) | 500 | 16 | 11.2 | 5,589 | 605 | 16 / 23 / 26 | 6.3 | sustained |
| 1x, 1 partition | 800 | 5 | 34.3 | 24,945 | 2,029 | 49 / 65 / 70 | 30.9 (3.9%) | sustained |
| 1x, 4 partitions | 800 | 6 | 27.2 | 21,268 | 1,756 | 40 / 57 / 63 | 53.6 (6.7%) | not sustained |
| 2x cloned, 1 partition | 800 | 4 | 45.7 | 32,053 | 2,752 | 65 / 94 / 100 | 91.5 (11.4%) | not sustained |

How to read this table:

- **800 events/s is at the edge** for all three runs. Each window is only 170 s with 4-6 batches; the 1-partition and 4-partition
  verdicts differ, but by 31 versus 54 events/s of backlog growth, which is within what one batch more or less makes. We do not read a
  throughput difference between 1 and 4 partitions into this.
- **At 500 events/s the batch size settled at different points** (21 s / 10,465 events for 1x-1-partition, 10-11 s / about 5,000 events
  for the other two). Figure 2 shows why that is possible: all batches of all runs lie on one curve, batch time about size^0.72, so
  several batch sizes are stable for the same rate and the run stays wherever its start put it. Which point it reaches depends on the
  first batches after the starting state, not on the partitions or the population.
- **Population**: per batch of the same size the 2x run is not slower (figure 2); it touches more patients per batch at 800 events/s
  (2,752 versus 2,029) and its state on disk is larger (below).

![batch cost](../figures/exp5_batch_cost.png)

Figure 2: every micro-batch with events, time against events applied, log-log (`docs/figures/exp5_batch_cost.png`).

**State size** (end of each run; RocksDB SST files and state memory from Spark's progress, checkpoint folder measured with `du`):

| | 1x ladder (2,087,745 events) | 1x, 1 partition (388,000 events) | 1x, 4 partitions | 2x cloned (366,498 events) |
|---|---|---|---|---|
| State rows (patients) | 22,901 | 22,901 | 22,901 | 45,802 |
| Starting state (Parquet) | 1.25 GB | (shared with the ladder) | (shared) | 2.51 GB |
| RocksDB SST files | 2.38 GB | 2.02 GB | 1.84 GB | 3.30 GB |
| State memory reported by Spark | 1.04 GB | 1.06 GB | 1.05 GB | 1.05 GB |
| Checkpoint folder | 12.2 GB | 6.5 GB | 6.1 GB | 9.8 GB |
| PostgreSQL schema | 8.4 GB (with 2.28 million initial pairs) | 1.9 GB | 1.9 GB | 2.3 GB |

**Correctness with 4 partitions.** Both partition runs, against the offline replay up to 2017-02-01 on the 1,000-patient sample:
status changes 121,222 / 121,222 identical (0 only on one side), final pair states 96,310 / 96,310, 0 different, for both 1 and 4 partitions.
(The `pair_status` table check and the candidate picture of that report are not valid here: these schemas hold no initial rows, and the
initial pairs were read from the ladder schema, which had already been advanced to 2018-02.) The two schemas against each other, all
patients: 600,538 status changes each, identical as multisets; events applied 388,000 each; 0 rows dropped by the watermark and 0 late
bursts in both. `pair_status`: 625,295 versus 625,442 rows; 178 rows exist only in the 4-partition schema (in a schema without initial
rows a pair gets a row only when its summary changes inside a batch, which depends on the batch boundaries), 194 rows differ in
`last_change_ts`, and 1 row (an ineligible pair) has `blocking` 24 in one and empty in the other. The empty count comes from the
sink, not from the matching: the only rows written with an empty `blocking` are those of a pair dropped at the patient's death
in a batch in which that pair had no status change of its own. If the pair was ruled out (here with 24 open items) in the same
batch as the death, the dropped row carries the count of that change; if the ruling out fell in an earlier batch, the dropped row
has no count and the upsert replaced the stored 24 with an empty value. Which of the two schemas had which value was not recorded,
and the schemas are deleted, so this row itself cannot be looked at again; the mechanism is reproduced in
`tests/stream/test_processor.py` on the synthetic test data. The merge now keeps the stored count when the new row has none
(`ctm.store.staging`, `ctm.store.sink`); the runs of this result were made before that change. Status changes and final states
were never affected, and the `pair_status` check of `scripts/stream_compare.py` accepts an empty count, which is why the
1,000-patient checks did not show it.

## 6. Memory and disk

| | Ladder | 1x, 1 partition | 1x, 4 partitions | 2x cloned |
|---|---|---|---|---|
| Spark container peak (docker stats) | 10.0 GiB | 10.6 GiB | 10.3 GiB | 11.0 GiB |
| VM available memory, minimum | 4,143 MiB | 3,898 MiB | 4,140 MiB | 3,701 MiB |
| VM swap used, maximum | 2,630 MiB | 1,660 MiB | 1,742 MiB | 2,049 MiB |
| JVM PSS max / Python workers PSS max | 5,256 / 5,403 MiB | 5,319 / 5,371 MiB | 4,771 / 5,382 MiB | 5,349 / 5,315 MiB |
| Host (Windows) available memory, minimum | 58 MiB | 3,713 MiB | 4,075 MiB | 2,620 MiB |

- **Init-state of the full population.** The first attempt was stopped by the memory watch (VM available 728 MiB for more than 30 s, swap
  4,095 MiB): the driver process held 6.2 GB while writing the 8.2 million initial rows to PostgreSQL, because
  `write_initial_rows` materialised every Parquet batch first. It now streams them with one batch of look-ahead; the second attempt
  took 389 s (state 187 s), the driver at most 3.9 GB, but the VM's available memory still touched 414 MiB in one sample (swap 2.5 GB)
  while the 17 Python workers of the build were still alive. The 2x state-only init-state stayed above 4.0 GiB.
- **Host memory** during the ladder had a median of 1.65 GiB available and touched 58 MiB once (18:32); other programs were running on
  the laptop, and this was not attributed.
- **Disk.** D: free 119.35 GiB before the experiment, 95.82 GiB after the 2x run (the 95 GiB limit of this experiment), 95.39 GiB at the end
  after every exp5 checkpoint, topic, schema and the cloned files were deleted. Docker's virtual disk file grew 119.40 -> 143.34 GiB
  (+23.9 GiB) and does not shrink when space inside it is freed. It grew during the ladder (+14.1 GiB) and the 2x run (+9.8 GiB),
  not during the two partition runs, whose writes went into space freed inside it. The rest of the D: changes came from other programs.
  The 4x run (starting state about 5 GB, checkpoint estimated at about 20 GB from the 1x and 2x runs) and the 8-partition run (about 6 GB of
  checkpoint) would have had no margin left, so both were cut.

## 7. What was not measured or not verified

- **The 4x population (91,604 patients) and 8 partitions**: not run (disk, section 6). The 2x numbers rest on one run of 2 steps.
- **Rates between 1,000 and 1,400 events/s** were not tried; the highest sustained rate is "at least 1,000, below 1,400" for this batch cap.
- **Other batch caps.** With a cap above 200,000 the curve of figure 2 suggests a higher ceiling at a higher latency (and larger memory
  and checkpoint per batch); not measured. The calibration batches (first batches after the starting state) are not part of the curve fit
  beyond what figure 2 shows.
- **State growth.** The ladder runs through simulated time, so its later steps also have larger patient states and larger PostgreSQL
  tables than the earlier ones; the effect of rate and of state size is not separated. All runs covered at most the first 15 simulated
  months (to 2018-02); results 13 shows batches getting slower later in the window.
- **Short windows.** Each window holds 2-19 batches; the 800 events/s verdicts are borderline and could change with longer steps.
- **Path dependence** of the batch size at a fixed rate (section 5) was observed, not explained in detail.
- **The one `pair_status.blocking` difference** between the 1- and 4-partition schemas (section 5): the cause in the sink (a pair
  dropped at death in a later batch than its last status change was written with an empty count) is found in the code and
  reproduced in a unit test, and the merge is fixed; the row itself could not be inspected (schemas deleted), and no run was
  repeated with the fix. Status changes and final states from the change log are identical.
- **Partitions under catch-up**: with 4 partitions only reading near the head was tested; reading a backlog with several partitions
  (the case of result 05) was not repeated.
- **The latency clock**: Kafka timestamps come from the Windows host, commit times from the Docker VM; the measured offset (under 10 ms)
  was subtracted, with a bracket uncertainty of about 0.1 s.
- **One laptop**: Kafka, Spark, PostgreSQL, the producer and the memory watch share 24 cores, 31.4 GB and one disk; nothing here says how a
  cluster would behave.

## 8. Commands to rerun

All from the repository root in PowerShell, with Kafka and PostgreSQL running. Every name must start with `exp5` (run, schema) or
`patient-events-exp5` (topic); the driver refuses others.

```powershell
# cloned LOAD-TEST population (never used for results)
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp5_clone_population.py --copies 4 --replay-last-month 2017-06 --out data\processed\stream\exp5\clones_x4

# starting states
.venv\Scripts\python.exe scripts\exp5_ladder.py init --name exp5_l1 --schema exp5_l1
.venv\Scripts\python.exe scripts\exp5_ladder.py init --name exp5_s2 --schema exp5_s2 --no-initial-rows --events data/processed/stream/exp5/clones_x4/events --patients data/processed/stream/exp5/clones_x4/patients --patients-file data/processed/stream/exp5/clones_x4/patients_x2.txt

# runs (one Spark job at a time)
.venv\Scripts\python.exe scripts\exp5_ladder.py run --name exp5_cal --schema exp5_cal --topic patient-events-exp5-cal --init-from exp5_l1 --schedule 100000:4,1000:240
.venv\Scripts\python.exe scripts\exp5_ladder.py run --name exp5_l1 --schema exp5_l1 --topic patient-events-exp5-l1 --schedule 600:420,1000:420,1400:420,1800:420 --tail-to 2018-02-01
.venv\Scripts\python.exe scripts\exp5_ladder.py run --name exp5_p1 --schema exp5_p1 --topic patient-events-exp5-p1 --partitions 1 --init-from exp5_l1 --reset-schema --schedule 500:300,800:290 --tail-to 2017-02-01
.venv\Scripts\python.exe scripts\exp5_ladder.py run --name exp5_p4 --schema exp5_p4 --topic patient-events-exp5-p4 --partitions 4 --init-from exp5_l1 --reset-schema --schedule 500:300,800:290 --tail-to 2017-02-01
.venv\Scripts\python.exe scripts\exp5_ladder.py run --name exp5_s2 --schema exp5_s2 --topic patient-events-exp5-s2 --events data/processed/stream/exp5/clones_x4/events --patients-file data/processed/stream/exp5/clones_x4/patients_x2.txt --schedule 500:300,800:290

# tables and figures
.venv\Scripts\python.exe scripts\exp5_report.py --runs exp5_l1 exp5_p1 exp5_p4 exp5_s2 --warmup-s 120 --figures --ladder exp5_l1 --scale exp5_l1 exp5_p1 exp5_p4 exp5_s2

# offline references (1,000-patient sample) and comparisons
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 8 -- .venv\Scripts\python.exe jobs\06_local_replay.py --rules full_a_conv3 --sample 1000 --seed 6893 --gate now --cascade --months 2016-11:2018-01 --workers 2 --consistency-fraction 0 --run-name exp5_R5_1000p_to_2018-02 --out-root data\processed\stream\exp5\offline
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 8 -- .venv\Scripts\python.exe scripts\stream_compare.py --schema exp5_l1 --reference data\processed\stream\exp5\offline\exp5_R5_1000p_to_2018-02 --patients-file data\processed\stream\exp5\patients_sample1000.txt
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 8 -- .venv\Scripts\python.exe scripts\stream_compare.py --schema exp5_p4 --init-schema exp5_l1 --reference data\processed\stream\exp5\offline\exp5_R5_1000p_to_2017-02 --patients-file data\processed\stream\exp5\patients_sample1000.txt

# clean up a run
.venv\Scripts\python.exe scripts\exp5_ladder.py clean --name exp5_l1 --schema exp5_l1 --topic patient-events-exp5-l1
```

(With `--workers 6` the offline replay of the full rule set passed the 8 GB cap; 2 workers took 49 s and 164 s.)

## 9. Files

| Path | Content |
|---|---|
| `src/ctm/stream/replayer.py` | `RateSchedule` (fixed arrival rate, rate ladder), progress callback |
| `src/ctm/stream/loadgen.py`, `scripts/exp5_clone_population.py` | Cloned load-test population |
| `src/ctm/stream/exp5.py` | Per-step analysis (windows, backlog slope, latency histograms, verdict) |
| `scripts/exp5_ladder.py`, `scripts/exp5_report.py` | Run driver (init, run, clean); tables and figures |
| `jobs/07_replay_to_kafka.py` | `--rate`, `--patients-file` |
| `jobs/08_stream_match.py`, `src/ctm/stream/spark_job.py` | `init-state --events/--patients/--patients-file/--no-initial-rows`, `run --init-from`; streamed initial-row write; `CTM_PARQUET_READER_BATCH` |
| `tests/stream/test_exp5.py` | Unit tests (rate schedule, pacing, resume, clones, analysis) |
| `docs/figures/exp5_rate_ladder.png`, `exp5_batch_cost.png`, `captions_exp5.txt` | Figures 1 and 2, captions |
| `src/ctm/store/staging.py`, `src/ctm/store/sink.py`, `tests/stream/test_processor.py` | Merge keeps the stored `blocking` when a pair row has none (section 5), and its test |
