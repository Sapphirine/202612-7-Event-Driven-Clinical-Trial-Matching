# Streaming matching: Kafka → Spark Structured Streaming → PostgreSQL (result 05)

Written 2026-11-24 to 25. Code: `src/ctm/stream/`, `src/ctm/store/`; jobs `jobs/07_replay_to_kafka.py` (replayer),
`jobs/08_stream_match.py` (stream processing); scripts `scripts/stream_*.py`; tests `tests/stream/`.
Result files are in `data/processed/stream/`. The matching logic itself is unchanged; it uses layer 1's `patient_step` (`src/ctm/replay/step.py`).

## 1. Conclusions first

- A complete streaming system is built: the replayer sends patient events into Kafka in time order; Spark Structured Streaming groups by patient and uses a stateful operator
  (`transformWithState`, event-time timers) to call layer 1's `patient_step` on each batch; results are written into PostgreSQL.
- **Acceptance: the streaming results are exactly the same as the offline replay.** 1,000 patients, 800,000 events: 28,127 status changes identical one by one, the final status of 7,705 pairs identical,
  and all counts (criterion evaluations, LLM requests (158,909), timers, etc.) identical. Two interruptions midway (exit at the moment when the database has committed but Spark has not recorded it; `docker kill`);
  after restart the results were still exactly the same. All 22,901 patients and 19.19 million events were also compared once: 687,859 status changes, 186,367 pairs, 3,726,197 LLM requests, all identical.
- Key design: Kafka uses only **1 partition** (Spark's watermark is global; with several partitions catching up, months of events are dropped as late; measured, this would need a delay of 93–1,237 days);
  the starting state is computed with a batch job (all patients in 38 seconds) and then loaded into the stream; when a same-second batch is split, it is buffered first and computed once complete; timers affect only "when it is written out",
  not the results.
- Performance (all patients, fastest mode, 16 cores): 19.19 million events in 648 seconds, **about 29,600 events per second** (Kafka → Spark → PostgreSQL); 200,000 events per batch, median 6.6 seconds; container memory peak 11.3 GiB, which fits in Docker's 15.3 GiB.
- Bottleneck: for each patient, every batch reads the whole state (JSON) from the state store and writes it back, and the larger the state, the slower; in the offline replay the state stays in memory all the time, so it is 3.3 times faster.
- Demo speed (one simulated month ≈ 10 seconds, all patients, 3 simulated years): about 1.2 seconds per batch, **from an event written into Kafka to its result in the database: median 1.8 seconds, 95th percentile 2.9 seconds, max 3.9 seconds**.
- LLM: every request writes one row in `judge_requests` (with a hash of the facts it depends on); the judgment is still "unknown". What the core needs for asynchronous answers is listed in Section 7.

## 2. Overall structure

```
 Event Parquet (sorted by time)
      │  07 replayer: reads in time order, one event = one message, key = patient
      ▼
 Kafka  patient-events (1 partition)          trial-updates (4 partitions, created, no reader yet)
      │
      ▼
 Spark Structured Streaming (08 run)
   read Kafka → parse JSON → watermark → group by patient
   → transformWithState (state API v2): one state per patient (JSON) + one event-time timer
        ↑ initial state loaded in the first batch (08 init-state: history + first computation on 2016-11-01, batch job)
   → foreachBatch → PostgreSQL (schema "stream")
        pair_status (current status of each pair)  status_changes (every change)
        judge_requests (every LLM request)  batch_metrics (metrics of each micro-batch)
```

## 3. Design decisions and reasons

### 3.1 Overview

| Question | Decision | One-line reason |
|---|---|---|
| Message | One event = one JSON message, key = patient; fields same as `events_sample.jsonl`, plus one `burst_n` | Events of one patient stay in one partition, in time order; `burst_n` lets the stream know whether a same-second batch is complete |
| Number of partitions | `patient-events` **1 partition** | Spark's watermark is global; with several partitions, rate-limited reads drift apart in time, and months of events are dropped as "late" (3.2) |
| Starting state | A batch job first computes each patient's initial state and loads it into the stream as `initialState` | All patients in 38 seconds; sending the 7.4 million history events through the stream as well would take several more minutes, and the semantics differ (3.4) |
| Stateful operator | State API v2: default `transformWithState` (Row interface); `--api pandas` uses `transformWithStateInPandas`; event-time mode | Stable in 4.2.1 (needs `protobuf` installed); has event-time timers and initial state, which match `next_wakeup` exactly; the Row interface does not build a pandas table per patient, so it is a bit faster (Section 5) |
| State | One `ValueState` per patient: JSON state, timer time, the incomplete batch, a summary fingerprint of each pair | Maps one to one onto layer 1's pure function |
| Timer | One event-time timer per patient, set at `next_wakeup`; when it fires, the patient is advanced to the watermark | The engine fires timers one by one at their exact times, so "when to advance" only affects latency, not results (3.6) |
| Watermark delay | 1 second | The single partition is already in time order; but Spark treats "event time ≤ previous batch's watermark" as late (equal counts too), so with delay 0 the second half of a same-second batch may be dropped (3.7) |
| State store | RocksDB (changelog checkpoints, memory cap 1 GB); the JSON in the state is compressed with zlib level 1 | Runs even when the state is larger than memory; fast restart; after compression each batch moves fewer bytes, so it is faster overall (5.2) |
| Checkpoint | `/scratch/ctm_stream/<run name>/checkpoint` (Docker volume) | Much faster than the Windows disk |
| Batch size | By default at most 200,000 messages (`maxOffsetsPerTrigger`) | Batches are capped, so catching up after a restart does not swallow the whole topic at once |
| Database write | `foreachBatch`, one transaction per batch: first delete what this batch wrote before, then write; each pair's status uses upsert | When Spark reruns the same batch, the result is unchanged (idempotent) |
| Data for the patient page | Store each pair's summary of "why it is ruled out / which items are left"; do not store the JSON state | More than 10 times smaller, and the web page does not need to carry an engine (3.9) |
| LLM | Every request writes one row in `judge_requests`; the judgment is still "unknown" | Consistent with the offline replay; the next stage reads this table directly (Section 7) |

### 3.2 Number of partitions: why only one

Spark's event-time watermark = the **maximum** event time seen in earlier batches − delay, computed over all partitions together (Flink takes the minimum over partitions; Spark does not).
Rows earlier than the watermark are dropped directly by Spark.

When the topic already holds many messages (catching up, restart after downtime), each batch takes only part (`maxOffsetsPerTrigger`), and Spark allocates it in proportion to
"how many messages each partition still has". So each partition reads **the same proportion of messages**, not **the same time span**. Patients are hashed to partitions, and the events of each partition are distributed differently in time
(for example a partition with many dialysis patients), so the read positions drift apart in time. However far they drift, that is how large a watermark delay is needed to lose no data
(`scripts/stream_skew.py`, simulated with Spark's allocation method):

| Number of partitions | 1,000 patients: delay needed | All 22,901 patients: delay needed |
|---|---|---|
| 1 | 0 days | 0 days |
| 4 | 177–182 days | 93–94 days |
| 16 | 616 days | 173 days |
| 32 | 952–1,237 days | 219–221 days |

(With 20,000 or 200,000 messages per batch, the two results are close.) Dropping one row already makes the result differ from offline; and with a delay of half a year, changes caused by time (timers) would be written out only half a year later.
So 1 partition was chosen:

- One partition is one log fully sorted by time; the watermark is exact, the delay needs only 1 second (see 3.7), and no way of cutting batches loses or reorders anything.
- Parallelism does not rely on Kafka partitions: Spark splits the offset range of this one partition into several read tasks (`minPartitions`), and each patient's computation runs in parallel in the stateful operator's
  shuffle partitions.
- One partition is enough: the replayer writes about 130,000 messages per second from Windows (19.19 million in 148 seconds), much faster than the stream processing.
- The key is still the patient. If several partitions are needed later, each patient's own order is not disturbed; but either the stream must always read close to the newest position (no rate limit, very little drift), or switch to a system that computes the watermark per partition.

`trial-updates` was created with 4 partitions (key = trial ID); the message format is in `src/ctm/stream/topics.py`; nobody reads it yet.

### 3.3 Replayer (`jobs/07_replay_to_kafka.py`)

- Reads the event Parquet month by month (the files are already sorted by `ts, patient_id, event_id`); one event = one message.
- Speed: `--speed S` means S seconds of simulated time per wall-clock second (events of the same second are sent together once the wall clock gets there); `--fast` does not wait. Set at startup.
- `--sample N --seed 6893`: samples with the same function as `jobs/06_local_replay.py` (stratified by cohort), so the offline reference matches. `--from/--to`: replay only a time range.
- Resume: after each flush, the position (month, row within the month, messages sent) is written to the `--state` file. Running the same command again continues from there.
  Messages sent after the last flush may be sent again; the stream deduplicates by `event_id` and drops ones already used. The producer has idempotence on (Kafka retries do not duplicate).
  The position file records a fingerprint of the sample and time range; if the parameters change, it refuses to resume.
- tick: `{"kind": "tick", "ts": X}`, sent to every partition, with a flush before sending; it means "all events before X are already in the topic".
  After the replay ends and the stream has caught up, a tick at 2026-11-01T00:00:01Z is sent; the watermark passes the end of the window and all remaining timers fire.

### 3.4 Starting state: computed by a batch job, then loaded

Two approaches:

| | A: the history also goes through the stream | B: a batch job computes the initial state (adopted) |
|---|---|---|
| Approach | The 7.4 million events before 2016-11-01 are also sent into Kafka; the stream first only records events into the patient state, and does the first computation at 2016-11-01 | `08 init-state`: Spark reads the history Parquet, groups by patient, and calls `new_patient` for each (the same as the offline replay's initial load), giving the initial JSON state |
| Time (all patients) | Sending messages about 60 seconds (measured), plus stream reading, shuffle and state storage (estimate 2–4 minutes: 7.4 million events at the full-run measured 30,000–56,000 per second; just reading Kafka + parsing takes about 4 seconds, the main cost is still per-patient per-batch state reads and writes) | **38 seconds** (16 cores, including reading Parquet; the whole command with database writes 48 seconds); initial state after compression averages 13 KB, 307 MB in total |
| Semantics | The stream needs an extra "record facts only, do not compute" mode, plus a "start now" signal; otherwise the candidate gate (the disease/age/sex check that decides which pairs are tracked) would already let many pairs in during the history, and the result would differ from offline | Same function as the offline replay's initial load; in acceptance the initial 4,519 status changes and 7,707 LLM requests all match |
| Restart | Same | The initial state is used only once, when the checkpoint is new |

So B was chosen. The initial status changes, LLM requests and each pair's summary are also written into the database by `init-state` (`batch_id = -1`).

### 3.5 Stateful operator

Uses PySpark 4.2.1's state API v2 in event-time mode. After trying it, it turned out to be stable in 4.2.1; only the image lacked
`protobuf` (the Python side and the JVM side communicate with protobuf; it was added to the image this time). So there was no fallback to the old `applyInPandasWithState`
(that one only has "timeouts", one per key, which cannot be set precisely by event time, and it has no initial state).
The same processing logic has two bindings (`src/ctm/stream/spark_procs.py`): `transformWithStateInPandas` (input and output per key are pandas tables) and
`transformWithState` (Row interface, available since 4.1). A patient has only a few rows per batch, so building a pandas table each time is not worth it, and the Row interface is the default (comparison in Section 5);
the acceptance results of both bindings are exactly the same.

For each patient (key):

- `handleInitialState`: in the first batch, load the initial state and register the timer.
- `handleInputRows`: this patient's new events in this batch → `KeyProcessor.on_input`.
- `handleExpiredTimer`: the watermark has passed this patient's timer → `KeyProcessor.on_timer`.

`KeyProcessor` (`src/ctm/stream/processor.py`) does not depend on Spark: within one call for a patient, the JSON state is parsed only once, each batch in time order goes through
the same steps as `patient_step` (`PatientSession`, the same functions in the same order as `patient_step`), and the state is exported once at the end.
Tests prove: this gives exactly the same JSON state and output as calling `patient_step` separately for each batch; `--step-mode pure` calls `patient_step` directly for each batch.

The rule context (dependency index, candidate gate) is built only once per Python process (cached in the module by configuration), and Spark reuses Python processes.

### 3.6 Time, watermark and timers

- The offline replay has only one global clock. For each incoming batch, the engine first fires the due timers one by one at their exact times, then processes the batch.
- In the stream, each patient has their own clock. The watermark is "the maximum event time the stream has read − 1 second".
  - Patient has new events: the engine likewise first fires timers due before this moment, then processes the events, exactly as offline.
  - Patient has no new events: Spark's timer wakes the patient when the watermark passes `next_wakeup` and advances the patient to the watermark; timers due in between fire one by one at their exact times.
- So the simulated time recorded for status changes is the same as offline; what differs is only **the moment it is written out**: a change caused only by time is written out only when the stream reads a later event,
  at most one micro-batch later. In fastest mode a batch is about 200,000 events (about 38 simulated days); at demo speed a batch is about 1 second.
- A patient is never advanced past the end of the window (`--horizon`, default 2026-11-01), consistent with the offline replay stopping at the end of the window.
- The event time of the end tick counts as `ts + delay`, so the watermark goes exactly to the tick's time. The condition that filters out ticks deliberately refers to `event_time`:
  otherwise Spark pushes the filter before the watermark, and the tick has no effect (measured; we hit this).

### 3.7 Order, split same-second batches, late data, duplicates

- **Within one patient**: one partition, and the producer sends in time order, so events arrive in time order. Within a batch, one patient's events are sorted again by `(ts, event_id)` and grouped by second.
- **A same-second batch split by a micro-batch boundary**: each message carries `burst_n`. The incomplete batch is first stored in the state (`pend`) and processed together once the rest arrives.
  Messages without `burst_n`: wait until this patient gets a later event, or the watermark passes this second. An incomplete batch gets a timer at "this second + 1 second".
  So a batch is always handed to the engine complete, exactly like the offline "per batch". In acceptance, with 20,000 messages per batch, batches were split many times.
- **Duplicates**: if the `event_id` is already in the patient state, or appears twice in the same batch, it is dropped (counter `duplicates`).
- **Late data**: Spark treats rows with "event time ≤ previous batch's watermark" as late and drops them directly (`numRowsDroppedByWatermark`). Note that it is "≤":
  the demo-speed run actually hit this: the tick sent at the start was in the same second as the first batch of events (2016-11-01T00:00:00), the watermark equalled this second,
  and the first event of this second was dropped as late (1 row). Fix: a tick means "events of this second and earlier have all been written", so it must be sent one second before the first event
  (the script has been changed). The same rule also means: with delay 0, if a same-second batch is split across two micro-batches and a no-data micro-batch happens to run in between
  (possible at demo speed), the second half is also dropped. So the default delay is set to 1 second (the test `test_split_burst_after_no_data_batch_needs_one_second_delay`
  reproduces this case in the simulator). The only cost of 1 second is that changes caused by time are written out 1 simulated second later.
  A batch earlier than the patient's clock but not dropped is processed anyway (the engine computes it at the current clock), counter `late_bursts`. With one partition and sending in time order both should be 0;
  in acceptance, the full run and the (fixed) demo run they are 0. If there are other producers later, `--delay` can be raised to tolerate out-of-order data.
- **Events after a patient's death**: not processed, as offline; counter `events_after_death`.

### 3.8 State store, checkpoints, restart

- RocksDB state store, changelog checkpoints. The JSON stored in the state is first compressed with zlib level 1 (`--compress 1`, default): RocksDB compresses too,
  but fewer bytes move between Python and the JVM and in RocksDB writes, so it is clearly faster later when the state grows (5.2).
- State size: JSON state median 48 KB, max 1.3 MB (layer 1 numbers). All patients: 22,901 rows in total, JSON totals 931 MB at the start (307 MB after zlib), RocksDB files 1.43 GB at the end of the replay.
- Checkpoints go in `/scratch/ctm_stream/<run name>/checkpoint`. Restart: run the same command. Spark restores the state from the checkpoint and reruns the uncommitted batch;
  the initial state is used only in the first batch of a new checkpoint.
- The number of shuffle partitions (partitions of the stateful operator) is fixed when the checkpoint is first created and cannot be changed later; to change it, use a new checkpoint (start again from the initial state).

### 3.9 Database writes and tables

`src/ctm/store/schema.sql`, created with `python -m ctm.store.apply` (can be run repeatedly; `--reset` drops and recreates), default schema `stream`:

| Table | Content | How it is written |
|---|---|---|
| `pair_status` | Current status of each pair: status, items left, pending, pending details by kind (text waiting for the LLM / can only be confirmed by a human / not in the data / rule does not know / part the rule cannot decide / cannot tell inclusion from exclusion), **criteria that rule it out (with evidence)**, **criteria still left** | Written only when the summary changes; upsert; an old batch cannot overwrite a newer one |
| `status_changes` | Every change of status or "items left": time, from what to what, trigger, criteria that changed, event that caused the change | Append only; primary key (batch_id, patient, source, sequence) |
| `judge_requests` | Every LLM request: patient, trial, criterion, simulated time, reason, hash of the facts it depends on | Append only |
| `batch_metrics` | Each micro-batch: input, number of batches, number of criterion evaluations by kind, number of requests, status changes, timers, state rows, time of each stage, latency p50/p95/max and histogram, number of reruns | upsert; Spark's progress (including state rows and rows dropped by the watermark) is filled in by a listener |
| `criteria`, `trials`, `patients` | Reference data (criterion text, trials, patients), written by `init-state` | upsert |

**Idempotence**: all writes of one batch are in one transaction; first delete the rows this batch wrote before (`DELETE ... WHERE batch_id = X`), then `COPY` them in.
When Spark reruns the same batch, the input and state version are the same, so the rows written are also the same. In acceptance the job was deliberately made to exit at "database committed, Spark has not yet recorded this batch";
the rerun batch replaced the 3,860 rows written the first time, and the final result was unchanged.

**What to store for the patient page**: store each pair's summary, not the JSON state.

| | Per-pair summary (adopted) | Store the JSON state, compute when the page opens |
|---|---|---|
| Size | 1,000 patients, 7,693 pairs, 16 MB (with indexes); all patients about 0.3 GB (111,281 pairs at the start, 106 MB; 150,553 pairs written during the replay, 204 MB, including indexes and old rows left by updates) | State of all patients 312 MB compressed, about 1–2 GB uncompressed; each batch must rewrite the few thousand patients it touches (tens to hundreds of MB per batch) |
| What the web page must do | Query one table | The web backend would also need the rules and engine, and the same rule version as the stream |
| Drawback | Criterion evidence is stored only for the criteria that rule the pair out (first 3 pieces of evidence) | — |

### 3.10 Per-batch metrics

`batch_metrics` has one row per batch: wall-clock start/commit time, input rows, events, number of batches, number of keys, timer calls, criterion evaluations by kind, LLM requests, status changes,
timers fired, late, duplicates, events of incomplete batches, state rows, rows dropped by the watermark, maximum simulated time, watermark,
`collect_ms` (Kafka read + parse + shuffle + the stateful step, i.e. Spark's computation for this batch), `sink_ms` (database write),
`python_step_ms` (sum of time spent on patient computation in all Python processes), end-to-end latency (Kafka message timestamp → database commit) p50/p95/max and histogram,
`counters` (all counters), `progress` (Spark's progress JSON), `attempts` / `replaced_rows` (how many times this batch was rerun, how many rows were replaced).

## 4. Acceptance: 1,000 patients, streaming = offline

**Method** (`scripts/stream_acceptance.py`, one command):

1. Offline reference: the R4 configuration of `jobs/06_local_replay.py` (rules pilot_v2, candidate gate `now`, cascade, no tracking after death), the same 1,000 patients
   (seed 6893, stratified by cohort), with a status-change table: `data/processed/replay/R4_pilot_v2_1000p_stream_ref/`.
   Its numbers are exactly the same as the original `R4_pilot_v2_1000p_cascade`.
2. Clear: database schema `stream`, Kafka topics, checkpoints, initial state.
3. The replayer sends the 800,079 events of the 1,000 patients into Kafka, stops once at 400,000, then resumes with the same command (no duplicates, nothing missing).
4. `init-state`: initial state of the 1,000 patients (about 30 seconds, including container startup).
5. Stream processing, at most 20,000 messages per batch (44 batches in total, many same-second batches split). **Two interruptions midway**:
   - After the database commit of batch 8 and before Spark recorded the batch as done, the process exited immediately (simulating a crash at the worst moment). After restart Spark reran batch 8;
     the database write first deleted the 3,860 rows from the previous write and then wrote, `batch_metrics.attempts = 2`;
   - Around batch 22, `docker kill` (SIGKILL), restart from the checkpoint.
6. Send the end tick and run once more: the watermark passes 2026-11-01 and the remaining timers fire.
7. Compare (`scripts/stream_compare.py`).

**Result: exactly the same.** The whole command took 127 seconds (replay 9 seconds, initial state 28 seconds, stream processing with two restarts 73 seconds). This acceptance was run 5 times in total,
with different code (pandas interface / Row interface, state compressed or not, watermark delay 0 or 1 second); each time the status changes and counts were exactly the same; the table below is the last run (current code).
Before the last run one more thing was fixed: when a patient had a new pair come in and then died within the same micro-batch, that pair had no row in `pair_status` (12 pairs among 1,000 patients, all from the same patient);
the status-change table and counts were not affected. The compare script now also checks that every pair in `pair_status` and the status-change table matches.
Reports are in `data/processed/stream/acceptance/acc.json` and `acc_compare.json`.

| Compared item | Offline | Streaming | Different |
|---|---|---|---|
| Status changes (compared one by one: patient, trial, simulated time, from/to status, from/to items left, trigger, criteria that changed, event that caused it) | 28,127 | 28,127 | **0** |
| Final status and items left of each pair | 7,705 pairs | 7,705 pairs | **0** |
| Criterion evaluations during replay: rule / text / unobservable / human | 333,313 / 146,970 / 2,739 / 2,268 | Same as left | **0** |
| LLM requests (initial + newly entered + replay) | 11,939 + 146,970 = 158,909 | `judge_requests` 158,909 rows | **0** |
| Criterion evaluations caused by timers / timers fired by the engine | 9,625 / 5,318 | Same as left | **0** |
| All engine counters (events, criterion evaluations, by trigger, status updates, saved by the cascade, re-asks, pairs deleted on death...) | — | — | **0** |
| All candidate-list statistics (three statuses, 0/1/2/3+ items left, pending items by kind, only one item left...) | — | — | **0** |
| Every pair in `pair_status` (compared with the final status in the status-change table) | 7,705 pairs | 7,705 rows | **0** |
| Rows dropped by the watermark / late batches / duplicates | — | 0 / 0 / 0 | — |

Notes:

- The engine's `events_received` is 800,079 offline, and the streaming engine sees 799,907: the 172 missing are events after the patient's death; the offline engine receives them and drops them,
  while `patient_step` drops them before handing them to the engine. Both sides count these 172 (`events_after_death`), and the totals are the same.
- The `to_confirm` column of the status-change table differs in 405 rows, all explained: offline reads this value **at the end** of an engine call, streaming reads it **at the moment of the change**;
  the two differ when a pair changes twice on the same day, or when the patient dies (when offline reads it the pair has already been deleted and the value is empty). This column is not in the one-by-one comparison above;
  it does not affect the status, items left, or each pair's final value (`to_confirm` in `pair_status` matches the final offline value).
- The column "criteria that changed": for the same patient in the same second, when the same criterion is first changed by a timer and then by an event, the offline list contains this criterion twice
  (1,582 rows in the full run, 56 rows for 1,000 patients). The offline engine is shared by all patients: if in that second an event of **another patient** was processed first, the timer fires in the other patient's call,
  and this criterion appears only once. So the duplicates in this column depend on how patients are grouped; they are not a result. Streaming now writes it only once, and the comparison removes duplicates on both sides.
  Without removing duplicates, 1,000 patients have 0 differences; the full run has only 1 difference (2 rows), for the reason above.

**All patients were also compared** (both full runs in Section 5 were compared, 22,901 patients, 19.19 million events): status changes 687,859 = 687,859 (0 differences after removing duplicate criteria),
final status of each pair: 186,367 pairs, 0 differences; counts and candidate-list statistics 0 differences; LLM requests 178,235 + 3,547,962 = **3,726,197**,
the same as layer 1's R4 numbers.

## 5. Performance: all 22,901 patients

### 5.1 Full run, fastest mode

Method (`scripts/stream_perf.py`): first write all 19.19 million replay events into Kafka (replayer 148 seconds, 129,000 per second),
then build the initial state of all patients (38 seconds), then the stream reads the whole topic (`local[16]`, 24 shuffle partitions, at most 200,000 per batch, 96 batches in total),
and finally send the end tick. In the table below, "Current" is the current code (Row interface); "First version" is the first full run with the same settings (pandas interface, one extra
`exists` state call per patient, checkpoints keep 100 batches), used to show how much these changes are worth. The results of the two runs (status changes, counts) are exactly the same.

| | First version | Current |
|---|---|---|
| Total time (96 batches, from start of first batch to commit of last batch) | 796 seconds | **648 seconds** |
| Events per second (Kafka → Spark → PostgreSQL) | 24,103 | **29,617** |
| Batch time median / 95th percentile / max | 8.2 / 10.3 / 13.5 seconds | 6.6 / 9.3 / 12.3 seconds |
| Average of first 10 / last 10 batches of the replay | — | 4.7 / 9.0 seconds |
| First batch (also loads the initial state of 22,901 patients) | 13.5 seconds | 12.3 seconds |
| Dropped by watermark / late / duplicates | 0 / 0 / 0 | 0 / 0 / 0 |
| Container memory peak / average | 11.3 / 9.5 GiB | 11.3 / 9.3 GiB |
| Average CPU (cores used out of 16) | 10.8 | 10.3 |
| Checkpoint directory | 35 GB | 9.3 GB |
| Latency (Kafka write → database commit) median / 95th percentile / max | 8.0 / 13.7 / 14.3 minutes | 12.0 / 16.5 / 16.7 minutes |

About latency: here the topic was filled first and then read, and the message timestamp is the write time, so this "latency" is almost all queueing (all messages were already in the topic before the stream started);
it only says "how long it takes to catch up 10 years". For how fast a new message becomes visible, see the demo speed in Section 6.
Also tried: no compression of the JSON in the state ("second version", stopped after only 49 batches): batches 1–10 were as fast as now (4.8 vs 4.7 seconds),
but once the state grew, state reads and writes became much slower: batches 38–48 averaged 9.0 seconds per batch, versus 6.5 seconds now (per-batch details in `data/processed/stream/perf/full_v2_partial_nozlib.json`), so zlib level 1 compression is kept.

The full results were also compared one by one with offline R4 and are exactly the same (see the end of Section 4). These two full runs and the run in Section 5.3 still used watermark delay 0 (only later changed to the default of 1 second, see 3.7);
the topic was filled first, so no no-data micro-batches occur in between, no rows were lost (rows dropped by the watermark = 0), and 1 second has no effect on throughput.

### 5.2 Where the time goes

Wall-clock time of a batch ≈ "Spark computes this batch" (`collect_ms`: read Kafka, parse, shuffle, the stateful step, return results to the driver)
\+ "database write" (`sink_ms`). The stateful step runs in parallel on 16 cores and splits further into: patient computation (the `patient_step` set),
state reads and writes (Python ↔ JVM socket round trips + RocksDB on the JVM side), and serialization and compression of the JSON state.

| Part | Total for the full run | Notes |
|---|---|---|
| Spark computing the batches (wall clock, sum of `collect_ms`) | 554 seconds | 86% of the total time |
| Database writes (wall clock, sum of `sink_ms`) | 74 seconds | 0.77 seconds per batch, 12% |
| Python: patient computation (summed over processes) | 2,484 core·seconds (48%) | The `patient_step` set + per-pair summary + output rows |
| Python: JSON state parse, export, zlib (summed over processes) | 1,634 core·seconds (32%) | One read and one write per patient per batch |
| Python ↔ JVM state reads and writes (summed over processes) | 1,003 core·seconds (20%) | Socket round trips + pickle + RocksDB on the JVM side |
| Kafka read + JSON parse only (measured separately) | 10.8 seconds (wall clock) | |

The three Python parts total about 5,100 core·seconds; spread over 648 seconds that is about 8 cores busy all the time; the container's average CPU is 10.3 cores, and the rest is the JVM
(reading Kafka, parsing, shuffle, Arrow conversion, RocksDB commits). The 16 cores are not fully used because each batch waits for the slowest partition.

- Kafka read + parse only: all 19.19 million in 10.8 seconds (1.78 million per second); adding the shuffle by patient: 10.6 seconds (Spark counts within each partition before the shuffle, so this number is optimistic) (`scripts/stream_readbench.py`, same 16 cores).
  So this part takes only a dozen or so seconds in the full run; it is not the bottleneck.
- **The bottleneck is that each patient's whole state must be read out and written back in every batch.** This part slows down as the state grows: about 4.7 seconds per batch at the start of the replay,
  9.0 seconds per batch in the later years (patients' records keep accumulating, states keep growing, and dialysis patients' states reach MBs).
  The second version tried no compression (RocksDB itself compresses with LZ4): the first few batches were about the same, but later state reads and writes were much slower (batches 38–48: state reads and writes of all processes summed to 38 seconds per batch, versus only 10 seconds with compression, with compression itself costing about 7 seconds more;
  `data/processed/stream/perf/full_v2_partial_nozlib.json`), so zlib level 1 compression is still the default.
- Database writes take about 0.77 seconds per batch, 12% of the batch time.

### 5.3 Number of cores and number of shuffle partitions

A full run takes 11 minutes, so a fixed slice is used here: **the first simulated year** (2016-11-01 to 2017-11-01, all patients, 1,667,149 events);
each setting starts from the initial state and a new checkpoint (`scripts/stream_perf.py scale`, results in `data/processed/stream/perf/scale_slice1y.json`).
"Steady" = without the first batch (the first batch also loads the initial state of 22,901 patients). In this slice patient states are still small, so it is faster than the full-run average.

| Cores | Shuffle partitions | Interface | Messages per batch | Total time (seconds) | Events per second | Steady events per second | Batch median (seconds) | Memory peak (GiB) |
|---|---|---|---|---|---|---|---|---|
| local[4] | 24 | Row | 200,000 | 86.5 | 19,284 | 20,953 | 9.4 | 5.1 |
| local[8] | 24 | Row | 200,000 | 54.6 | 30,519 | 34,038 | 5.7 | 6.3 |
| local[16] | 24 | Row | 200,000 | 45.8 | 36,379 | 41,135 | 4.7 | 7.4 |
| local[24] | 24 | Row | 200,000 | 37.7 | **44,184** | **51,347** | 3.7 | 9.0 |
| local[16] | 8 | Row | 200,000 | 54.9 | 30,354 | 33,387 | 5.8 | 5.4 |
| local[16] | 16 | Row | 200,000 | 41.1 | 40,560 | 45,948 | 4.2 | 8.5 |
| local[16] | 48 | Row | 200,000 | 44.2 | 37,716 | 43,230 | 4.4 | 6.8 |
| local[16] | 24 | pandas | 200,000 | 59.0 | 28,246 | 30,911 | 6.3 | 7.3 |
| local[16] | 24 | Row | 50,000 | 73.8 | 22,584 | 24,427 | 2.0 | 7.5 |
| local[16] | 24 | Row | 1,000,000 | 29.6 | **56,386** | 62,699 | 19.9 | 7.9 |

Reading this table:

- **Cores**: 4 → 8 → 16 → 24 cores, throughput 1 : 1.6 : 1.9 : 2.3. The gain shrinks: each batch waits for the slowest partition; database writes, collecting results and the driver are single-threaded;
  and each batch has a fixed overhead (planning, committing the checkpoint). More cores also mean more Python processes, and memory grows with them (at 24 cores this slice already reaches 9 GiB; later in the full run states are larger,
  so running the full run with 24 cores needs attention to the 15.3 GiB cap).
- **Number of shuffle partitions**: with 8 partitions only half of the 16 cores are used, so it is slowest; 16 and 24 are about the same (the difference is within measurement noise); 48 partitions are not faster
  (one RocksDB instance per partition, so more partitions also mean more commit overhead per batch). The same as the number of cores or slightly more is fine.
- **Interface**: the Row interface is about 30% faster than the pandas interface (no pandas table per patient each time).
- **Messages per batch** has the largest effect: 50,000 per batch gives only 23,000 per second, 1,000,000 per batch gives 56,000 per second. The reason is the bottleneck itself: a patient's state is read and written only once per batch,
  so the larger the batch, the more events share one read/write. The cost is longer batch time (about 20 seconds for a batch of 1,000,000), i.e. longer latency before results are written. Use small batches for the demo and large batches for catching up.

### 5.4 Compared with offline multi-process

Layer 1's offline replay (R4, 20 processes) handles about 98,000 events per second; the stream handles 29,617, about 30% of offline (3.3 times slower). The differences are here:

| Cause | Offline | Stream |
|---|---|---|
| Patient state | Stays in process memory; one engine runs from start to end | Each patient, each batch: read the JSON from the state store, parse, load into the engine, then export, serialize and write back after computing (measured in layer 1: JSON state median 48 KB, max 1.3 MB) |
| State reads and writes | None | Several socket round trips between Python and the JVM per patient per batch (protobuf + pickle), then RocksDB reads and writes on the JVM side |
| Data in and out of Python | None | Each batch's rows go from the JVM to Python (Arrow), results go back to the JVM, then are collected to the driver to write to the database |
| Kafka, parsing, shuffle | Reads Parquet directly | Read Kafka, parse JSON, shuffle by patient |
| Database writes | One Parquet written at the end | One transaction per batch (status changes, LLM requests, per-pair summaries, metrics) |
| Parallelism | 20 processes, split by patient, not waiting for each other | 16 cores; each batch waits for the slowest partition (the partition with many dialysis patients) before the next batch can start |
| Efficiency per core | About 6,600 events per CPU second | About 2,900 |

The largest part is "each patient's state must be read out and written back in every batch" (the first two rows above). The larger the batch, the more events a patient has per batch, and the thinner this cost is spread;
so throughput and latency must be traded off (200,000 per batch ≈ 38 simulated days).

### 5.5 Memory and state size

| Item | Number |
|---|---|
| Spark container memory (`docker stats`, JVM + all Python processes + RocksDB) | Peak 11.3 GiB, average 9.3 GiB (Docker can use 15.3 GiB) |
| At the same time: Kafka / PostgreSQL | About 1.0 GiB / 0.5 GiB |
| State rows | 22,901 (one row per patient; dead patients keep only their record facts) |
| Initial state (JSON) | Median 3.3 KB, 90th percentile 100 KB, max 1.8 MB, total 931 MB; 307 MB after zlib |
| State in RocksDB (end of replay) | RocksDB files 1.43 GB; state memory reported by Spark 1.08 GB |
| Checkpoint directory | 9.3 GB (keeps 10 batches; the first version kept 100 batches and used 35 GB) |

**All patients fit in 15.3 GiB**, and `.wslconfig` does not need to change. The margin is not large (about 4 GiB): to run the 100,000-patient throughput cohort, or to raise the driver memory,
it is recommended to write `[wsl2]` / `memory=24GB` in `%USERPROFILE%\.wslconfig` (this machine has 31 GB), then `wsl --shutdown` and restart Docker Desktop.
This was not changed this time.

Checkpoints: by default Spark keeps the state files of the last 100 batches. Each batch rewrites the whole state of a few thousand patients, and after the first version's full run the checkpoint was 35 GB.
It is now set to keep 10 batches (`spark.sql.streaming.minBatchesToRetain = 10`).

## 6. Demo speed: one simulated month ≈ 10 seconds

Method (`scripts/stream_perf.py paced`): all 22,901 patients; the stream starts first (`--trigger "0 seconds"`, one batch right after another, no limit on messages per batch),
a tick at 2016-11-01 makes the first batch load all initial states first; then the replayer sends, at 263,000 simulated seconds per second (one simulated month ≈ 10 seconds), the events from
2016-11-01 to 2019-11-01 (3 simulated years, 5.18 million events, 6 minutes of wall clock). Latency = the moment a message is written into Kafka → the moment this event's result is committed in PostgreSQL,
i.e. how long a person looking at the web page waits to see the change.

| Item | Number |
|---|---|
| Replay | 3 simulated years, 5,179,787 events, 360 seconds of wall clock (14,400 per second) |
| Micro-batches | 305 batches, about 1.2 seconds per batch (median 1.16, 95th percentile 1.68, max 2.0 seconds), about 17,000 per batch |
| **Latency (Kafka write → PostgreSQL commit)** | **Median 1.8 seconds, 95th percentile 2.9 seconds, 99th percentile 3.3 seconds, max 3.9 seconds** |
| Rows dropped by the watermark | 0 |
| Container memory | Peak 10.0 GiB, average 8.1 GiB |

- Latency is about "waiting for this batch to start (half a batch on average) + this batch's processing time", so about 1.5 micro-batches. If the web page refreshes every 1–2 seconds, changes appear about 2–4 seconds late,
  i.e. 0.2–0.4 simulated days late; at one simulated month per 10 seconds this looks real-time to the eye.
- Changes caused only by time (timers) are also written out in the next batch, likewise within seconds.
- The stream can process about 30,000 per second (Section 5), and the demo needs only 14,000 per second, so there is no growing backlog; to play faster, about 7 seconds per simulated month (about 20,000 per second)
  should also keep up (not measured).
- `scripts/stream_perf.py paced --seconds-per-month 10 --years 3` reruns it; results in `data/processed/stream/perf/paced_y3.json`.

## 7. Asynchronous LLM answers: what the core needs

Now: each time the engine judges a `text` criterion (initial computation, newly entered pair, hit by an event, released by a timer), that is one "LLM request",
and the stream writes it as one row of `judge_requests`: patient, trial, criterion, simulated time, trigger, and the SHA-1 of the record facts this criterion depends on
(`facts_hash`, computed with the `FactHasher` from layer 1's validation, incrementally by dependency key, not expensive). The judgment itself is still the default "unknown",
exactly as in the offline replay, so the results match one by one.

To let answers come back **asynchronously** (the next stage's LLM service reads `judge_requests` or a Kafka topic, and after answering writes to a
`judge-answers` topic, key = patient), the core (`ctm.match`, `ctm.replay.step`) needs the following. None of it was done this time:

| What is needed | Why |
|---|---|
| 1. Judging in the engine becomes "register first, answer later": when a `text` criterion is hit, do not call the judge; instead record an "asked, waiting for answer" state (separate from "unknown"), and record the `facts_hash` at the moment of asking | Now the judge is called synchronously inside `evaluate_criterion`; in async mode this step cannot wait |
| 2. A new entry point, for example `patient_step(ctx, blob, answers=[(criterion_id, facts_hash, status, evidence)], until=t)`, which hands answers as "a kind of event" to the same stateful operator (same key = patient, same partition, order guaranteed) | An answer changes the patient's state (criterion result, trial status, cascade), so it can only be applied on this patient's key |
| 3. The answer carries back the `facts_hash` from when it was asked; the engine uses it only when it equals the **current** hash; otherwise it is dropped (the data has changed, that question is outdated, and a new question has already been sent) | The patient may get new records before the answer returns; record facts only grow, so a changed hash means the facts it depends on changed |
| 4. The cascade must become "ask one by one": when a pair has several text criteria waiting, the engine must say which to ask first; if the previous one is answered "not met", the later ones need not be asked | The current `_resolve` judges them in a row within one step; in async mode each question needs a round trip. Asking all at once is also possible (saves time, costs more money); this is a trade-off to decide |
| 5. The state records "questions not yet answered": `{criterion_id: (facts_hash, time asked)}`; the same criterion with the same hash is not asked again | Restart, replay, or being hit twice in the same batch must not spend money twice; `(patient, criterion, facts_hash)` is the dedup key and also the cache key |
| 6. Which simulated time the answer takes effect at: suggested to use the patient's clock (watermark) when the answer arrives, and record the status change's `trigger` as `judge` | Late answers are real; this way "streaming = offline" holds only for the part that "does not call the LLM", and after calling it a different comparison method is needed (for example offline also replays with the same answer timetable) |
| 7. Store the answer's reasoning in `Result` (model, confidence, one-sentence evidence) for the patient page | Text criterion results currently have no evidence |

Little needs to be added on the stream side: read one more topic (or write answers into the same topic, `kind = "judge_answer"`), and in
`KeyProcessor` pass the answers to the new entry point. The `judge_requests` table already has the columns needed for dedup. One thing to watch: if answers go through another topic and are merged with the event stream,
Spark by default takes the **minimum** of the two inputs' watermarks, so a slow answer stream would hold back all timers; answer messages should not take part in the watermark (no event time, or written into the same topic,
using the position where they arrive).

## 8. Known limitations

1. **One partition**. Enough on this machine, and a precondition for exact results; must be reconsidered when moving to several Kafka machines or more producers (3.2).
2. **The "latency" in fastest mode is mostly queueing**: the topic was filled first and the message timestamp is the write time, so latency = queueing + processing; it shows the catch-up speed,
   not how fast a new message takes effect; for the latter see Section 6.
3. **Rules and the candidate gate cannot be hot-updated**: the initial state and the checkpoint are both built for one rule version. Changing rules = rerun `init-state` + a new checkpoint. `trial-updates` has no consumer yet;
   to do it, a trial update must be sent to all patient keys (broadcast), and Spark's stateful operator does not support "do something to all keys";
   the more realistic way is to turn it into one message per patient (or rebuild periodically with a batch job).
4. **The number of shuffle partitions** is fixed when the checkpoint is created; scaling out requires a new checkpoint.
5. **LLM judgments** are all "unknown". Real answers will bring more status changes, and also need the changes in Section 7.
6. **`status_changes.to_confirm`** is the value at the moment of the change; the offline replay takes the value at the end of that engine call; the two differ when a pair changes twice on the same day,
   or at the moment a patient dies (405 rows in acceptance, all of these two cases). Status, items left, reason, criteria and event fields are exactly the same.
7. **Pairs of dead patients**: kept in `pair_status`, `tracked = false`, status "not eligible"; the offline replay stops counting them at death.
8. **Overhead of Python's stateful API**: each patient in each batch goes through Python ↔ JVM state reads and writes (socket + protobuf + pickle) and one JSON parse/export;
   this is the bulk of the gap with offline (Section 5).
9. **Replayer resume**: messages sent after the last flush are sent again; if they are earlier than the watermark, Spark drops them directly (counted in "dropped by the watermark"),
   otherwise they are deduplicated by `event_id`. Neither affects the results; they only show up in the counters.
10. **Kafka retention** is set to forever (`retention.ms = -1`) to make replays easy; 19.19 million messages (LZ4 compressed) take 2.0 GB of disk.
11. **End of the window**: default `--horizon 2026-11-01`; patients are not advanced past the end of the replay window (for consistency with offline). For real new data use `--horizon none`.
12. **Send the end tick only after the stream has caught up**: the tick makes the watermark jump to the end of the window; if the topic still has unread events at that point, they are dropped as late
    (with one partition, as long as the tick is the last thing written, everything before it has been read when the tick is read, so sending `07 ... tick` after the replay ends is enough).

## 9. Commands

All run in the repository root, in PowerShell. Kafka and PostgreSQL must be running first (`docker compose up -d`).
This time the Spark image added `protobuf==6.33.5` (`docker/spark/requirements.txt`) and has been rebuilt; if this file changes later, run
`docker compose --profile spark build spark`.

**Run the whole acceptance with one command (1,000 patients, including two interruptions midway, about 2–3 minutes):**

```powershell
.venv\Scripts\python scripts\stream_acceptance.py
```

**Step by step:**

```powershell
# 0. Create tables (schema "stream", can be run repeatedly); --reset first drops the whole schema
.venv\Scripts\python -m ctm.store.apply --schema stream

# 1. Create topics (patient-events 1 partition, trial-updates 4 partitions); --recreate clears them
.venv\Scripts\python jobs\07_replay_to_kafka.py topics

# 2. Starting state (batch job: history + first computation on 2016-11-01), and write the reference tables and initial rows
docker compose run --rm spark python3 jobs/08_stream_match.py init-state --name acc --sample 1000
#    All patients: --sample 0 (about 40 seconds)

# 3. Replayer, fastest (only a time range: --from 2016-11-01 --to 2019-11-01; after an interruption resume with the same command, --fresh starts over)
.venv\Scripts\python jobs\07_replay_to_kafka.py run --sample 1000 --fast --state data\processed\stream\replayer\acc.json

# 4. Stream processing: stops after reading what is currently in the topic (running the same command again continues from the checkpoint)
docker compose run --rm --name ctm-stream spark python3 jobs/08_stream_match.py run --name acc

# 5. After the replay ends and the stream has caught up, send an end tick, then run step 4 once more so that all timers before the end of the window fire
.venv\Scripts\python jobs\07_replay_to_kafka.py tick --at 2026-11-01T00:00:01Z
```

**Demo (stream stays on, replayer plays at a set speed):**

```powershell
# The topic now holds the 1,000 acceptance patients; clear it before the demo (acceptance results in database schema "stream" are not affected)
.venv\Scripts\python jobs\07_replay_to_kafka.py topics --recreate
# Initial state of all patients, written into another schema (--name demo is a separate set of checkpoint and initial state; --reset-db clears this schema)
docker compose run --rm spark python3 jobs/08_stream_match.py init-state --name demo --sample 0 --schema stream_demo --reset-db
# Stream keeps running; to stop: docker stop ctm-stream (SIGTERM, the job stops cleanly); running the same command again continues from the checkpoint
docker compose run --rm --name ctm-stream spark python3 jobs/08_stream_match.py run --name demo --schema stream_demo --trigger "0 seconds" --max-offsets 0
# In another window: first send a tick one second before the first event (the first batch loads the initial state first), then replay at about 10 seconds per simulated month
.venv\Scripts\python jobs\07_replay_to_kafka.py tick --at 2016-10-31T23:59:59Z
.venv\Scripts\python jobs\07_replay_to_kafka.py run --sample 0 --speed 263000 --state data\processed\stream\replayer\demo.json

# 6. Compare with the offline results
.venv\Scripts\python scripts\stream_compare.py --schema stream --reference data\processed\replay\R4_pilot_v2_1000p_stream_ref
```

**Reset everything:**

```powershell
docker stop ctm-stream 2>$null
.venv\Scripts\python -m ctm.store.apply --schema stream --reset            # drop and recreate tables
.venv\Scripts\python jobs\07_replay_to_kafka.py topics --recreate            # clear Kafka topics
docker compose run --rm --no-deps spark python3 jobs/08_stream_match.py clean --name acc   # delete checkpoint and initial state
Remove-Item data\processed\stream\replayer\acc.json                         # replayer position file
```

**Performance experiments:**

```powershell
.venv\Scripts\python scripts\stream_perf.py prefill                  # topic <- all 19.19 million events
.venv\Scripts\python scripts\stream_perf.py init                     # initial state of all patients
.venv\Scripts\python scripts\stream_perf.py full                     # full stream processing
.venv\Scripts\python scripts\stream_perf.py prefill --to 2017-11-01 --tag slice1y
.venv\Scripts\python scripts\stream_perf.py scale --tag slice1y      # cores, number of shuffle partitions
.venv\Scripts\python scripts\stream_perf.py readbench                # Kafka read + parse only
.venv\Scripts\python scripts\stream_perf.py paced --years 3          # demo speed
.venv\Scripts\python scripts\stream_skew.py --sample 0               # delay needed with several partitions
```

Unit tests (no containers needed): `.venv\Scripts\python -m pytest tests\stream`.

## 10. Files

| Path | Content |
|---|---|
| `src/ctm/stream/messages.py` | Message format (event, tick), batching by second, "is this batch complete" |
| `src/ctm/stream/replayer.py`, `topics.py` | Replayer (speed, fastest, sample, time range, resume, tick); topic creation |
| `src/ctm/stream/session.py` | The work for one patient in one micro-batch: the same set of calls as `patient_step`, plus recording (status changes, LLM requests, counters, `to_confirm`) |
| `src/ctm/stream/processor.py` | Per-key logic of the stateful operator, independent of Spark (state packing, buffering incomplete batches, timers, output rows) |
| `src/ctm/stream/spark_procs.py` | Two bindings of `StatefulProcessor` (Row interface / pandas interface): state reads and writes, timer registration |
| `src/ctm/stream/spark_job.py` | The Spark part: Spark session setup, initial-state batch job, query (Kafka → parse → watermark → stateful operator), database writes, progress listener |
| `src/ctm/stream/localsim.py` | Simulator without Spark (same watermark, late-drop and timer semantics), for tests |
| `src/ctm/stream/compare.py` | Comparison of streaming and offline results |
| `src/ctm/store/schema.sql`, `apply.py`, `sink.py` | Table schema, create/reset script, database writes (idempotent) |
| `jobs/07_replay_to_kafka.py`, `jobs/08_stream_match.py` | Command lines of the two jobs |
| `scripts/stream_acceptance.py`, `stream_compare.py` | Acceptance (one command), comparison |
| `scripts/stream_perf.py`, `stream_readbench.py`, `stream_skew.py` | Performance experiments, Kafka-read-only benchmark, delay analysis for several partitions |
| `tests/stream/` | Unit tests (messages, replayer, batching by second, stateful wrapper driven with fake state and fake timers, database-write SQL, comparison with offline) |
| `data/processed/stream/acceptance/` | Acceptance report `acc.json`, comparison details `acc_compare.json`, logs |
| `data/processed/stream/perf/` | Performance results, one JSON per experiment: `full_all_l16_sp24_v3.json` (current full run, with per-batch details), `full_all_l16_sp24.json` (first version), `full_v2_partial_nozlib.json`, `full_compare_v3.json` / `full_compare.json` (full run compared with offline), `scale_slice1y.json`, `readbench_all.json`, `paced_y3.json`, `init_full.json`, `blobs_init.json`, `prefill_*.json`. The database schemas used by the performance runs (`stream_perf*`) have been deleted; only `stream` remains |
| `data/processed/stream/skew_1000.json`, `skew_all.json` | Watermark delay needed with several partitions |
| `data/processed/replay/R4_pilot_v2_1000p_stream_ref/` | Offline reference (R4 configuration, 1,000 patients, with `status_changes.parquet`), generated with the existing `jobs/06` |
| Database `ctm`, schema `stream` | Results of the 1,000-patient acceptance, for the next stage's web page |

## 11. Addendum (2026-11-24): asynchronous LLM answers wired back in (details in 07_async_judging.md)

All seven items listed in Section 7 are done; details in `docs/results/07_async_judging.md`. Points relevant to this document:

- **Default unchanged**: without `--async-judge`, `jobs/08` behaves exactly as before (synchronous, judgment always "unknown"). With **the current code and default settings
  (watermark delay 1 second)**, the full run was compared with offline R4 again: status changes 687,859 / 687,859, final pairs 186,367 / 186,367, counters,
  candidate view and `pair_status` table all identical; the 12,877 rows where `to_confirm` differs are all explainable; 0 rows dropped by the watermark
  (`data/processed/stream/perf/full_compare_v4.json`). The two full runs at the end of Section 4 and in 5.x used delay 0; this run adds the default of 1 second.
  This run took 813 seconds (23,600 per second), about 20% slower than v3's 648 seconds; the cause was not investigated in detail.
- **Schema `stream` now holds the async acceptance** (1,000 patients, stub judge `stub-v1`): the state contains changes caused by stub answers, **not real judgments**.
  The old synchronous acceptance can be rerun at any time with `scripts/stream_acceptance.py --schema <another schema>`. The topic `patient-events` and the checkpoint
  `/scratch/ctm_stream/acc_async` are consistent with these results (the topic holds events, ticks and answer messages).
- **Tables**: new `judge_tasks`, `judge_deliveries`, `judge_answers`; `judge_requests` adds `request_id`, `criterion_kind`;
  `status_changes` adds `answer_grp`, `answer_requests`; `batch_metrics` adds `answers_applied`, `answers_stale`;
  `pair_status` adds `pending_evidence`, and the evidence cap for failed criteria goes 3 → 10. All are added columns/tables (`IF NOT EXISTS`); for an old schema, run
  `python -m ctm.store.apply --schema <name>` once more to add them.
- **Compare tool fix**: `compare.final_pairs` could previously follow the wrong chain when a pair's changes went in a loop within the same second; now the end point is determined by in/out counts, independent of row order.
- **Answer messages** are in the same topic with the same key, `kind = "judge_answer"`, without `ts` (event time is null: does not advance the watermark, never counted as late);
  the operator processes a patient's messages in Kafka offset order (a new `offset` column is passed in).
- Demo speed (all patients, one simulated month per 10 seconds) with the bridge added: median event → result latency went from 1.8 seconds to 7.2 seconds (07 Section 6).
