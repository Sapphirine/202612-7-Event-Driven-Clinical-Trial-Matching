# Live demo: the pipeline running, with records sent from the page

Written 2026-12-03. On stored data nothing moves on the pages, and the model answers were made in bulk
days earlier. This note describes the live mode: the 1,000-patient sample replayed through Kafka and Spark
while the pages watch, records sent by hand from the page, and text-criterion questions answered while
the stream runs. Everything here was run on a Windows 11 laptop with Docker Desktop and the WSL 2 backend (section 6); it has not been tested on macOS.

## 1. Start and stop

```powershell
.venv\Scripts\python.exe scripts\demo_live.py preflight      # the checks of start only; exit 1 if any fails
.venv\Scripts\python.exe scripts\demo_live.py start          # prints http://127.0.0.1:8893/ when ready
.venv\Scripts\python.exe scripts\demo_live.py status         # processes, profile, producer position, GET /api/pipeline
.venv\Scripts\python.exe scripts\demo_live.py memory         # read-only memory breakdown (also: status --memory; --json)
.venv\Scripts\python.exe scripts\demo_live.py stop           # ends everything start started, checks nothing is left
.venv\Scripts\python.exe scripts\demo_live.py reset          # after stop: drops what start created
```

`start` options: `--port` (default 8893), `--profile light|full` (the stream's settings, section 1.1), `--rate` events per second (default 200), `--minutes` of replay
(default 60, at least 20; the whole ten years take about 66 minutes at 200 per second), `--judge stub|live|off`
(`live` needs `--max-usd`, at most 1.00; `--max-requests` defaults to 240; `--max-minutes` is optional and
also ends the answers to sent records; `--demo-reserve` (default 40 calls) and `--background-per-min` (default
6) are described in section 4; the caps are checked before anything starts). `demo_live.py judge --mode stub|live|off` switches the worker of a running
stack: it stops the current worker through its stop file and starts the other one.
`start` can be run again at any time: each step that is already done or running is skipped. If the port is
taken by any program other than the web service `start` itself started, `start` refuses with "port N is in
use by another program; use --port" and changes nothing.

| Step | What `start` does | First start | Later starts |
|---|---|---|---|
| checks | the same function as `preflight` (which takes the same profile options): Docker reachable, `ctm-kafka` and `ctm-postgres` healthy, the Spark image, the rule set and processed data, `web_dev.events`, no other Spark job, the profile's memory need (11 GiB for both profiles) available in the Docker VM and the same on the host (the VM takes the stream's memory from the host as it grows, and memory the VM already holds is no credit because its file cache grows alongside the stream; Windows and Linux only, a "skipped" line elsewhere), an existing checkpoint made with the profile's number of state partitions, the port free, at least 90 GiB free on the data drive; any FAIL line stops `start` | yes | yes |
| topic | `patient-events-live`, one partition | created | kept |
| starting state | `jobs/08_stream_match.py init-state` for the 1,000-patient sample, rules `full_a_conv3`, async judging, no fact views, latest requests only, schema `stream_live` (always `local[8]`, 4 GB driver, whatever the profile) | about 50 s | kept |
| stream | container `ctm-stream-live`: one Spark job with the profile's settings (section 1.1), at most 50,000 messages per batch, trigger "0 seconds"; the profile is recorded in `data/processed/demo_live/state.json` and shown by `status` | started | resumes from its checkpoint |
| tick | one second before the replay window, after batch 0 | sent | not again |
| producer | `demo_live.py produce`: the replay at `--rate` events per second; also hands demo records into the topic (section 3) and appends one `memory` sample per minute to `measurements/memory_<time>.jsonl` | started | continues from its saved position |
| judge | `scripts/demo_live_judge.py` in the `--judge` mode (section 4) | started | started if not running; a worker in the other mode is switched |
| web | `jobs/12_serve.py --schema stream_live --events-schema web_dev --rules full_a_conv3 --topic patient-events-live --demo-controls --port <port>`; waits until the scenarios are computed | started | started if not running |

The names are fixed: schema `stream_live`, topic `patient-events-live`, run folder and checkpoint `live`.
`stop` writes stop files for the producer and the judge, ends the process trees that `start` recorded,
stops the stream after its running batch (`docker kill --signal TERM`), and then checks that none of them is
left. `reset` (only after `stop`) drops schema `stream_live`, deletes topic `patient-events-live`, removes the
run folder `live` and the runtime files under `data/processed/demo_live/`; measurement records in
`data/processed/demo_live/measurements/` stay. No other schema, topic or checkpoint is touched.

Logs: `data/processed/demo_live/logs/{stream,producer,judge,api}.log`.

### 1.1 Stream profiles and memory

| | `light` (default) | `full` |
|---|---|---|
| cores (`local[N]`, also the number of Python workers, each with its own copy of the rule set) | 4 | 8 |
| state partitions (`--shuffle-partitions`; also the Kafka read tasks) | 16 | 48 |
| driver heap (`SPARK_DRIVER_MEMORY`) | 2 GB | 4 GB |
| RocksDB memory bound (`CTM_ROCKSDB_MAX_MB`) | 512 MB | 1024 MB |
| memory needed in the VM and on the host at the start | 11 GiB | 11 GiB |

Measured on 2026-12-06 at 100 records per second with the stub judge: a 30-minute `light` run kept the stream container at 4.7 GiB (median of the first ten minutes) to 5.7 GiB (after 30 minutes), against 7.1 GiB after five minutes with `full`; batches took 2.0 s (median) and 2.3 s (95th percentile), and Kafka lag stayed near 300 messages. The Python workers stayed at 0.37 GiB each; the growth is in the JVM outside its heap (resident size 1.8 GiB after one minute, 4.0 GiB after 30, with 1.3 GiB of heap committed). The host still lost 9.6 GiB of available memory over the 30 minutes (11.9 to 2.3 GiB), because the Docker VM keeps what it once took: its process held 12.7 GiB while only 7.4 GiB were in use inside it, file cache included. The need at the start therefore stays 11 GiB for both profiles; `light` reaches that level after 30 minutes instead of five.

`full` is what every run before 2026-12-06 used (the rate tests of section 6). `light` is sized for 100
records per second: a batch holds 300 to 500 records, and the 1,000 patients' state is about 140 MB on disk.
`--cores`, `--shuffle-partitions`, `--driver-memory` and `--rocksdb-mb` change single values. The partition
count does not change results (the operator works per patient, and all of a patient's records go to one
partition in log order), but it is fixed by the checkpoint: Spark keeps the checkpoint's count whatever the
option says. `start` therefore refuses (FAIL line `checkpoint`) when the existing `live` checkpoint has another
count, and names the two ways out: `stop` and `reset` (a new starting state), or `--shuffle-partitions` with the
checkpoint's count. Checkpoints made before the profiles have 48.

`demo_live.py memory` (or `status --memory`) reads, without starting or changing anything: the stream
container's total (`docker stats`) and, by process, the JVM (resident size, and its heap and non-heap from a
note the stream writes every 10 s), RocksDB (Spark's state metric of the newest batch), the Python workers
(number and size), the PySpark daemon and the driver's Python process; the totals of `ctm-kafka` and
`ctm-postgres`; MemTotal, MemAvailable and Cached of the Docker VM; the host's available memory (on Windows also
the VM process's working set). `--json` prints the numbers. Without the stream it says so and shows the rest.

## 2. What the page can show

`GET /api/pipeline` (always available, read-only, cached for about one second):

| Block | Fields | Source |
|---|---|---|
| `mode` | `live` while batches are committed (the newest less than 30 s old), else `stored` | `batch_metrics` |
| `kafka` | `topic`, `end_offset`, `read_offset`, `lag` | Kafka high watermark; the newest batch's end offset |
| `stream` | `batch_id`, `batch_events`, `batch_ms`, `committed_at`, `events_per_s` (last 60 s) | `batch_metrics` |
| `store` | `schema`, `pairs`, `last_write_at` | `pair_status`, `batch_metrics` |
| `judge` | `mode` (`off`, `stub`, `live`), `model`, `pending`, `answered_last_min`, `spent_usd` (6 decimals), caps, `running`, `stopped_at`, `stop_reason`, `phase` (`answering`; `demo_only`: background allowance used, sent records still answered; `stopped`), `errors`, `last_error` (class and short message); a stopped worker keeps the mode and model of its last run | the judge worker's status file; `judge_tasks` |

A block the service cannot read is `null`.

Demo controls exist only with `--demo-controls` (`start` sets it). Without the flag the three routes below
answer 404 and the service is exactly as read-only as before.

- `GET /api/demo/scenarios`: one object per scenario with the keys `id`, `kind` (`rule_out`, `fewer_items`,
  `model_question`), `patient_id`, `nct_id`, `title`, `description`, `checked_at_sim`, and
  - `record`: `{type, label, code_system, code, value, unit}`; `type` is `diagnosis`, `drug`, `procedure`,
    `visit` or `lab`; `label` is one short name (the first alternative of the rule's concept, without
    parentheses); `value` and `unit` only for a lab;
  - `expect`: `{from_status, to_status, from_items_left, to_items_left, criterion_id, criterion_text}`. The
    statuses are the raw values (`eligible`, `possible`, `ineligible`); for `model_question` the pair keeps its
    status and the effect is the question for `criterion_id`.

  `title` and `description` use the page's words ("Candidate", "Ruled out", "items left to confirm"). While
  the first list is being computed the route answers 202 with `[]` and `Retry-After: 2` ("preparing"); 503
  only if computing it failed.
- `POST /api/demo/events {scenario_id}`: sends the scenario's record; returns `{event_id, produced_at, offset, ts,
  scenario_id, patient_id, nct_id, title, description, replaced}`. It writes one Kafka record and nothing to the
  database.
- `GET /api/trace/{event_id}`: `{event_id, scenario_id, patient_id, nct_id, stages: [{name, at, detail}],
  batch_id, batch_events, offset_first, offset_last, step_ms, rules_selected_tracked, n_status_changes,
  n_model_questions, rules_checked, rules_selected_by_index, rules_total, evaluations, status_changes,
  model_questions, consequence: {promised, happened, detail}, timings}`. Stages: produced, read by Spark (batch
  and offsets), evaluated (rules the dependency index selected, of all rules, and the evaluations run),
  committed, and per model question: asked, answered, applied. The plain number fields are `null` until the
  stream has read the record. `criteria` (in `status_changes[]`, `consequence.promised` and
  `consequence.detail`) is always a list of criterion ids.

Every time in these routes and in `GET /api/pipeline` is ISO 8601 UTC with milliseconds and a `Z`, for
example `2026-12-03T20:12:37.512Z`; simulated times (`checked_at_sim`, `ts`, `status_changes[].ts`) use the
same format.

### Scenarios

Nothing is hard-coded. When the service starts, a background thread (`ctm.stream.scenarios`):

1. takes up to 30 patients of `stream_live` with at least two candidate pairs (fewest items left first);
2. rebuilds each patient's state offline with the stream's own code: the starting state from the history,
   then every replayed event up to the producer's current simulated time, then the clock moved there;
3. makes candidate records from the criteria of the patient's candidate trials: a code the criterion reads
   (diagnosis, drug, procedure, visit type) or a lab value just inside or outside its bounds; pending items of
   the pairs with the fewest items left first, then exclusion rules;
4. applies each candidate record to a copy of the state and keeps it if a candidate pair is ruled out
   (`rule_out`), keeps fewer items left (`fewer_items`), or a text criterion of a pair that is still a
   candidate gets new facts and so a question for the model (`model_question`);
5. keeps one scenario per kind and patient, two patients per kind (six scenarios), and leaves out records that
   cannot fit the patient (pregnancy for a male patient and the like).

The replay moves about one simulated day per second, so a record that ruled a pair out two minutes ago may do
nothing now (the patient was ruled out by his own records meanwhile, or a time window closed). Therefore every
scenario is checked again just before it is sent, at the then current simulated time. If it no longer holds,
another record of the same kind is searched for the same patient and sent instead (the answer says
`replaced: true`); if there is none, the request is refused (409) and the scenario leaves the list. The list
is also re-checked every 60 s in the background.

## 3. How a demo record stays inside the stream's ordering rules

The topic has one partition. Spark drops a row whose event time is below the watermark (the newest event
time of earlier batches minus 1 s); a burst (one patient, one second) is applied once `burst_n` messages of it
arrived. A record stamped with an older time than records already in the topic can be dropped as late; one
stamped later than the replay moves the watermark ahead, and the replay's own next events are then dropped.

So the web service does not write the record itself. It hands it to the paced producer (a request file in
`data/processed/demo_live/inject/`), and the producer writes it **between two seconds of the replay**, stamped
with the second whose events were all just sent, as a burst of one with an event id `demo-...`. In the log it
sits where an event of that second would: everything before it has an event time not after it, everything after
it not before it. It is never late and never moves the watermark past the replay. The producer waits for
Kafka's acknowledgement and returns the offset; the request takes about 0.1 s plus the check of section 2.
If the producer is not running (the replay has ended), nothing else writes events, so the service stamps the
record with the last replayed second and writes it itself.

## 4. Judging while the stream runs

`scripts/demo_live_judge.py` (logic in `ctm.judge.live`) asks pending text-criterion questions one at a time
with ordinary (non-batch) calls and sends each answer back through the same path as the bulk drain
(`judge_tasks`, an answer message on the patient's key, `judge_deliveries`); the stream applies it and records
it in `judge_answers`.

- Order: the promised question of each record sent from the page since the worker started (the criterion
  its model-question scenario names; a rule-out scenario promises none), then the other questions those
  records opened (the newest record first), then candidate pairs with the fewest items left. Records sent
  before the worker started get no priority. Questions of patients with a record in the last seven
  simulated days come last: such a patient often gets another record before the answer arrives, and the
  answer is then stale.
- Speed for the demo. A question needs two trips through the stream: the fact view (the worker asks the
  stream for the facts behind the criterion) and the answer. To keep the promised question short:
  - when a model-question record is sent, the web service probes it once more at the record's real second
    and logs the facts hash the stream will give the promised question; the worker reads the log every
    0.25 s and asks for that fact view at once. The view request follows the record in the same partition,
    so the stream usually answers it in the same micro-batch as the record;
  - the worker never waits for fact views inside a step: it asks what has a view and takes the rest later;
  - between look-ups it checks every 0.25 s for a new demo record, a new demo trace, or a demo question's
    fact view coming back, and a running step stops after its current question when one shows up;
  - each answer is sent to the stream as soon as it is stored.
- A question is a (criterion, facts hash) pair and is never asked twice: the key is written to
  `asked_<mode>.jsonl` before the call, and answered tasks are not selected again.
- `--mode stub` (default, and what `start` runs): no model call and no cost; the answer is the deterministic
  stub verdict, model `stub-live-v1`, evidence "stub verdict ... (no model call)". The pages mark every
  `stub*` model as a stub.
- `--mode live`: Claude Haiku 5.5 with the settings of the stored runs (adaptive thinking, effort low,
  max_tokens 2000, the same prompt version, the no-facts shortcut), through the spend ledger's guard.
- Caps: `--max-usd` (default 0.50; more than 1.00 is refused, with no override), `--max-requests` (default
  300 model calls; `demo_live.py` passes 240), `--rate` (default 1 call per second). The spent amount plus the
  next call's worst case must stay within `--max-usd`; the ledger guard is also set to the ledger total at
  start plus `--max-usd`. At the first cap reached the worker stops and says why in `GET /api/pipeline`
  (`judge.stop_reason`).
- Reserve for sent records (live only): `--demo-reserve` calls (default 40) and `--demo-reserve-usd` (default
  0.05) of the caps are kept for promised questions (one per sent model-question record; `judge.demo_calls`
  counts them). Every other question is a background question, including the tens to hundreds of others a
  sent record opens: paced at `--background-per-min` (default 6) and stopped before the reserve. The worker
  then keeps running (`judge.phase` `demo_only`, "sent records only (reserve)" on the Model node) and answers
  promised questions until the full caps. All calls together reach the 200 of the 240 that are not reserved
  after about 31 to 33 minutes (one Send every few minutes takes a call each). On the trace, "N of M answered"
  for a record's other questions therefore rises by about six per minute at most.
- Failed calls: the SDK does not retry for this worker (one attempt, 30 s timeout); the worker retries a
  connection error, timeout, HTTP 408/409/429 or 5xx (529 included) twice, after 1 s and 2 s (or the API's
  `retry-after`, at most 10 s). If it still fails, the question stays open and is selected again after 30 s.
  An authentication, permission or billing error (HTTP 401/403/402) or a missing key stops the worker with
  that reason; any other error skips that one question, and five in a row stop the worker. Failed calls are
  not written to the ledger. A reply without a usable verdict (for example `stop_reason` `max_tokens`) is billed
  and counted and not asked again. `judge.errors` and `judge.last_error` show failures; the Model node shows a
  red "failed calls" row.
- Questions whose facts are empty take the no-facts shortcut (no call) and do not count toward the caps.

### Cost of live judging

Tokens per question from the stored runs (judge ledger, purpose `judge:bridge`, 171,623 requests with the same
prompt and settings): uncached input 649, cached system prompt 767, output 318 (95th percentile 620, largest
1,507). Haiku 5.5 ordinary prices per million tokens: input 0.10, cache read 0.01, output 0.50 (the Batch API
used for the stored runs is half of that).

| | per question | one demo run (at most 240 calls) | one rehearsal (same caps) |
|---|---|---|---|
| expected (mean tokens) | US$0.00023 | US$0.056 | US$0.056 |
| 95th-percentile output | US$0.00038 | US$0.092 | US$0.092 |
| worst case (every call uses max_tokens 2000) | US$0.00114 | US$0.27 | US$0.27 |

The cache write of the system prompt (once per five minutes) adds about US$0.0001. With the default caps
(300 calls, US$0.50) one run can never spend more than US$0.34 (300 x the worst case), and the guard stops it
at US$0.50 in any case. A demo plus one rehearsal is expected at about US$0.11 and is at most US$0.55.

Measured in two short runs at 100 records per second (78 calls in all): US$0.00025 per call, no unparseable
answer, and the second run stopped at its call cap as intended. The promised question of a sent record was
answered by the model in about 3 s and applied 13 s and 16 s after the send. Of the answers delivered, 8 of
75 arrived after the patient's facts had changed and were discarded.

Command (from the repository folder, with the live demo started; `.env` must hold the API key):

```powershell
.venv\Scripts\python.exe scripts\demo_live.py judge --mode live --max-usd 0.50 --max-minutes 5
```

This stops the stub worker and starts the live one (`start --judge live --max-usd 0.50` does the same from the
beginning). Before its first call the worker prints one line with this run's cap and the ledger total it is
charged to (`logs/judge.log`). `judge --mode stub` switches back.

## 5. What was added to the stream for the traces

The matching behaviour is unchanged. Additions, all limited to records whose event id starts with `demo-`:

- `ctm.stream.processor`: before and after applying a burst that holds a demo record, it notes the record's
  dependency keys, how many criteria the dependency index selects for them (and how many of those belong to
  trials the patient is tracked for), the evaluations run, the status changes and judge requests the burst
  made, and the time spent; one `trace` output row per such burst (before the batch's stat row).
- `ctm.store` (`schema.sql`, `staging.py`): table `event_traces` and its staging table; trace rows are merged
  in the same transaction as the batch. Schemas made before have no such tables and are not affected.
- `ctm.stream.replayer.Replayer`: two optional hooks, `on_second` (between two seconds) and `should_stop`.

## 6. Measurements (stub judge)

Windows 11 laptop, Docker Desktop WSL 2 backend, 1,000-patient sample, rules `full_a_conv3` (27,331 rules),
replay at 200 events per second, stub judge at one question per second, stream settings of the `full` profile. `scripts/demo_live.py check`
sends every scenario in turn (one record every 70 s), samples `GET /api/pipeline` and the containers every
10 s, and writes `data/processed/demo_live/measurements/check_<time>.json` and `series_<time>.jsonl`.

| | Run 1 (16 min, 6 records) | Run 2 (10 min, 6 records) |
|---|---|---|
| `POST /api/demo/events`, including the check of the record | 0.5 to 1.6 s | 0.4 to 3.0 s |
| record produced to its batch committed | 5.0 to 9.6 s | 6.5 to 10.2 s |
| promised effect happened | 6 of 6 | 6 of 6 |
| rules selected by the dependency index (of 27,331) | 329 to 546 | 337 to 1,133 |
| of them on trials the patient is tracked for | 234 to 479 | 240 to 909 |
| criterion evaluations for the record | 160 to 381 | 167 to 612 |
| batch time, median / 95th percentile / max | 4.9 / 6.8 / 9.0 s | 5.2 / 6.0 / 7.3 s |
| Kafka lag (messages), median / max | 1,440 / 2,569 | 1,477 / 2,321 |
| events per second, median / min | 200.9 / 178.5 | 199.8 / 184.7 |
| `mode` was `live` | every sample | every sample |
| Spark container memory, median / max | 9.1 / 9.7 GB | 9.7 / 10.0 GB |
| memory available in the Docker VM, min | 4.3 GB | 3.9 GB |

Model questions (run 2):

- Each record raised 57 to 226 questions (one per text criterion whose facts changed, over all the patient's
  tracked trials). The worker asks the record's own questions first, the promised criterion first.
- Question asked to answer applied by the stream: 5.3 to 13.1 s (median per record 8.0 to 9.7 s); that is
  the next one or two batches.
- Latest run, with the ordering and early fact views of section 4 (same replay rate and stream settings),
  two model-question records: the promised answer was applied 8.9 and 9.0 s after the record's commit (asked
  1.5 and 1.7 s after it). That is close to the floor at 200 events per second: one micro-batch the answer
  waits for plus the one that applies it, about 2 x 5 s.

A record sent by hand from the page showed the same: produced to committed 7.2 s, the promised rule-out
happened, 132 rules selected, 72 evaluations.

Stopping and starting again: the web service was stopped and `start` run again while the replay continued;
`start` skipped the stream, producer and judge and started only the web service. Then a full `stop` in the
middle of the replay (after batch 461, simulated time 2022-07) and `start` again: the stream resumed from
its checkpoint at the next offset (batch 462 started at offset 441,125, where batch 461 ended), the producer
continued from its saved position, the first batch after the restart was committed 28 s after the stream container started, and
the whole `start` took about 2.5 minutes, most of it the scenario search (108 s). Before and after the
restart: no late bursts, no duplicates, no rows dropped by the watermark.

### Known limits

- A record whose facts hash cannot be predicted gets no early fact view; its promised answer then takes a
  third batch, about 15 s.
- At one question per second the rest of a record's questions take minutes; the page shows the first answers.
- The replay moves about one simulated day per second. When the patient's own replayed records change the
  facts again in the next batch, the record's question is out of date and is not asked; the trace shows it
  as open.
- The replay rate sets the batch time and so every wait after a click. Median batch time, record produced to
  committed, and Spark container memory (median / max), full profile: 50 per second 2.6 s, 3.1 to 5.6 s, 6.7 / 7.1 GB;
  100 per second 3.1 s, 3.1 to 5.8 s, 7.9 / 8.2 GB; 200 per second 5.2 s, 4.8 to 10.2 s, 9.7 / 10.0 GB.
  The promised model answer was applied 7.9 s (50), 5.3 and 8.3 s (100) and 8.9 and 9.0 s (200) after the
  record's commit. The demo runs at 100 per second ([../demo.md](../demo.md)).
- A text criterion that reads a whole family of records (any diagnosis, any visit) gets new facts with
  nearly every record of the patient, so its question is often out of date before it is asked. The scenario
  search promises such a question only when the patient has no narrower one.

## 7. Not verified

- macOS: nothing in this note has run on a Mac. The Spark image sets `JAVA_HOME=/usr/lib/jvm/java-21`, a
  link made at build time to the JDK folder of the build machine's architecture (`java-21-openjdk-amd64` or
  `java-21-openjdk-arm64`); it was rebuilt and checked on amd64 only, and a first run on an arm64 Mac is still
  needed.
- The live model has only run for one and three minutes (78 calls). A run of demo length, the spending cap
  being reached, and an API error in the middle of a run have not been exercised with the real model.
- More than 1,000 patients: the starting state, the scenario search (offline copies of up to 30 patients) and
  the memory numbers are for the 1,000-patient sample only.
- The pages: how they show these routes is described in [web.md](../web.md); they were not part of the
  measurements above.
