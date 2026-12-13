# Architecture

The system keeps the match status of every (patient, trial) pair current while patient records stream in. It has an offline part that turns the trial registry into executable rules, and an online part that applies those rules to each patient as events arrive.

```mermaid
flowchart LR
  subgraph Offline
    REG["Registry snapshot"] --> SPLIT["Spark: parse, split criteria"]
    SPLIT --> CONV["Rule conversion (LLM)"]
    CONV --> RULES[("Rule set + dependency index")]
  end
  subgraph Online
    SYN["Patient events"] --> KAFKA["Kafka"]
    KAFKA --> STREAM["Spark Structured Streaming<br/>per-patient state, timers"]
    RULES --> STREAM
    STREAM --> PG[("PostgreSQL")]
    PG --> API["Read-only API + pages"]
    PG -. "open questions" .-> BRIDGE["Judge bridge (LLM)"]
    BRIDGE -. "answers" .-> KAFKA
    UPD["Daily trial updates"] --> TU["Trial-update consumer"]
    TU --> PG
  end
```

## Offline: from registry to rules

Spark reads the ClinicalTrials.gov snapshot (613,368 trials) into Parquet and splits each trial's eligibility text into single criteria (7.46M rows), each marked inclusion or exclusion (`jobs/01_ingest_trials.py`, `jobs/02_split_criteria.py`, splitting rules in `src/ctm/trials/split.py`). Splitting uses rules, not a model.

For the recruiting interventional trials of five chronic diseases (type 2 diabetes, hypertension, chronic kidney disease, asthma, COPD), an LLM converts each criterion into one record of the [rule format](design/rule_format.md) (`jobs/05_convert_criteria.py`, `src/ctm/convert/`). The model does not write codes: it picks them from a catalogue built from the codes that actually occur in the patient data. Every record is checked by a validator and repaired once if it fails. Identical criterion texts are converted once and cached. The result is 1,795 trials and 27,331 criteria.

## The rule format

Each criterion gets one status:

| Status | Meaning | How it is evaluated |
|---|---|---|
| `rule` | the records can decide it; a full rule, or a partial rule whose parts the records cannot check are marked `opaque` | by the engine, in three-valued logic (met, not met, unknown) |
| `text` | it needs reading, for example "other serious illness" | by the LLM judge, with a list of the data it depends on |
| `unobservable` | the data does not contain it (for example a lab Synthea does not produce) | always unknown |
| `human` | only a person can confirm it: consent, willingness, investigator judgement | always unknown, never sent to a model |
| `not_patient` | not a requirement on the patient | ignored |

A rule is a small expression tree over atoms such as age, sex, a condition, a medication, a lab value in a time window, a procedure or encounter count, with `and`, `or` and `not`. A missing value gives "unknown", not "not met", unless the criterion says otherwise. The full specification with worked examples is in [design/rule_format.md](design/rule_format.md).

A pair's status follows from its criteria: any failing criterion rules it out; otherwise it is a candidate with N items left to confirm, split by kind (waiting for the model, only a person can confirm, not in the data, part of a rule that cannot be checked, rule evaluated to unknown). The pages never say "eligible"; a candidate with nothing left to confirm is shown as "Candidate, 0 items left to confirm".

## Online: one step per patient

### Events and state

Patient records become one event table (`jobs/04_build_patient_events.py`): diagnoses starting or ending, lab results, medications starting or stopping, procedures, encounters, death. Records before 2016-11-01 form each patient's history; the 19.19M events from 2016-11-01 to 2026-11-01 are replayed into Kafka in time order (`jobs/07_replay_to_kafka.py`), keyed by patient. All events of one patient with the same timestamp form a batch and are processed together.

Each patient's state holds the start and end of diagnoses and medications, every lab result, procedure and encounter times, and the time of death, plus the current result of every tracked criterion. In the stream it is one compressed JSON value per patient in Spark's RocksDB state store. The state depends only on which events were received, not on their order; duplicate event ids are ignored.

### The candidate gate

A (patient, trial) pair is tracked only once the patient has one of the trial's diseases and matches its registered age range and sex, using only what is known at that moment. A patient who is too young enters on the right birthday. After death, all pairs are reported as ruled out once and then no longer tracked.

### The dependency index

Every criterion lists the data it depends on as keys such as `lab:LOINC:4548-4`, `cond:SNOMED:44054006` or `med:RxNorm:...`. For rules the keys are extracted from the expression; for text criteria the converter writes them. The index maps each key to the criteria that use it, with wildcards for a whole category (`cond:*`) or any event (`*`). When a batch arrives, the engine looks up the keys of its events and re-evaluates only the matching criteria of the patient's tracked pairs, each once per batch. Rules are evaluated before text criteria, and once a pair is ruled out its text criteria are not sent to the model (the cascade).

### Timers

Many results change with no new event: a birthday passes an age limit, a lab result leaves its six-month window, "diagnosed at least 12 months ago" becomes true. On every evaluation each atom reports the earliest moment it could change; the engine re-checks the expression from that moment until the result really differs and keeps the exact time. In the stream each patient has one Spark event-time timer, set to its next change time. When the watermark passes it, the patient is advanced and the due changes fire one by one at their exact times. Without timers these results go wrong (see [Experiment 2](experiments/2_consistency.md)).

### Streaming details

```mermaid
flowchart TB
  K["Kafka topic (1 partition, key = patient)"] --> R["Read micro-batch"]
  R --> G["Group by patient: transformWithState"]
  G --> E["Engine step: fire due timers, apply batch, re-evaluate affected criteria"]
  E --> S["Staging tables (COPY from executors)"]
  S --> M["One merge transaction per batch, batch id recorded"]
```

- One Kafka partition keeps one time-ordered log, so the global watermark is exact even when a backlog is read. Parallelism comes from the 48 state partitions of the stateful operator, not from Kafka partitions. Reading near the head of the log, four partitions give the same results.
- The watermark delay is 1 simulated second. Each message carries the size of its same-second batch, so a batch split across micro-batches is held in state until it is complete.
- Each micro-batch is written by executors into staging tables and merged in one transaction that also records the batch id. A batch that Spark re-runs after a crash is recognised and not written twice.
- The starting state on 2016-11-01 is computed by a batch job and loaded into the stream (`jobs/08_stream_match.py init-state`).

## The LLM judge loop

The engine never waits for a model. A text criterion without an accepted answer is "unknown (waiting for the model)", and the engine writes a request carrying a hash of the facts the criterion depends on.

```mermaid
sequenceDiagram
  participant S as Stream (engine)
  participant P as PostgreSQL
  participant B as Judge bridge
  participant J as Judge service
  S->>P: request (criterion, facts hash, fact view)
  B->>P: read open tasks, newest per (patient, criterion), closest pairs first
  B->>J: judge(requests)
  J-->>B: met / not met / unknown
  B->>P: store answer
  B->>S: answer message on the patient's key in Kafka
  S->>S: accept if facts hash is still current, else mark stale
```

- Answers travel on the same topic and key as the patient's events but carry no event time, so they never move the watermark and are never dropped as late. They take effect after the events queued before them.
- An answer is accepted only if the facts hash it carries equals the current one; otherwise the patient's data has changed and the answer is recorded as stale. Accepted answers are kept in the patient state, so the same question with the same facts is never asked twice, also across restarts.
- The bridge (`jobs/11_judge_bridge.py`) skips tasks already superseded by a newer request, orders the rest by how few items their pair has left, and can be capped per hour. For a finished replay it can also drain the latest request of each (patient, criterion) through the Batch API, with a budget check, a dry run, and resume after a crash.
- The judge service (`src/ctm/judge/`) answers from its cache first; if no relevant record exists it answers by rule (exclusion "not met", inclusion "unknown"); otherwise Claude Haiku 5.5 (adaptive thinking, low effort) answers. Sonnet 5.5 is reserved for re-checking answers that would rule a patient out and for audit samples. Every call is written to a spending ledger with a hard cap. A local model (Qwen3 8B through Ollama) can serve as the first tier.

## Trial updates

The registry changes daily. `scripts/fetch_trial_updates.py` fetches each day's changed studies, and a separate consumer (`jobs/13_trial_updates.py`, `src/ctm/trialupd/`) reads them from their own Kafka topic with Spark Structured Streaming. It classifies each trial version (new, changed, same as the base rule set, unchanged, left scope, out of scope), takes each criterion's rule from the base rule set, then from the conversion cache, and otherwise marks it "not yet converted" (pending for every pair). New and changed trials are matched against a snapshot of every patient's state at the end of the replay window. Results go to their own tables in one transaction per micro-batch. Updated trials are not part of the per-patient stateful operator, so later time-driven changes for them are not followed.

## Store

`src/ctm/store/schema.sql`, created with `python -m ctm.store.apply`. One schema per run.

| Table | One row is |
|---|---|
| `pair_status` | the current status of a pair: status, items left by kind, the criteria that rule it out with evidence |
| `status_changes` | a change of status or items left: simulated time, from and to, trigger (event, timer, answer), causing event |
| `judge_requests`, `judge_tasks`, `judge_latest` | a question to the model; a distinct (criterion, facts hash) with its fact view and answer; the latest request per (patient, criterion) |
| `judge_answers`, `judge_deliveries` | what the stream did with each answer message; answers sent to Kafka |
| `batch_metrics`, `sink_batches` | per micro-batch: input, evaluations, requests, stage times, latency; merged batch ids |
| `trials`, `criteria`, `patients` | reference data |
| `trial_versions`, `trial_criteria`, `pair_changes`, `update_log`, `tu_batches` | the trial-update consumer's output |

## API and pages

`jobs/12_serve.py` starts a FastAPI service bound to 127.0.0.1:8893 with a read-only database connection and a 5-second statement timeout; the schema to read is a setting. It serves three pages in plain HTML, CSS and JavaScript (`web/`):

- **Dashboard**: simulated clock, throughput, latency, pairs by status, recent status changes and the record that caused each. It polls every 2 seconds.
- **Patient page**: records over time and each trial as "Ruled out" (with the value, time and threshold that ruled it out) or "Candidate, N items left to confirm".
- **Query page**: trials with their candidate patients and how the candidate list changes by month, plus registry statistics.

Answers from a test judge are marked on every page as test answers.

## Live demo mode

On a stored run nothing moves on the pages, and the model answers were made in bulk earlier. The live mode
replays the 1,000-patient sample through Kafka and Spark while the pages watch, lets the presenter send records
for one patient from the page, and answers free-text questions while the stream runs. How to run it is in
[demo.md](demo.md); measurements are in [validation.md](validation.md#live-demo).

### What `scripts/demo_live.py start` runs

| Step | What `start` does | First start | Later starts |
|---|---|---|---|
| checks | the same function as `preflight`: Docker reachable, `ctm-kafka` and `ctm-postgres` healthy, the Spark image, the rule set and processed data, `web_dev.events`, no other Spark job, the profile's memory need available in the Docker VM and on the host (Windows and Linux only; a "skipped" line elsewhere), an existing checkpoint made with the profile's number of state partitions, the port free, at least 90 GiB free on the data drive; any FAIL line stops `start` | yes | yes |
| topic | `patient-events-live`, one partition | created | kept |
| starting state | `jobs/08_stream_match.py init-state` for the 1,000-patient sample, rules `full_a_conv3`, asynchronous judging, latest requests only, schema `stream_live` (always `local[8]` and a 4 GB driver, whatever the profile) | about 50 s | kept |
| stream | container `ctm-stream-live`: one Spark job with the profile's settings, at most 50,000 messages per batch, trigger "0 seconds"; the profile is recorded in `data/processed/demo_live/state.json` | started | resumes from its checkpoint |
| tick | one second before the replay window, after batch 0 | sent | not again |
| producer | `demo_live.py produce`: the replay at `--rate` events per second; also writes the records sent from the page into the topic and appends one memory sample per minute to `measurements/memory_<time>.jsonl` | started | continues from its saved position |
| judge | `scripts/demo_live_judge.py` in the `--judge` mode | started | started if not running; a worker in the other mode is switched |
| web | `jobs/12_serve.py --schema stream_live --events-schema web_dev --rules full_a_conv3 --topic patient-events-live --demo-controls --port <port>`; waits until the scenarios are computed | started | started if not running |

The names are fixed: schema `stream_live`, topic `patient-events-live`, run folder and checkpoint `live`.
`stop` writes stop files for the producer and the judge, ends the process trees that `start` recorded, stops
the stream after its running batch (`docker kill --signal TERM`), and then checks that none of them is left.
`reset` (only after `stop`) drops schema `stream_live`, deletes topic `patient-events-live`, removes the run
folder `live` and the runtime files under `data/processed/demo_live/`; measurement records in
`data/processed/demo_live/measurements/` stay. No other schema, topic or checkpoint is touched.

The partition count does not change results (the operator works per patient, and all of a patient's records
go to one partition in log order), but Spark keeps the checkpoint's count whatever the option says. `start`
therefore refuses (FAIL line `checkpoint`) when the existing `live` checkpoint has another count than the
profile.

`demo_live.py memory` reads, without starting or changing anything: the stream container's total
(`docker stats`) and, by process, the JVM (resident size, and its heap and non-heap from a note the stream
writes every 10 s), RocksDB (Spark's state metric of the newest batch), the Python workers, the PySpark daemon
and the driver's Python process; the totals of `ctm-kafka` and `ctm-postgres`; MemTotal, MemAvailable and
Cached of the Docker VM; the host's available memory (on Windows also the VM process's working set).

### Pipeline and demo routes

`GET /api/pipeline` is always available, read-only and cached for about one second:

| Block | Fields | Source |
|---|---|---|
| `mode` | `live` while batches are committed (the newest less than 30 s old), else `stored` | `batch_metrics` |
| `kafka` | `topic`, `end_offset`, `read_offset`, `lag` | Kafka high watermark; the newest batch's end offset |
| `stream` | `batch_id`, `batch_events`, `batch_ms`, `committed_at`, `events_per_s` (last 60 s) | `batch_metrics` |
| `store` | `schema`, `pairs`, `last_write_at` | `pair_status`, `batch_metrics` |
| `judge` | `mode` (`off`, `stub`, `live`), `model`, `pending`, `answered_last_min`, `spent_usd`, caps, `running`, `stopped_at`, `stop_reason`, `phase` (`answering`; `demo_only`: background allowance used, sent records still answered; `stopped`), `errors`, `last_error`; a stopped worker keeps the mode and model of its last run | the judge worker's status file; `judge_tasks` |

A block the service cannot read is `null`.

The demo routes exist only with `--demo-controls` (`start` sets it). Without the flag they answer 404 and the
service is exactly as read-only as on a stored run.

- `GET /api/demo/scenarios`: one object per prepared record with `id`, `kind` (`rule_out`, `fewer_items`,
  `model_question`), `patient_id`, `nct_id`, `title`, `description`, `checked_at_sim`, and
  - `record`: `{type, label, code_system, code, value, unit}`; `type` is `diagnosis`, `drug`, `procedure`,
    `visit` or `lab`; `value` and `unit` only for a lab;
  - `expect`: `{from_status, to_status, from_items_left, to_items_left, criterion_id, criterion_text}`, with
    raw statuses (`eligible`, `possible`, `ineligible`); for `model_question` the pair keeps its status and the
    effect is the question for `criterion_id`.

  While the first list is being computed the route answers 202 with `[]` and `Retry-After: 2`; 503 only if
  computing it failed.
- `POST /api/demo/events {scenario_id}`: sends the scenario's record; returns `{event_id, produced_at, offset,
  ts, scenario_id, patient_id, nct_id, title, description, replaced}`. It writes one Kafka record and nothing
  to the database.
- `GET /api/trace/{event_id}`: `{event_id, scenario_id, patient_id, nct_id, stages: [{name, at, detail}],
  batch_id, batch_events, offset_first, offset_last, step_ms, rules_selected_tracked, n_status_changes,
  n_model_questions, rules_checked, rules_selected_by_index, rules_total, evaluations, status_changes,
  model_questions, consequence: {promised, happened, detail}, timings}`. Stages: produced, read by Spark
  (batch and offsets), evaluated (rules the dependency index selected, of all rules, and the evaluations run),
  committed, and per model question: asked, answered, applied. The plain number fields are `null` until the
  stream has read the record.

Every time in these routes is ISO 8601 UTC with milliseconds and a `Z`; simulated times (`checked_at_sim`,
`ts`, `status_changes[].ts`) use the same format.

### Prepared records (scenarios)

Nothing is hard-coded. When the service starts, a background thread (`ctm.stream.scenarios`):

1. takes up to 30 patients of `stream_live` with at least two candidate pairs (fewest items left first);
2. rebuilds each patient's state offline with the stream's own code: the starting state from the history,
   then every replayed event up to the producer's current simulated time, then the clock moved there;
3. makes candidate records from the criteria of the patient's candidate trials: a code the criterion reads
   (diagnosis, drug, procedure, visit type) or a lab value just inside or outside its bounds;
4. applies each candidate record to a copy of the state and keeps it if a candidate pair is ruled out
   (`rule_out`), keeps fewer items left (`fewer_items`), or a free-text criterion of a pair that is still a
   candidate gets new facts and so a question for the model (`model_question`);
5. keeps one scenario per kind and patient, two patients per kind (six scenarios), and leaves out records that
   cannot fit the patient (pregnancy for a male patient and the like).

The replay moves about one simulated day per second, so a record that ruled a pair out two minutes ago may do
nothing now. Every scenario is therefore checked again just before it is sent, at the then current simulated
time. If it no longer holds, another record of the same kind is searched for the same patient and sent instead
(`replaced: true`); if there is none, the request is refused (409) and the scenario leaves the list. The list
is also re-checked every 60 s in the background.

### Keeping a sent record inside the stream's ordering rules

The topic has one partition. Spark drops a row whose event time is below the watermark (the newest event time
of earlier batches minus 1 s); a burst (one patient, one second) is applied once all its messages have arrived.
A record stamped with an older time than records already in the topic can be dropped as late; one stamped later
than the replay moves the watermark ahead, and the replay's own next events are then dropped.

The web service therefore does not write the record itself. It hands it to the paced producer (a request file
in `data/processed/demo_live/inject/`), and the producer writes it between two seconds of the replay, stamped
with the second whose events were all just sent, as a burst of one with an event id `demo-...`. In the log it
sits where an event of that second would, so it is never late and never moves the watermark past the replay.
The producer waits for Kafka's acknowledgement and returns the offset. If the producer is not running (the
replay has ended), nothing else writes events, so the service stamps the record with the last replayed second
and writes it itself.

### Judging while the stream runs

`scripts/demo_live_judge.py` (logic in `ctm.judge.live`) asks pending free-text questions one at a time with
ordinary (non-batch) calls and sends each answer back through the same path as the bulk drain (`judge_tasks`,
an answer message on the patient's key, `judge_deliveries`); the stream applies it and records it in
`judge_answers`.

- **Order.** The promised question of each record sent from the page since the worker started, then the other
  questions those records opened (newest record first), then candidate pairs with the fewest items left.
  Questions of patients with a record in the last seven simulated days come last: such a patient often gets
  another record before the answer arrives, and the answer is then stale.
- **Latency of the promised question.** A question needs two trips through the stream: the fact view (the
  worker asks the stream for the facts behind the criterion) and the answer. When a model-question record is
  sent, the web service predicts the facts hash the stream will give the promised question and logs it; the
  worker reads the log every 0.25 s and asks for that fact view at once, so the stream usually answers it in
  the same micro-batch as the record. The worker never waits for fact views inside a step, and a running step
  stops after its current question when a new sent record shows up.
- **No repeats.** A question is a (criterion, facts hash) pair and is never asked twice: the key is written to
  `asked_<mode>.jsonl` before the call, and answered tasks are not selected again.
- **Stub mode** (default): no model call and no cost; the answer is the deterministic stub verdict, model
  `stub-live-v1`. The pages mark every `stub*` model as a stub.
- **Live mode**: Claude Haiku 5.5 with the settings of the stored runs (adaptive thinking, effort low,
  max_tokens 2000, the same prompt version, the no-facts shortcut), through the spending ledger's guard.
- **Caps.** `--max-usd` (more than 1.00 is refused), `--max-requests`, `--rate` (default 1 call per second).
  The spent amount plus the next call's worst case must stay within `--max-usd`; the ledger guard is also set
  to the ledger total at start plus `--max-usd`. At the first cap reached the worker stops and reports why in
  `judge.stop_reason`.
- **Reserve for sent records.** `--demo-reserve` calls (default 40) and `--demo-reserve-usd` (default 0.05) of
  the caps are kept for promised questions. Every other question is paced at `--background-per-min` (default 6)
  and stopped before the reserve; the worker then keeps answering promised questions (`judge.phase`
  `demo_only`) until the full caps.
- **Failed calls.** One attempt per SDK call with a 30 s timeout; the worker retries a connection error,
  timeout, HTTP 408/409/429 or 5xx twice, after 1 s and 2 s (or the API's `retry-after`, at most 10 s). If it
  still fails, the question stays open and is selected again after 30 s. An authentication, permission or
  billing error or a missing key stops the worker; any other error skips that one question, and five in a row
  stop the worker. Failed calls are not written to the ledger.
- Questions whose facts are empty take the no-facts shortcut (no call) and do not count toward the caps.

The expected cost per question (mean tokens of the stored runs at Haiku 5.5 ordinary prices) is about
US$0.00023, at most US$0.00114 when a call uses all 2,000 output tokens; with the default caps one run can never
spend more than US$0.34, and the guard stops it at `--max-usd` in any case.

### Trace rows in the stream

The matching behaviour is unchanged. Additions, all limited to records whose event id starts with `demo-`:

- `ctm.stream.processor`: before and after applying a burst that holds a demo record, it notes the record's
  dependency keys, how many criteria the dependency index selects for them (and how many of those belong to
  trials the patient is tracked for), the evaluations run, the status changes and judge requests the burst
  made, and the time spent; one `trace` output row per such burst.
- `ctm.store` (`schema.sql`, `staging.py`): table `event_traces` and its staging table; trace rows are merged in
  the same transaction as the batch. Schemas made before these tables existed are not affected.
- `ctm.stream.replayer.Replayer`: two optional hooks, `on_second` (between two seconds) and `should_stop`.

## Code map

| Path | Content |
|---|---|
| `src/ctm/trials/` | registry ingest, criterion splitting |
| `src/ctm/patients/` | Synthea CSV to events, code vocabulary |
| `src/ctm/rules/`, `src/ctm/state/`, `src/ctm/match/` | rule format and validator, patient state, engine (index, timers, cascade) |
| `src/ctm/convert/` | rule conversion with the LLM |
| `src/ctm/judge/` | judge service, batch judging, ranking |
| `src/ctm/replay/` | offline replay and baseline counting |
| `src/ctm/stream/`, `src/ctm/store/` | Kafka replayer, Spark job, bridge, PostgreSQL schema and sink |
| `src/ctm/trialupd/` | trial-update consumer |
| `src/ctm/api/`, `web/` | read-only API and pages |
| `src/ctm/analysis/` | registry-wide statistics |
