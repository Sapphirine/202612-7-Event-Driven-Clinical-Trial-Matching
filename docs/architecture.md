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
