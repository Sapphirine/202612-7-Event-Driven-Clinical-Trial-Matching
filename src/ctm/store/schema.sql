-- Schema of the streaming results (PostgreSQL 18). Applied by `python -m ctm.store.apply`
-- inside a schema chosen at apply time (default "stream"); objects are not schema-qualified.
-- Version 1. Every statement is idempotent (IF NOT EXISTS), so applying twice is harmless.
--
-- Simulated times are timestamptz (UTC). Rows written by the initial-state job have batch_id = -1.

CREATE TABLE IF NOT EXISTS schema_version (
    version     int PRIMARY KEY,
    applied_at  timestamptz NOT NULL DEFAULT now()
);

-- Static reference data (written by the initial-state job) ---------------------------------

CREATE TABLE IF NOT EXISTS trials (
    nct_id      text PRIMARY KEY,
    title       text,
    min_age     real,
    max_age     real,
    sex         text,
    diseases    text[]
);

CREATE TABLE IF NOT EXISTS criteria (
    criterion_id    text PRIMARY KEY,
    nct_id          text NOT NULL,
    polarity        text,                 -- inclusion | exclusion | unknown
    status          text,                 -- rule | text | human | unobservable | not_patient
    time_sensitive  boolean,
    depends_on      text[],
    text            text
);
CREATE INDEX IF NOT EXISTS criteria_nct ON criteria (nct_id);

CREATE TABLE IF NOT EXISTS patients (
    patient_id  text PRIMARY KEY,
    cohort      text,
    sex         text,
    birth_date  date,
    death_date  date
);

-- Current status of every (patient, trial) pair ever tracked (upsert) -----------------------
-- failed_criteria:  [[criterion_id, result_status, [evidence...]], ...]   why the pair is ruled out
-- pending_criteria: [[criterion_id, kind], ...]                            what is left to confirm
-- breakdown:        {kind: n} over pending criteria; kinds: text (waits for the judge), human,
--                   data_missing (unobservable), rule_unknown, partial_rule, unclear_polarity
-- tracked = false: the pair was dropped (patient died; last status ineligible).

CREATE TABLE IF NOT EXISTS pair_status (
    patient_id        text NOT NULL,
    nct_id            text NOT NULL,
    cohort            text,
    status            text NOT NULL,      -- eligible | possible | ineligible
    blocking          int,
    failed            int,
    pending           int,
    to_confirm        int,
    opaque_pending    int,
    deceased          boolean,
    tracked           boolean NOT NULL,
    breakdown         jsonb,
    failed_criteria   jsonb,
    pending_criteria  jsonb,
    pending_evidence  jsonb,              -- {criterion_id: [evidence...]} for pending rule items (rule_unknown,
                                          -- partial_rule): why the rule cannot decide yet (at most 3 each)
    sim_ts            timestamptz,        -- the patient's simulated clock when this row was written
    last_change_ts    timestamptz,        -- simulated time of the last status change
    batch_id          bigint NOT NULL,
    updated_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (patient_id, nct_id)
);
CREATE INDEX IF NOT EXISTS pair_status_trial ON pair_status (nct_id, status);

-- Every status change (append-only; idempotent by (batch_id, patient_id, src, seq)) ----------

CREATE TABLE IF NOT EXISTS status_changes (
    batch_id       bigint NOT NULL,
    patient_id     text NOT NULL,
    src            char(1) NOT NULL,      -- b = initial state, i = input rows, t = timer
    seq            int NOT NULL,
    cohort         text,
    nct_id         text NOT NULL,
    ts             timestamptz NOT NULL,  -- simulated time of the change
    from_status    text,
    to_status      text,
    from_blocking  int,
    to_blocking    int,
    to_confirm     int,
    trigger        text,                  -- initial_load | admission | event | timer
    criteria       text,                  -- criteria whose result changed, '|'-separated
    event_id       text,                  -- the event that touched the first changed criterion
    event_kind     text,
    event_code     text,
    answer_grp     bigint,                -- trigger answer: the group of answers applied in that call
                                          -- (judge_answers.grp, with patient_id unique)
    answer_requests text,                 -- trigger answer: request ids of the applied answers of this
                                          -- change's criteria, '|'-separated
    PRIMARY KEY (batch_id, patient_id, src, seq)
);
CREATE INDEX IF NOT EXISTS status_changes_patient ON status_changes (patient_id, ts);
CREATE INDEX IF NOT EXISTS status_changes_trial ON status_changes (nct_id, ts);
CREATE INDEX IF NOT EXISTS status_changes_ts ON status_changes (ts);
ALTER TABLE status_changes ADD COLUMN IF NOT EXISTS answer_grp bigint;
ALTER TABLE status_changes ADD COLUMN IF NOT EXISTS answer_requests text;

-- Every judge (LLM) request of a text criterion (append-only) --------------------------------

CREATE TABLE IF NOT EXISTS judge_requests (
    batch_id      bigint NOT NULL,
    patient_id    text NOT NULL,
    src           char(1) NOT NULL,
    seq           int NOT NULL,
    nct_id        text NOT NULL,
    criterion_id  text NOT NULL,
    ts            timestamptz NOT NULL,   -- simulated time of the request
    trigger       text,                   -- initial_load | admission | event | timer
    facts_hash    text,                   -- SHA-1 of the patient facts the criterion depends on
    request_id    text,                   -- async judging: the contract's request id
    criterion_kind text,                  -- async judging: inclusion | exclusion
    PRIMARY KEY (batch_id, patient_id, src, seq)
);
CREATE INDEX IF NOT EXISTS judge_requests_patient ON judge_requests (patient_id, ts);
CREATE INDEX IF NOT EXISTS judge_requests_criterion ON judge_requests (criterion_id);
-- schemas created before async judging get the two columns here
ALTER TABLE judge_requests ADD COLUMN IF NOT EXISTS request_id text;
ALTER TABLE judge_requests ADD COLUMN IF NOT EXISTS criterion_kind text;
CREATE INDEX IF NOT EXISTS judge_requests_task ON judge_requests (criterion_id, facts_hash);
CREATE INDEX IF NOT EXISTS judge_requests_pc ON judge_requests (patient_id, criterion_id);

-- Asynchronous judging ------------------------------------------------------------------------
-- judge_tasks: one row per distinct (criterion, facts hash) the operator asked about. The sink inserts it
-- (ON CONFLICT DO NOTHING, in the batch transaction) with the fact view of the first request; the bridge
-- (jobs/11_judge_bridge.py) judges open tasks and stores the answer here. Every request with the same
-- (criterion_id, facts_hash) gets this answer (fan-out through judge_requests).

CREATE TABLE IF NOT EXISTS judge_tasks (
    criterion_id    text NOT NULL,
    facts_hash      text NOT NULL,
    nct_id          text,
    criterion_kind  text,                 -- inclusion | exclusion (polarity, the verdict is about the text)
    facts_z         bytea,                -- the fact view (zlib-compressed JSON, ctm.match.facts.fact_view)
    n_facts         int,
    first_batch     bigint,
    first_ts        timestamptz,          -- simulated time of the first request
    created_at      timestamptz NOT NULL DEFAULT now(),
    status          text NOT NULL DEFAULT 'open',   -- open | answered | superseded (a newer request of the
                                                    -- same patient and criterion exists: never judged)
    verdict         text,                 -- met | not_met | unknown
    confidence      real,
    tier            text,                 -- local | cloud | cache
    model           text,
    evidence        text,
    prompt_version  text,
    latency_ms      bigint,
    cost_usd        double precision,
    answered_at     timestamptz,          -- wall clock (judging service)
    stored_at       timestamptz,          -- wall clock (bridge wrote the answer)
    PRIMARY KEY (criterion_id, facts_hash)
);
CREATE INDEX IF NOT EXISTS judge_tasks_open ON judge_tasks (created_at) WHERE status = 'open';
-- batch drain (jobs/11 --judge-batch): the fact view fetched from the operator at drain time
-- (view_status current | stale | untracked) and the chunk the task was sent in
ALTER TABLE judge_tasks ADD COLUMN IF NOT EXISTS view_status text;
ALTER TABLE judge_tasks ADD COLUMN IF NOT EXISTS chunk_id bigint;
CREATE INDEX IF NOT EXISTS judge_tasks_chunk ON judge_tasks (chunk_id);

-- judge_latest: the newest request per (patient, criterion), upserted by the sink (a later batch, or a later
-- row of the same batch, wins). This is what a "latest only" judge needs; it stays small (one row per
-- (patient, criterion) ever asked) even when judge_requests (every request) is not written.
CREATE TABLE IF NOT EXISTS judge_latest (
    patient_id      text NOT NULL,
    criterion_id    text NOT NULL,
    nct_id          text,
    facts_hash      text,
    request_id      text,
    criterion_kind  text,
    ts              timestamptz,          -- simulated time of the request
    trigger         text,
    batch_id        bigint NOT NULL,
    src             char(1) NOT NULL,
    seq             int NOT NULL,
    PRIMARY KEY (patient_id, criterion_id)
);
CREATE INDEX IF NOT EXISTS judge_latest_task ON judge_latest (criterion_id, facts_hash);

-- judge_drain_pairs: the candidate pairs when a round drain (--one-per-pair) first started; pending tasks of
-- these pairs that a later answer rules out are counted as skipped_ruled_out
CREATE TABLE IF NOT EXISTS judge_drain_pairs (
    patient_id  text NOT NULL,
    nct_id      text NOT NULL,
    PRIMARY KEY (patient_id, nct_id)
);

-- judge_chunks: one row per chunk the batch drain sent to the judge (membership: judge_tasks.chunk_id).
-- status: sent (judge called, answers not stored yet) | answered | delivered
CREATE TABLE IF NOT EXISTS judge_chunks (
    chunk_id      bigint PRIMARY KEY,
    label         text,
    n_tasks       int,
    n_requests    int,
    est_usd       double precision,
    status        text NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    answered_at   timestamptz,
    delivered_at  timestamptz,
    n_answers     int,
    n_delivered   int
);

-- judge_deliveries: an answer message produced to Kafka for one request (written by the bridge after the
-- producer flushed). A restarted bridge sends what is answered and not delivered; a request delivered twice
-- (crash between flush and insert) is harmless: the engine drops the second copy (answers_duplicate).
CREATE TABLE IF NOT EXISTS judge_deliveries (
    request_id    text PRIMARY KEY,
    patient_id    text NOT NULL,
    criterion_id  text NOT NULL,
    facts_hash    text NOT NULL,
    produced_at   timestamptz NOT NULL DEFAULT now()
);

-- judge_answers: what the operator did with every answer message (append-only, idempotent by batch like
-- status_changes). outcome: applied | stale | duplicate | untracked. after_bursts / at: where the answer
-- landed in the patient's history (the schedule an offline replay needs to reproduce the stream).
CREATE TABLE IF NOT EXISTS judge_answers (
    batch_id      bigint NOT NULL,
    patient_id    text NOT NULL,
    src           char(1) NOT NULL,
    seq           int NOT NULL,
    nct_id        text,
    criterion_id  text NOT NULL,
    request_id    text,
    facts_hash    text,
    outcome       text NOT NULL,
    at            timestamptz,            -- the patient's simulated clock when applied
    after_bursts  int,                    -- bursts the operator had applied to the patient before it
    grp           bigint,                 -- answers applied in one call share it (offset of the first)
    kafka_offset  bigint,
    kafka_ts      timestamptz,            -- when the bridge produced it
    verdict       text,
    tier          text,
    model         text,
    answer        jsonb,
    PRIMARY KEY (batch_id, patient_id, src, seq)
);
CREATE INDEX IF NOT EXISTS judge_answers_request ON judge_answers (request_id);
CREATE INDEX IF NOT EXISTS judge_answers_patient ON judge_answers (patient_id, criterion_id);
ALTER TABLE pair_status ADD COLUMN IF NOT EXISTS pending_evidence jsonb;

-- One row per micro-batch (and one for the initial state, batch_id = -1) ---------------------

CREATE TABLE IF NOT EXISTS batch_metrics (
    batch_id          bigint PRIMARY KEY,
    query_name        text,
    started_at        timestamptz,        -- wall clock, foreachBatch entered
    committed_at      timestamptz,        -- wall clock, sink transaction committed
    input_rows        bigint,             -- events handed to the operator (after Spark's late filter)
    events_applied    bigint,
    bursts            bigint,
    keys              bigint,             -- patient calls (input + timer)
    timer_calls       bigint,
    evals_rule        bigint,
    evals_text        bigint,
    evals_unobservable bigint,
    evals_human       bigint,
    judge_requests    bigint,
    status_changes    bigint,             -- change rows (all triggers)
    pair_rows         bigint,
    timers_fired      bigint,             -- engine criterion timers fired
    late_bursts       bigint,
    duplicates        bigint,
    pending_events    bigint,             -- events waiting for the rest of their burst
    state_rows        bigint,             -- from the query progress (listener)
    rows_dropped_by_watermark bigint,     -- from the query progress (listener)
    sim_ts_max        timestamptz,
    watermark         timestamptz,
    collect_ms        bigint,             -- Kafka read + shuffle + stateful step (Spark job of the batch)
    sink_ms           bigint,             -- PostgreSQL writes
    batch_ms          bigint,             -- whole trigger (listener)
    python_step_ms    bigint,             -- sum over keys of time inside the processor (all workers)
    latency_p50_ms    bigint,             -- Kafka message timestamp -> commit, over the batch's events
    latency_p95_ms    bigint,
    latency_max_ms    bigint,
    latency_hist      jsonb,              -- {latency ms (2 significant digits): events}
    counters          jsonb,
    progress          jsonb,
    attempts          int NOT NULL DEFAULT 1,  -- > 1: the batch was executed again (after a crash)
    replaced_rows     bigint NOT NULL DEFAULT 0, -- rows of an earlier attempt that the retry deleted
    answers_applied   bigint,             -- async judging: answer messages accepted in this batch
    answers_stale     bigint              -- async judging: answer messages dropped as stale
);
-- schemas created before these columns existed
ALTER TABLE batch_metrics ADD COLUMN IF NOT EXISTS answers_applied bigint;
ALTER TABLE batch_metrics ADD COLUMN IF NOT EXISTS answers_stale bigint;

-- Parallel sink (ctm.store.staging) ----------------------------------------------------------------
-- Every Spark task writes its partition's output rows into these UNLOGGED staging tables (one transaction per
-- task, keyed by batch and partition, so a retried task replaces its own rows); the driver then merges the
-- batch into the real tables in ONE transaction that also inserts the batch into sink_batches. A batch already
-- in sink_batches is not merged again (its staging rows are discarded): a batch Spark re-runs after a crash
-- between that commit and its own checkpoint commit changes nothing.

CREATE TABLE IF NOT EXISTS sink_batches (
    batch_id      bigint PRIMARY KEY,
    merged_at     timestamptz NOT NULL DEFAULT now(),
    staged_rows   bigint,
    skipped_reruns int NOT NULL DEFAULT 0  -- times Spark ran the batch again after it was merged
);

CREATE UNLOGGED TABLE IF NOT EXISTS stg_changes (LIKE status_changes INCLUDING DEFAULTS);
ALTER TABLE stg_changes ADD COLUMN IF NOT EXISTS part int;
CREATE UNLOGGED TABLE IF NOT EXISTS stg_judge (LIKE judge_requests INCLUDING DEFAULTS);
ALTER TABLE stg_judge ADD COLUMN IF NOT EXISTS data bytea;
ALTER TABLE stg_judge ADD COLUMN IF NOT EXISTS part int;
ALTER TABLE stg_judge ADD COLUMN IF NOT EXISTS n_facts int;
ALTER TABLE stg_judge ADD COLUMN IF NOT EXISTS ord int;
CREATE UNLOGGED TABLE IF NOT EXISTS stg_answers (LIKE judge_answers INCLUDING DEFAULTS);
ALTER TABLE stg_answers ADD COLUMN IF NOT EXISTS part int;
CREATE UNLOGGED TABLE IF NOT EXISTS stg_pairs (LIKE pair_status INCLUDING DEFAULTS);
ALTER TABLE stg_pairs ADD COLUMN IF NOT EXISTS src char(1);
ALTER TABLE stg_pairs ADD COLUMN IF NOT EXISTS seq int;
ALTER TABLE stg_pairs ADD COLUMN IF NOT EXISTS part int;
CREATE UNLOGGED TABLE IF NOT EXISTS stg_views (
    batch_id     bigint,
    part         int,
    criterion_id text,
    facts_hash   text,
    facts_z      bytea,
    view_status  text,
    n_facts      int,
    ord          int
);
-- Live demo traces: one row per burst that contained a record sent by the demo controls (event id prefix
-- "demo-"); written in the batch transaction like status_changes. payload: the keys of the burst, criteria the
-- dependency index selected (of all, of the patient's tracked ones), evaluations run, status changes and judge
-- requests the burst caused, wall time (ctm.stream.processor, "Demo traces"). Other bursts write nothing here.
CREATE TABLE IF NOT EXISTS event_traces (
    batch_id    bigint NOT NULL,
    patient_id  text NOT NULL,
    src         char(1) NOT NULL,
    seq         int NOT NULL,
    event_id    text NOT NULL,
    ts          timestamptz,                  -- simulated time of the burst
    payload     jsonb,
    PRIMARY KEY (batch_id, patient_id, src, seq)
);
CREATE INDEX IF NOT EXISTS event_traces_event ON event_traces (event_id);
CREATE UNLOGGED TABLE IF NOT EXISTS stg_traces (LIKE event_traces INCLUDING DEFAULTS);
ALTER TABLE stg_traces ADD COLUMN IF NOT EXISTS part int;

CREATE UNLOGGED TABLE IF NOT EXISTS stg_stats (
    batch_id     bigint,
    part         int,
    counters     jsonb,
    kts          bigint[],
    sim_max      bigint,
    n_rows       bigint,
    n_changes    bigint,
    n_judge      bigint,
    n_pairs      bigint
)
