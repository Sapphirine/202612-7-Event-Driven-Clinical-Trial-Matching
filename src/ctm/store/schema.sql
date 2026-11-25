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
    PRIMARY KEY (batch_id, patient_id, src, seq)
);
CREATE INDEX IF NOT EXISTS status_changes_patient ON status_changes (patient_id, ts);
CREATE INDEX IF NOT EXISTS status_changes_trial ON status_changes (nct_id, ts);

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
    PRIMARY KEY (batch_id, patient_id, src, seq)
);
CREATE INDEX IF NOT EXISTS judge_requests_patient ON judge_requests (patient_id, ts);
CREATE INDEX IF NOT EXISTS judge_requests_criterion ON judge_requests (criterion_id);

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
    replaced_rows     bigint NOT NULL DEFAULT 0 -- rows of an earlier attempt that the retry deleted
);
