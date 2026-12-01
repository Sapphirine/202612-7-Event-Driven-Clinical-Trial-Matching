# Web: read-only API and three pages (result 08)

Written 2026-11-24 to 25; second version on the 25th (uses the new columns added by stream processing, marks stub answers, times with real data for all patients).
Code: `src/ctm/api/` (FastAPI), `web/` (pages, plain HTML/CSS/JS, no build step), `jobs/12_serve.py` (startup),
`scripts/web_*.py` (snapshot, event loading, timing, full-scale test data); tests in `tests/api/`.

## 1. Conclusions first

- All three pages are done and were clicked through in a real browser, against both schemas (`web_dev`: 1,000 patients; `stream_demo_async`: all 22,901 patients):
  **dashboard** (auto-refresh), **patient page**, **query page** (trials + trial-registry statistics). The top of every page has one line of notice: synthetic patients, research prototype, not medical advice.
  "eligible" never appears on a page: a (patient, trial) pair has only two labels, "Ruled out" and "Candidate — N to confirm" (the engine's `eligible` is shown as "Candidate — 0 to confirm").
- **Stub answers are clearly marked**: whenever an answer comes from the test stub (model name `stub-v1`), every answer, every change caused by an answer, and every count affected by answers has a yellow, diagonally striped
  "TEST ANSWER · NOT A MODEL" badge next to it; when all answers in a schema are stubs, the top of every page gets one more yellow bar: "All model answers in schema … are TEST ANSWERS from the deterministic stub (stub-v1), not a language model".
  Right now all answers in `stream` and `stream_demo_async` are stubs, so every page of both schemas shows this yellow bar.
- The API is read-only: the connection sets `default_transaction_read_only = on` and a 5-second statement timeout, and it binds only to 127.0.0.1 (setting any other address raises an error).
- Development uses its own schema `web_dev` (a snapshot copied from `stream`, `scripts/web_snapshot.py`, 3 seconds). Which schema to use is a setting;
  `--schema stream` / `stream_demo_async` / `stream_demo` can all be read directly. An old schema missing new columns, or a new schema with extra columns or tables, does not matter (the code first checks which columns exist in the catalog).
- The core scenario of the patient page: "a new lab result comes in → this pair goes from candidate to ruled out → here is the rule, here is the value, here is the threshold". Example (`web_dev`): patient `1e585f81`,
  trial NCT07644364, exclusion criterion exc:4, evidence "LDL cholesterol = 200.9 mg/dL (2026-10-07)", compared against "the most recent LDL cholesterol value is >= 180 mg/dL".
- Speed (Section 4): with 1,000 patients, patient detail p95 was 100.0 ms and max 106 ms (measured in the first version); all other calls had p95 under 60 ms.
  On real data for all 22,901 patients (`stream_demo_async`, 580,000 status changes, 134,000 pairs, 840,000 requests), apart from the first dashboard computation (173 ms),
  every call had p95 under 50 ms and max 66 ms. All are within the 300 ms target.

## 2. How to run

```powershell
# 1. Copy the current stream results into web_dev (writes only web_dev; can be re-run; the events table is not touched)
.venv\Scripts\python scripts\web_snapshot.py
# 2. Load these patients' events into web_dev.events (1,000 patients: 1.1 million rows, 51 seconds, 362 MB)
.venv\Scripts\python scripts\web_load_events.py
# 3. Start (default schema web_dev, port 8893)
.venv\Scripts\python jobs\12_serve.py
#    Read the tables written by stream processing directly (read-only):
.venv\Scripts\python jobs\12_serve.py --schema stream_demo_async --events-schema web_dev --port 8894
```

Open http://127.0.0.1:8893/ (dashboard), `/patient`, `/query`; the API docs are at `/api/docs`.
Settings can also come from environment variables: `CTM_WEB_SCHEMA`, `CTM_WEB_EVENTS_SCHEMA`, `CTM_WEB_PORT`. The database connection reads `.env` (same as `ctm.stream.config.pg_dsn`).

No new dependencies: FastAPI, uvicorn, httpx, psycopg, pyarrow and python-dotenv were already in `requirements.txt`. The pages use no external libraries; the charts are hand-drawn SVG.

## 3. What each page shows

### 3.1 Dashboard `/`

| Block | Content | Data source |
|---|---|---|
| Top row of 6 numbers | Simulated clock; events processed; events per second (last 10 batches, whole run); latency p50 / p95 of the latest batch (Kafka write → database commit) and batch time; LLM requests sent, plus three numbers "answers applied / arrived stale / superseded before judging"; total status changes | `batch_metrics` (`answers_applied`, `answers_stale` summed per batch), `judge_tasks` (count of `superseded`) |
| Patient–trial pairs | Ruled out (of which due to patient death); candidates split by "items left to confirm" into 0 / 1 / 2 / 3+; when stub answers were used, one more line "these counts include the effect of N test answers" + badge | `pair_status` |
| Per-batch throughput and latency | Events per second for the last 120 batches (bars) and latency p50 / p95 / batch time (lines) | `batch_metrics` |
| Latest simulated month | New candidates, ruled out, net change; reasons for ruling out by event kind (lab, procedure, time reached, model answer, ...; the "model answer" row carries the stub badge); trigger reasons; the 5 trials with the most changes | `status_changes` (reads only the latest month via the `ts` index) |
| Live list | The newest 30 status changes: simulated time, patient, trial, from what to what, **the record that caused the change** (for example "Lab / observation: Systolic Blood Pressure = 132 mm[Hg]"), or "Model answers: exc:6 met, inc:4 met (stub-v1, cache)" + stub badge, or "time reached" | `status_changes` + `events` + `judge_answers` |

The three answer numbers are written separately, in wording kept as plain as possible:

- **answers applied**: when the answer came back the facts had not changed, so it was used;
- **arrived stale**: when the answer came back the facts this criterion depends on had already changed, so it was dropped (a new request will follow);
- **superseded before judging**: before it was judged, it was replaced by a newer request for the same patient and same criterion; the bridge skipped it directly and it was never handed to the judge.

"LIVE" in the top right: a green light if a batch was committed within the last 10 seconds, otherwise it shows "idle · how long since the last batch".

**Auto-refresh uses polling, once every 2 seconds** (paused when the tab is not visible). Reasons:

- Stream processing writes to the database only once per micro-batch (about 1.2 seconds at demo speed), and the database does not push; with SSE the server would also have to poll the database, which only moves polling from the browser to the server.
- The server caches the whole dashboard per "latest batch" (row count of `batch_metrics`, max batch number, latest commit time): when there is no new batch, a poll runs only one very small query (about 2 ms).
  The count over `judge_tasks` (760,000 rows in full, about 60 ms) is computed at most once every 10 seconds, and the list of answer models is queried at most once every 30 seconds.
- Polling is robust to server restarts and network drops (it recovers automatically on the next poll), and several browsers open at once in class is no problem. The 2-second refresh plus the 1.8-second median latency of stream processing itself means a change shows up about 2–4 seconds late.

### 3.2 Patient page `/patient`

- Left: search by the first few characters of the patient ID; with no search, it lists "recommended" patients: **those whose records are already loaded into the events table come first**, then those still alive, with candidates, and with the most "candidate ruled out by a new record" occurrences (those caused by labs first).
- Patient info: sex, age at the simulated clock, birth/death dates, race, ethnicity, cohort, number of history and replay records; number of candidates (by items left to confirm), number ruled out, number of status changes, number of LLM requests.
- **Records per month** (replay window, stacked by event kind), with two rows of small marks below: how many pairs went "candidate → ruled out" this month (red), and "became candidate" (blue).
  For patients whose records are not loaded into the events table, this area states "this patient's records are not in web_dev.events; the status, reasons and history below come from stream processing and are complete".
- **Key moments**: every "candidate → ruled out", "ruled out → candidate" and "new candidate" after the initial load, stating which record, the time, or which answers caused it (answers carry the stub badge). Click one to open that pair.
- **Trials** in two columns: candidates (fewest items left first) and ruled out (most recent first). Each pair, when expanded, shows:
  - Ruled out: every criterion that made it fail — the original text, the converted rule, an **evidence table (fact, value, time, threshold compared against)**; at most 10 evidence rows are stored, and when truncated it says "showing 10 of N".
    For pairs ruled out by an answer, the evidence row is "Model answer (stub-v1, cache) = met" + stub badge.
  - Candidate: items still to confirm, grouped by kind (waiting for a model answer / can only be confirmed by a human / not in the data / part the rule cannot check / rule evaluates to unknown / cannot tell inclusion from exclusion); each shows the original text, the rule, and why it could not be written as a complete rule;
    **the two kinds "rule evaluates to unknown" and "part the rule cannot check" carry the engine's evidence** (`pair_status.pending_evidence`, at most 3 rows each), for example
    "Urine albumin/creatinine ratio — no result — compared against: the most recent … value is >= 30 mg/g", "lactation — cannot be checked (data)"; when there is a model answer it shows the verdict, the model, and whether it is stale (with stub badge).
  - The pair's **full history**: the time of each change, from what to what, the record or answer that caused it, the criteria that changed (rows like "ruled out → ruled out", where only the reason changed, are shown in a lighter color).
  - How many LLM requests were sent for this pair.
- **Record list**: newest first, 150 at a time, with "load earlier"; can filter by phase (replay / history / all) and kind, or show only records that "changed some pair" (these rows are shaded).

### 3.3 Query page `/query`

**Trials and candidates**: on the left, 100 trials (filterable by ID, title, disease), showing candidate and ruled-out counts. Select a trial:

- Basic info: disease, conditions, age range, sex; candidate count, ruled-out count (of which due to death); when there are stub answers it shows "counts include test answers" + badge; criteria counts by category.
- Candidate and ruled-out counts at the end of each simulated month (line chart).
- Candidate patients, fewest items left first (at most 200); clicking opens that pair directly on the patient page.
- All criteria: original text, category, the converted rule or the reason it could not be converted and the concepts missing from the data, **how many pairs** this criterion **ruled out**, and **for how many candidates it is still open**.

**Trial registry (613K)**: registry size (613,368 trials, 7.46 million single criteria, 5.1 million distinct texts); the share of interventional trials with an upper age limit (by first-posted year; excluding pediatric-only trials with an upper limit < 18 years);
a table of upper age limits by disease and period; candidate and ruled-out counts per simulated month from the offline replay of all 22,901 patients (synchronous, no answers); pilot conversion result shares, by disease, and the most often missing concepts;
recruiting trials in the focus diseases; the most repeated criterion texts. None of the numbers on this page depend on answers, so there is no stub badge (the yellow bar at the top still appears).

## 4. Response time

Timing uses `scripts/web_bench.py`: calls in-process (FastAPI TestClient), **including JSON encoding**, excluding browser networking (local loopback adds under 1 ms).
Patients: the 15 recommended, the 10 with the most status changes, the 10 with the most events, 25 random; trials: all 100. The database runs in Docker (PostgreSQL 18), and the machine was running other jobs at the same time.
"Dashboard (new batch)" = recomputed after clearing the per-batch cache (during a demo this is what happens each time a batch arrives).

### 4.1 All 22,901 patients: `stream_demo_async` (real data, read-only)

This is stream processing running at demo speed for 3 simulated years (2016-11 to 2019-10), all patients, stub answers: 182 micro-batches, 5,178,523 events, 581,995 status changes, 133,760 pairs,
840,000 requests, 626,000 answers, 760,000 judge tasks (of which 217,000 were superseded).

| Call | Count | p50 ms | p95 ms | Max ms | Size KB (p50) |
|---|---|---|---|---|---|
| Dashboard (new batch, recomputed) | 10 | 61.7 | 173.1 | 173.1 | 45 |
| Dashboard (no new batch, cached) | 20 | 2.7 | 4.5 | 6.1 | 45 |
| Patient list (recommended) | 1 | 66.1 | – | 66.1 | 3 |
| Patient search | 4 | 3.9 | 4.2 | 4.2 | 5 |
| Patient detail (all pairs, evidence, history) | 57 | 12.1 | 36.8 | 43.8 | 181 |
| Patient records (150) | 57 | 2.7 | 5.3 | 5.6 | – |
| Patient records per month | 57 | 3.0 | 11.2 | 16.3 | 2 |
| Trial list | 1 | 30.7 | – | 30.7 | 34 |
| Trial detail (criteria, candidates, per month) | 100 | 27.8 | 46.6 | 65.5 | 27 |
| Trial registry statistics | 5 | 1.3 | 1.9 | 1.9 | 33 |

- The dashboard's 173 ms is the first call (it must count 760,000 judge tasks and query the answer models); after that the task count refreshes only every 10 seconds, and each per-batch recompute takes about 60 ms.
  Before this change the task table was counted on every batch and p95 was 338 ms, which is why this 10-second cache was added.
- The largest patient detail is about 0.3 MB (one patient with 60-plus pairs, each with full history).
- **The events table has only 1,000 patients**: `web_dev.events` holds the 1.1 million records of the 1,000 patients in `stream` (a sample stratified by cohort with seed 6893).
  In `stream_demo_async`, **the other 21,901 patients have no records**: their patient pages have no records-per-month chart and no record list (the page states the reason);
  status, ruled-out reasons, history and answers are shown as usual (those come from the stream processing tables). Most of the "Patient records" calls in the table above therefore return empty results; for timing of patients with records, see the 1,000-patient table in 4.2.
  Loading everyone: a linear extrapolation from the 1,000-patient measurement gives about 20 minutes and about 8.7 GB (including indexes); a single patient's query uses the `(patient_id, ts)` index and depends only on that patient's own record count, so it should still take a few milliseconds.

### 4.2 1,000 patients (`web_dev`, a snapshot of `stream`: 74,626 status changes, 7,705 pairs, 108,000 requests, 86,000 answers; events table 1.1 million rows)

| Call | Count | p50 ms | p95 ms | Max ms | Size KB (p50) |
|---|---|---|---|---|---|
| Dashboard (new batch, recomputed) | 10 | 14.7 | 58.2 | 58.2 | 43 |
| Dashboard (cached) | 20 | 2.3 | 2.8 | 3.2 | 43 |
| Patient list (recommended) | 1 | 16.8 | – | 16.8 | 3 |
| Patient search | 4 | 2.8 | 3.2 | 3.2 | 1 |
| Patient detail | 53 | 13.3 | 83.3 | 103.8 | 115 |
| Patient records (150) | 53 | 5.3 | 7.4 | 12.1 | 37 |
| Patient records (only those that changed some pair) | 53 | 2.8 | 6.7 | 8.5 | 7 |
| Patient records per month | 53 | 5.1 | 16.5 | 17.4 | 6 |
| Trial list | 1 | 6.1 | – | 6.1 | 34 |
| Trial detail | 100 | 5.1 | 7.7 | 16.4 | 15 |
| Trial registry statistics | 5 | 1.5 | 1.7 | 1.7 | 33 |

The first version (snapshot of a synchronous run, no answers) measured patient detail at p95 100.0 ms and max 106 ms; this version is p95 83 ms and max 104 ms. The slowest are always the few patients with the most status changes (nearly 900 changes for one patient), and most of the time is spent turning these rows into JSON.

### 4.3 Two optimizations from the first version (still in place)

- The per-month counts of "Trial detail" used to fetch every status-change row of the trial into Python and compute there; a trial with 55,000 changes took 949 ms.
  This was changed to sum by month in the database (each row moves the pair from `from_status` to `to_status`, so monthly net changes can be added directly), returning only about 120 rows, and cached per batch.
- JSON skips FastAPI's field-by-field encoder (plain `json.dumps`), which is 5–10 times faster for large responses.

### 4.4 Why the events are loaded into PostgreSQL

The event Parquet files are partitioned by month and sorted by time, so one patient's records are scattered across all 241 monthly files; reading one patient means scanning about 1.4 GB (several seconds). Three options:

| Option | One patient | Cost |
|---|---|---|
| DuckDB querying Parquet directly | Scans all monthly files every time (no per-patient sort order or statistics to skip with) | Requires installing DuckDB; slow |
| Rewrite a Parquet copy by patient (sorted + small row groups) | Reads a few row groups | Another 1.4 GB copy of the data and a build script |
| **Load into `web_dev.events`, indexes (patient_id, ts) and (event_id) (adopted)** | 3–10 ms | 1,000 patients in 51 seconds, 362 MB; can also join directly to `status_changes.event_id` to show "which record caused it" |

## 5. What it uses from the new stream processing additions

| New item | How the web uses it | When an old schema lacks it |
|---|---|---|
| Indexes `status_changes(ts)`, `judge_answers(patient_id, criterion_id)`, `judge_requests(patient_id, criterion_id)` | "Latest month", a patient's answers and a patient's requests all use indexes; `web_snapshot.py` builds the same indexes in `web_dev` too | Still queryable, just slower |
| `status_changes.answer_grp`, `answer_requests` | For a change caused by answers, finds the answers of that one call by (patient, `answer_grp`), then keeps only those this change used by `request_id` in `answer_requests`, and writes the verdict and model of each | Falls back to looking them up in `judge_answers` by (batch, patient, criterion) |
| `batch_metrics.answers_applied`, `answers_stale` | The dashboard sums them per batch directly and no longer counts `judge_answers` itself | Falls back to counting `judge_answers.outcome` incrementally per batch |
| `judge_tasks.status = 'superseded'` | The dashboard shows "superseded before judging" separately from "arrived stale" | This number is not shown |
| At most 10 evidence rows per failed criterion + 4th element = total | The evidence table is shown in full; when truncated it says "showing 10 of N" | Treated as not truncated |
| `pair_status.pending_evidence` | Under each "rule evaluates to unknown" and "part the rule cannot check" item, an evidence table (fact, value or reason, threshold compared against) | This table is not shown |

`stream_demo_async` was treated as read-only: no indexes were built in it and nothing was written to it.

## 6. What was viewed in the browser, and what relies only on tests

Actually opened and clicked through in a browser (about 1,000–1,300 pixels wide; a 375-pixel phone width was also used):

- **`stream_demo_async` (all patients)**: dashboard (yellow bar, the three answer numbers and stub badges, pair statistics, the "model answer" row in the latest month with badge, answers in the live list with badge);
  patient page (recommended patient → a pair ruled out by an answer: the evidence row and every answer in the history carry the stub badge; another patient's "rule evaluates to unknown" evidence table: UACR, urine protein no result and the threshold;
  a patient whose records are not loaded: the page states the reason); query page (trial detail, chart, "counts include test answers" badge). No horizontal scrolling at 375 pixels wide.
- **`web_dev` (1,000 patients)**: all three pages were opened; the yellow bar, badges, evidence tables, record list and trial registry page work; the lab-based ruled-out example clicked in the first version (LDL) is still the same in the new snapshot.
- Found and fixed: the page drew the patient page before it had the schema info, so the events table name in the notice was empty (changed to fetch schema info first, then draw).

**Not seen in the browser**: dashboard auto-refresh while a replay is **actually running** (stream processing was not running this time). `scripts/web_simulate_live.py` can replay a finished run batch by batch into a temporary schema to test this,
but it has to create and drop schemas other than `web_dev`, so it was not run. The auto-refresh logic has only unit tests (cache invalidated per batch).

Tests: 38 in `tests/api/` (labels never show eligible, stub detection and badges, use of `answer_grp` / `answer_requests` and the fallback for old schemas, evidence totals and pending evidence,
routes and error handling, 503 when the database is unavailable, per-batch cache; 6 connect to the real database: they skip automatically when it cannot connect or the schema is incomplete, and one of them confirms the connection is read-only).

## 7. What the demo still lacks, and what needs deciding

- **Real answers**: all current answers are stubs, so every answer-caused "candidate → ruled out" on the web is not a real judgment (the badges say so clearly). The demo should either use synchronous-mode results (no answers), or wait until the real judge is connected.
  The stub's effect is visible in the trial charts of `stream_demo_async`: in the last simulated month the candidate count drops sharply (for example NCT07577817 falls from about 280 to 99), which is the result of answers arriving in a large burst at once; this must be explained or avoided when presenting.
- **Records for all patients**: whether to load the 26.6M events into `web_dev.events` (about 20 minutes, about 9 GB); without it only 1,000 patients have record charts.
- **Schema for the demo**: the web can simply read the schema that stream processing is writing (read-only); the command is in Section 2; the schema name has to be fixed in advance, and the events table uses `--events-schema web_dev`.
- **Live refresh**: check LIVE and the live list once more while the demo run is going.
- Whether a 2-second dashboard refresh is right; whether "recommended patients" should include one or two hand-picked fixed examples.
- Not done: trial updates (nobody reads `trial-updates` yet), login and permissions (binds to localhost only).
