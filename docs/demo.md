# Live demo

The live demo shows the matching pipeline working on records as they arrive. The 1,000-patient sample is
replayed through Kafka into Spark Structured Streaming, and every match change lands in PostgreSQL while the
web pages watch. One click sends a prepared record for one patient. Its trace shows the Kafka offset, the
micro-batch that read it, how many of the 27,331 rules the dependency index selected for it, the match change
it caused, and, for a free-text criterion, the model question and the answer coming back through the stream.
Answers come from a stub judge (marked "stub" on the pages) unless the real model is switched on with a
spending cap.

How the live mode works inside (what `start` runs, the API routes, how prepared records are found and kept in
the stream's time order, how the judge worker orders its questions) is in
[architecture.md](architecture.md#live-demo-mode). Measured timings and memory are in
[validation.md](validation.md#live-demo). The pages themselves are described in [web.md](web.md).

## Requirements

- Docker running, with `ctm-kafka` and `ctm-postgres` healthy (`docker compose up -d kafka postgres`) and the
  Spark image built (`docker compose --profile spark build spark`); see [setup/02_runtime.md](setup/02_runtime.md).
- The processed data under `data/processed/` (rule set `full_a_conv3`, patients, events) and the table
  `web_dev.events`, restored from the data package ([README](../README.md#data),
  [setup/05_restore_demo.md](setup/05_restore_demo.md)) or built with the pipeline
  ([README](../README.md#reproducing-the-results)).
- About 11 GiB of memory available in the Docker VM and on the host, and 90 GiB free on the data drive. The
  need is the same for both stream profiles below: the Docker VM takes the stream's memory from the host as
  it grows and keeps it.
- For the real model only: `ANTHROPIC_API_KEY` in `.env`.

Check all of it without starting anything:

```
python scripts/demo_live.py preflight
```

Each line says `OK` or `FAIL` with the exact fix; the exit code is 1 if any line fails. Close browsers and
other heavy programs before the start and keep them closed: a passing check does not stop them from growing
afterwards, and the stream needs its memory for the whole run. `demo_live.py` runs itself with the project's
`.venv`, whichever `python` starts it.

## Commands

| Command | What it does |
|---|---|
| `demo_live.py preflight` | the checks of `start` only; starts nothing |
| `demo_live.py start` | checks, then starts everything and prints `http://127.0.0.1:8893/` when the pages are ready |
| `demo_live.py status` | processes, stream profile, producer position, `GET /api/pipeline` |
| `demo_live.py memory` | read-only memory breakdown of the stream's JVM, Python workers, Kafka, PostgreSQL and the Docker VM (also `status --memory`; `--json` for numbers) |
| `demo_live.py judge --mode stub\|live\|off` | switches the judge worker of a running stack |
| `demo_live.py stop` | ends everything `start` started and checks that nothing is left |
| `demo_live.py reset` | after `stop`: drops the live schema, topic and checkpoint (measurement records stay) |

`start` can be run again at any time: each step that is already done or running is skipped. The first start
builds the starting state (about 2 minutes) and prepares six records (about 1 minute). Start it about ten
minutes before presenting, open `http://127.0.0.1:8893/?present=1` and leave it on the Live page, so that the
charts have filled by then.

### Options of `start`

| Option | Default | Meaning |
|---|---|---|
| `--port` | 8893 | port of the web pages; `start` refuses a port held by another program |
| `--rate` | 200 | replayed events per second; 100 is recommended for presenting |
| `--minutes` | 60 | length of the replay (at least 20; the whole ten years take about 66 minutes at 200 per second) |
| `--profile light\|full` | `light` | stream settings, see below |
| `--judge stub\|live\|off` | `stub` | the judge worker; `live` needs `--max-usd` |
| `--max-usd`, `--max-requests`, `--max-minutes` | none, 240, none | caps of the live judge (at most US$1.00); `--max-minutes` also ends the answers to sent records |
| `--demo-reserve`, `--background-per-min` | 40, 6 | live judge: calls kept for records sent from the page, and the pace of all other questions |
| `--cores`, `--shuffle-partitions`, `--driver-memory`, `--rocksdb-mb` | from the profile | single stream settings |

At 100 records per second a micro-batch takes about 2 to 3 s, so a record sent from the page is committed
3 to 6 s after the click; 200 per second roughly doubles the batch time and leaves less memory to spare.

### Stream profiles

| | `light` (default) | `full` |
|---|---|---|
| cores (`local[N]`, also the number of Python workers, each with its own copy of the rule set) | 4 | 8 |
| state partitions (`--shuffle-partitions`; also the Kafka read tasks) | 16 | 48 |
| driver heap (`SPARK_DRIVER_MEMORY`) | 2 GB | 4 GB |
| RocksDB memory bound (`CTM_ROCKSDB_MAX_MB`) | 512 MB | 1024 MB |
| memory needed in the VM and on the host at the start | 11 GiB | 11 GiB |

`light` is sized for 100 records per second; `full` is the setting of the rate tests. The partition count does
not change results, but it is fixed by the stream's checkpoint. If `start` stops at the FAIL line
`checkpoint`, either run `stop` and `reset` (a new starting state, about 3 minutes more) or keep the
checkpoint's count with the `--shuffle-partitions` value the line names.

## Showing the real model

Add `--judge live --max-usd 0.50` to `start`, or switch a running stack with
`demo_live.py judge --mode live --max-usd 0.50` (and back with `judge --mode stub`). The live worker uses
Claude Haiku 5.5 with the settings of the stored runs.

- A sent record's own question (the one its "model question" row promises) is asked at once; 40 calls are
  kept in reserve for those.
- Every other question, including the many a sent record opens, is asked at 6 per minute, so the "N of M
  answered" count on the trace rises slowly. After about 33 minutes this background allowance is used up;
  the Model node then says "sent records only (reserve)" and sent records are still answered.
- Do not set `--max-minutes` shorter than the wait before your presentation: it stops the worker.
- A red "failed calls" row on the Model node means API errors; see `data/processed/demo_live/logs/judge.log`.

Expected cost, from the token counts of the stored runs at Haiku 5.5 ordinary prices:

| | per question | one run (at most 240 calls) |
|---|---|---|
| expected (mean tokens) | US$0.00023 | US$0.056 |
| 95th-percentile output | US$0.00038 | US$0.092 |
| worst case (every call uses max_tokens 2000) | US$0.00114 | US$0.27 |

The spending guard stops the worker at `--max-usd` in any case; more than US$1.00 is refused.

## Walkthrough (about 3 minutes)

1. **Live page, pipeline diagram.** Records move from the producer through Kafka and Spark to PostgreSQL.
   Point at the events per second, the batch time (a few seconds) and the Kafka lag that stays flat.
2. **Send a record.** In "Send a record", pick the rule-out row and press Send. The trace opens under the
   diagram: Produced (Kafka offset), Read by Spark (batch number), Evaluated, Committed.
3. **The work the index saved.** In Evaluated, point at the rules selected out of 27,331 and the evaluations
   run; only the criteria that read the record's codes were looked at.
4. **The status change.** The trial goes from Candidate to Ruled out; the Changes table flashes the new row.
5. **A model question.** Send the model-question row. Model asked follows within a few seconds of Committed
   and Answer applied 5 to 9 s after it: the answer travels back through Kafka and a later micro-batch
   applies it.
6. **Patient page.** Open `/patient?id=<patient id>#<NCT>` with the ids from the trace (a click on an id
   copies it). The timeline ends with the record just sent, and the match shows the criterion and its state.
7. **How it works.** Press `g` then `h`. The diagram follows the same seven steps; the results table holds the
   measured numbers.

## If something goes wrong

| What you see | What to do |
|---|---|
| Send is refused: the record no longer holds | The replay moved on; the list refreshes every 60 s. Pick another row of the same kind. |
| Send a record says "preparing" | The records are still being prepared after a restart; wait a minute. |
| Kafka lag keeps growing | The host is busy: close other programs. Restart with a lower `--rate` after `stop`. |
| `start` stops at FAIL checkpoint | The stream's checkpoint has another partition count than the profile: `stop`, `reset`, `start`, or add the `--shuffle-partitions` the line names. |
| `start` says the port is in use | Another program has it: `start --port 8896` and open that port. |
| `start` is slow or stops at a FAIL line | Run `preflight` and follow the fix it prints; the logs are in `data/processed/demo_live/logs/` (`stream`, `producer`, `judge`, `api`). |
| The top bar shows Stored run | The replay ended (`--minutes`). Run `stop`, `reset`, `start` again. |

## Stop and return to the stored run

```
python scripts/demo_live.py stop
python scripts/demo_live.py reset      # optional: drops the live schema, topic and checkpoint
python jobs/12_serve.py --schema stream_judge_1000 --events-schema web_dev --rules full_a_conv3 --port 8893
```

The stored run (`stream_judge_1000`) is never touched by the live demo; `stop` and `reset` touch only the
names the live mode owns (schema `stream_live`, topic `patient-events-live`, run folder `live`).
