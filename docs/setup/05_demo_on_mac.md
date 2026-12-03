# Running the demo on a Mac

How to set up a self-contained demo copy on a Mac: Docker Desktop, this repository and a demo-sized data bundle made by `scripts/demo_bundle.py`. Once set up, no network is needed. The commands have run on Windows, some with other schemas, sample sizes or settings; none has run on a Mac yet, and the smaller Mac settings below have not run anywhere, so expect to adjust them on the first run. The planning case is an Apple Silicon Mac with 16 GB of memory.

## What the demo shows

| Part | Data | Needs Spark? |
|---|---|---|
| Static: dashboard, patient page, query page | schema `stream_judge_1000`: the 1,000-patient sample, full rule set, real Haiku answers, the finished ten-year stream; `web_dev.events` for the patient page | no, only PostgreSQL and the web service |
| Live: the dashboard updating while records stream in | the same 1,000 patients replayed through Kafka into a new schema `stream_live` for a few simulated months, without model answers | yes |

If the live part fails, the static part still works.

## The bundle

Made on the machine that holds the full data, into `data/demo_bundle/demo1000/` (git-ignored), when nothing else is loading PostgreSQL:

```bash
python scripts/run_capped.py --max-gb 4 -- python scripts/demo_bundle.py plan
python scripts/run_capped.py --max-gb 4 -- python scripts/demo_bundle.py export --name demo1000
python scripts/demo_bundle.py verify data/demo_bundle/demo1000
```

It holds the schema `stream_judge_1000`, `web_dev.events`, the rule sets, the statistics files the query page reads, the patients and vocabulary, and the events of the 1,000 sample patients. `manifest.json` records the size and SHA-256 of every file and the row count of every table. The bundle is expected to be about 0.3-0.6 GB, and the restored database about 1.8 GB. Copy the folder to the same path on the Mac.

## Mac requirements

| | 16 GB Apple Silicon | 8 GB | 32 GB or more |
|---|---|---|---|
| Docker Desktop (Settings > Resources) | 10 GB memory, 6 CPUs, 2 GB swap | 4 GB: static part only | 16-20 GB, 8 or more CPUs |
| Live segment settings | `SPARK_DRIVER_MEMORY=4g`, `--master local[6]`, `--shuffle-partitions 12`, 20 s per simulated month | not run | `SPARK_DRIVER_MEMORY=8g`, `local[8]`, 10 s per simulated month |

Allow about 15 GB of free disk and set Docker Desktop's disk limit to at least 30 GB. All images and Python packages exist for linux/arm64 and macOS. The Spark image sets `JAVA_HOME=/usr/lib/jvm/java-21`, a link created at build time to the JDK folder of the build machine's architecture; this was checked on amd64 only, and a first run on an arm64 Mac is still needed.

## Setup (once, with internet)

1. Install Docker Desktop for Mac, start it, and set memory, CPUs and disk as above.
2. Install Python 3.13 and Git.
3. Get the repository (keep it under the home folder, which Docker shares by default) and create the environment:

   ```sh
   cp .env.example .env              # the demo needs no API key
   python3.13 -m venv .venv
   .venv/bin/python -m pip install -r requirements.txt
   .venv/bin/python -m pip install -e .
   .venv/bin/python -m pytest -q     # tests/test_memcap.py is skipped off Windows
   ```

4. Start Kafka and PostgreSQL, and build the Spark image (about 1.5 GB of downloads):

   ```sh
   docker compose up -d
   docker compose ps                  # both "healthy"
   .venv/bin/python scripts/smoke/infra_smoke.py
   docker compose --profile spark build spark
   docker compose run --rm spark python3 scripts/smoke/spark_batch_smoke.py
   ```

5. Import the bundle. It checks every checksum, copies the files into `data/processed/`, restores the two dumps, compares row counts and runs `ANALYZE`:

   ```sh
   .venv/bin/python scripts/demo_bundle.py verify data/demo_bundle/demo1000
   .venv/bin/python scripts/demo_bundle.py import data/demo_bundle/demo1000
   ```

   A re-import needs `--replace --fresh-target`, which drops only the schemas named in the bundle. `--files-only` copies the files and leaves the database alone.

6. Prepare the live segment. The initial state of the 1,000 patients is computed once:

   ```sh
   .venv/bin/python -m ctm.store.apply --schema stream_live --reset
   .venv/bin/python jobs/07_replay_to_kafka.py topics --recreate
   docker compose run --rm -e SPARK_DRIVER_MEMORY=4g spark python3 jobs/08_stream_match.py init-state \
       --name live --schema stream_live --sample 1000 --rules full_a_conv3 --master "local[6]" --shuffle-partitions 12
   ```

   **Warning:** `topics --recreate` deletes and recreates the default topics (`patient-events`, `trial-updates`) with everything in them. Run it only on a machine whose default topics hold nothing you need.

   Keep `--sample 1000` (seed 6893): another sample size draws other patients, whose events are not in the bundle.

## On the day

Start Docker Desktop, then:

```sh
docker compose up -d
.venv/bin/python scripts/demo_bundle.py serve         # static part: http://127.0.0.1:8893/
```

`serve` is the same as `jobs/12_serve.py --schema stream_judge_1000 --rules full_a_conv3`. Without `--rules full_a_conv3` the service loads the pilot rules, and most trials would show no rule text (the pages then show a warning bar).

Live segment, three terminal windows:

```sh
# window 1: the stream (stop with: docker stop ctm-stream)
docker compose run --rm --name ctm-stream -e SPARK_DRIVER_MEMORY=4g spark python3 jobs/08_stream_match.py run \
    --name live --schema stream_live --rules full_a_conv3 --master "local[6]" --shuffle-partitions 12 \
    --trigger "0 seconds" --max-offsets 0
# window 2: a second web service on the live schema
.venv/bin/python scripts/demo_bundle.py serve --schema stream_live --port 8894
# window 3: a tick one second before the window, then 6 simulated months at 20 s per month (about 2 minutes)
.venv/bin/python jobs/07_replay_to_kafka.py tick --at 2016-10-31T23:59:59Z
.venv/bin/python jobs/07_replay_to_kafka.py run --sample 1000 --speed 131500 --to 2017-05-01 \
    --state data/processed/stream/replayer/live.json
```

`--speed 131500` is 20 s per simulated month, about 350 events per second for these patients. Use `263000` (10 s per month) only on a Mac with 32 GB or more.

What to show:

1. `http://127.0.0.1:8894/` (live dashboard): the simulated clock, events per second and latency update every 2 seconds; each status change is listed with the record that caused it.
2. `http://127.0.0.1:8893/patient` (static, ten years with real answers): a recommended patient, a moment where a candidate is ruled out, and the rule, value and threshold behind it.
3. `http://127.0.0.1:8893/query`: a trial's candidates per month and its criteria table, then the registry tab.

### Reset between rehearsals

```sh
docker stop ctm-stream
.venv/bin/python -m ctm.store.apply --schema stream_live --reset
.venv/bin/python jobs/07_replay_to_kafka.py topics --recreate      # same warning as in setup step 6
docker compose run --rm --no-deps spark python3 jobs/08_stream_match.py clean --name live
rm -f data/processed/stream/replayer/live.json
# then setup step 6's init-state again
```

The static part needs no reset; the web service is read-only.

## Memory cap on macOS

`scripts/run_capped.py` uses a Job Object on Windows and `RLIMIT_AS` on Linux. macOS does not enforce `RLIMIT_AS`, so there the command runs without a hard cap, with one warning line and the peak resident memory in the summary. The demo steps on the Mac do not need the cap.

## Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| Port 5434, 9092 or 8893 already in use | Another local service. Set `POSTGRES_PORT` in `.env`; for Kafka set `KAFKA_PORT` and `KAFKA_BOOTSTRAP=127.0.0.1:<port>`; for the web service use `serve --port` |
| Host tools cannot reach Kafka on `localhost` | Use `127.0.0.1`; `localhost` may resolve to `::1` |
| `import` stops with "schema(s) already exist" | A previous import; add `--replace --fresh-target` |
| `import` stops with "bundle is damaged" | The copy is incomplete; copy again and run `verify` |
| `pg_restore` fails with "unsupported version" | The bundle was dumped by PostgreSQL 18.7; use the same `postgres:18.7` image |
| Spark container killed (exit 137) or the stream falls behind | Too little memory for Docker; raise it, or lower `SPARK_DRIVER_MEMORY`, `local[N]` or the replay speed |
| The patient page shows no records | Check that `web_dev.events` was restored (the default events schema of `serve`) |
| The dashboard shows "idle" during the live segment | The stream is not running or is still loading the initial state; check window 1 |
| The Mac sleeps or Docker Desktop pauses during the talk | Turn off sleep and Docker Desktop's Resource Saver beforehand |
