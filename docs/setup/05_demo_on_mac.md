# Running the demo on a Mac

Written 2026-12-01. The class demo is given from a Mac; until now everything has run on one Windows 11 laptop.
This note sets up a self-contained copy on the Mac: Docker Desktop, this repository, and a demo-sized data
bundle made by `scripts/demo_bundle.py`. No network is needed in the classroom once the setup is done.

Every step is marked:

- **[verified on Windows only]**: the same command (or its Windows form) has run on the Windows laptop;
- **[not yet verified on macOS]**: nobody has run it on a Mac yet. Fill in the result after the first Mac run.

Nothing in this note has run on a Mac yet. The planning case is an Apple Silicon Mac with 16 GB of memory.

## 1. What the demo shows

| Part | Data | Needs Spark on the Mac? |
|---|---|---|
| Dashboard, patient page, query page ("static" part) | Schema `stream_judge_1000`: 1,000-patient sample, full rule set (1,795 trials), real Haiku answers, the finished ten-year stream; `web_dev.events` (the same 1,000 patients' records) for the patient page | No: PostgreSQL and the web service only |
| Live segment: the dashboard updating while records stream in | The same 1,000 patients' events replayed through Kafka into a new schema `stream_live` for a few simulated months; no model answers (text criteria stay "to confirm") | Yes |

If the live segment fails on the day, the static part still works (it needs only PostgreSQL), and the screen
recording covers the live part.

## 2. The bundle

Made on the Windows laptop with `scripts/demo_bundle.py export` into `data/demo_bundle/demo1000/` (git-ignored).
Measured with read-only catalog queries on 2026-12-01 (`python scripts/demo_bundle.py plan`):

| Content | Size on the source |
|---|---|
| `stream_judge_1000` (14 tables; largest: `pair_status` 156K rows, `status_changes` 737K rows) | tables 1.1 GB + indexes 0.36 GB |
| `web_dev.events` (1.10M rows) | table 285 MB + indexes 95 MB |
| Rule set `full_a` and the pilot rules, statistics files the query page reads, patients, vocabulary | 29 MB |
| Events of the 1,000 sample patients (both phases, same folder layout; the full folder is 1.4 GB) | about 62 MB (estimate: 1,000 / 22,901 of the full folder) |

Estimated bundle size: **about 0.3 to 0.6 GB** (database dumps compressed by `pg_dump -Fc`; the ratio is an
assumption until the first real export). After restore the database takes about 1.8 GB on the Mac.
`manifest.json` holds the size and SHA-256 of every file and the exact row count of every table at export.

Export on the Windows laptop (only when no other job is loading PostgreSQL; it reads 1.4 GB of tables)
**[verified on Windows only: the plan; the export itself has not run yet]**:

```powershell
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\demo_bundle.py plan
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\demo_bundle.py export --name demo1000
.venv\Scripts\python.exe scripts\demo_bundle.py verify data\demo_bundle\demo1000
```

Copy the folder `data/demo_bundle/demo1000/` to the Mac (USB drive or cloud drive). At 0.5 GB this takes about
1 to 2 minutes on USB 3 and about 7 minutes at 10 Mbit/s upload.

## 3. Mac requirements

| | 16 GB Apple Silicon (planning case) | 8 GB | 32 GB or more | Intel Mac |
|---|---|---|---|---|
| Docker Desktop memory (Settings > Resources) | 10 GB, 6 CPUs, swap 2 GB | 4 GB: static part only, no live segment | 16 to 20 GB, 8 or more CPUs | as for its memory size |
| Spark settings for the live segment | `SPARK_DRIVER_MEMORY=4g`, `--master local[6]`, `--shuffle-partitions 12`, 20 s per simulated month | not run | `SPARK_DRIVER_MEMORY=8g`, `local[8]`, 10 s per simulated month | as for its memory size |
| Images | native linux/arm64 | native | native | native linux/amd64 |

Free disk needed: about 15 GB (images about 3 GB, Docker volumes and the restored database about 4 GB, bundle
and its installed copy about 1 GB, Python environment about 1 GB, plus margin). Docker Desktop's disk image limit
(Settings > Resources > Disk) must be at least 30 GB.

Memory budget on a 16 GB Mac (not measured on a Mac): Kafka about 1 GB (heap capped at 1 GB in
`docker-compose.yml`), PostgreSQL about 0.5 to 1 GB, the Spark container about 5 to 6 GB with 4 GB driver memory
and 6 Python workers (on Windows, all 22,901 patients at demo speed peaked at 10.0 GiB with 16 workers; the
1,000-patient live segment is much smaller), the web service under 0.5 GB, plus the browser and the slides
outside Docker.

### Image architectures

Checked on 2026-12-01 with `docker manifest inspect` (no image was pulled):

| Image | linux/arm64 | Note |
|---|---|---|
| `apache/kafka:4.3.2` | yes | |
| `postgres:18.7` | yes | |
| `python:3.13-slim-trixie` (base of `ctm-spark`) | yes | |
| Debian trixie `openjdk-21-jre-headless` | yes (packages.debian.org lists arm64) | |
| Spark container Python packages (`docker/spark/requirements.txt`) | yes: binary wheels for linux aarch64, CPython 3.13 exist for pandas, pyarrow, numpy, psycopg-binary, confluent-kafka; pyspark is a source distribution (pure Python), the rest are pure wheels | |
| Host packages (`requirements.txt`) | yes: every compiled package has a macOS arm64 and x86_64 wheel for CPython 3.13 at the pinned version | |

**Blocking on Apple Silicon:** `docker/spark/Dockerfile` sets
`JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64`. On arm64 Debian installs the JDK under
`/usr/lib/jvm/java-21-openjdk-arm64`, so the image build fails at the step that starts PySpark. The Dockerfile
needs `ARG TARGETARCH` and `JAVA_HOME=/usr/lib/jvm/java-21-openjdk-${TARGETARCH}` (Docker's `TARGETARCH` values
`amd64` and `arm64` match Debian's directory names). This change is not made yet; until it is, the live segment
cannot run on an Apple Silicon Mac. The static part does not need the Spark image.

## 4. Setup on the Mac (once, with internet)

1. Install Docker Desktop for Mac (Apple Silicon or Intel build to match the Mac), start it, and set memory,
   CPUs and disk as in Section 3. **[not yet verified on macOS]**
2. Install Python 3.13 (python.org installer or Homebrew) and Git. **[not yet verified on macOS]**
3. Get the repository and create the environment **[not yet verified on macOS; the Windows form is verified]**:

   ```sh
   cd ~/ctm            # the repository folder; keep it under the home folder (shared with Docker by default)
   cp .env.example .env              # the demo needs no API key; keep the database defaults
   python3.13 -m venv .venv
   .venv/bin/python -m pip install -r requirements.txt
   .venv/bin/python -m pip install -e .          # makes `import ctm` work, as on Windows
   .venv/bin/python -m pytest -q                 # expect the same counts as on Windows; tests/test_memcap.py is skipped off Windows
   ```

4. Start Kafka and PostgreSQL **[verified on Windows only]**:

   ```sh
   docker compose up -d
   docker compose ps                  # both "healthy"
   .venv/bin/python scripts/smoke/infra_smoke.py
   ```

5. Build the Spark image (needs the Dockerfile change of Section 3 on Apple Silicon; downloads Debian packages,
   PyPI packages and the Kafka connector, about 1.5 GB) **[verified on Windows only]**:

   ```sh
   docker compose --profile spark build spark
   docker compose run --rm spark python3 scripts/smoke/spark_batch_smoke.py
   ```

6. Import the bundle (checks every checksum first, copies the files into `data/processed/`, restores the two
   dumps, compares row counts, runs `ANALYZE`) **[not yet verified on macOS; the checksum, manifest and safety
   logic is unit-tested on Windows]**:

   ```sh
   .venv/bin/python scripts/demo_bundle.py verify data/demo_bundle/demo1000
   .venv/bin/python scripts/demo_bundle.py import data/demo_bundle/demo1000
   ```

   On a fresh Mac nothing exists yet, so no flag is needed. Re-importing later needs
   `--replace --fresh-target` (these flags drop only the schemas named in the bundle; on the Windows laptop the
   same command is refused because those schemas are in use there). `--files-only` copies the files and leaves
   the database alone.

7. Prepare the live segment (needs the Spark image). The initial state of the 1,000 patients is computed once.
   On Windows it has run for the same sample and rule set with 16 cores and 8 GB driver memory; with 6 cores and
   4 GB it has not run anywhere, so its time and memory on the Mac are unknown **[not yet verified on macOS]**:

   ```sh
   .venv/bin/python -m ctm.store.apply --schema stream_live --reset
   .venv/bin/python jobs/07_replay_to_kafka.py topics --recreate
   docker compose run --rm -e SPARK_DRIVER_MEMORY=4g spark python3 jobs/08_stream_match.py init-state \
       --name live --schema stream_live --sample 1000 --rules full_a_conv3 --master "local[6]" --shuffle-partitions 12
   ```

   **Warning:** `topics --recreate` deletes and recreates the default topics (`patient-events`, `trial-updates`)
   with everything in them. It must only ever be run on a machine whose default topics hold nothing we need (the
   demo Mac). Never run it on the Windows laptop, where those topics hold the recorded runs.

   The bundle holds events only for the 1,000 sample patients, so `--sample 1000` (seed 6893) must stay as is:
   another sample size draws other patients, whose events are not on the Mac.

## 5. On the day (no network needed)

Start Docker Desktop, then **[not yet verified on macOS]**:

```sh
docker compose up -d                                  # Kafka + PostgreSQL
.venv/bin/python scripts/demo_bundle.py serve         # static part: http://127.0.0.1:8893/  (schema stream_judge_1000, full rules)
```

`scripts/demo_bundle.py serve` is the same as `jobs/12_serve.py --schema stream_judge_1000 --rules full_a_conv3`.
Without `--rules full_a_conv3`, `jobs/12_serve.py` loads the pilot rules, and the rule text and thresholds of most of
the 1,795 trials would be empty (the pages then show a warning bar).

Live segment, three terminal windows **[verified on Windows only, with other schemas and sample sizes]**:

```sh
# window 1: the stream (keeps running; stop with: docker stop ctm-stream)
docker compose run --rm --name ctm-stream -e SPARK_DRIVER_MEMORY=4g spark python3 jobs/08_stream_match.py run \
    --name live --schema stream_live --rules full_a_conv3 --master "local[6]" --shuffle-partitions 12 \
    --trigger "0 seconds" --max-offsets 0
# window 2: a second web service on the live schema
.venv/bin/python scripts/demo_bundle.py serve --schema stream_live --port 8894
# window 3: tick one second before the window, then 6 simulated months at 20 s per month (about 2 minutes)
.venv/bin/python jobs/07_replay_to_kafka.py tick --at 2016-10-31T23:59:59Z
.venv/bin/python jobs/07_replay_to_kafka.py run --sample 1000 --speed 131500 --to 2017-05-01 \
    --state data/processed/stream/replayer/live.json
```

`--speed 131500` is 20 s per simulated month; use `263000` (10 s per month, the speed measured on Windows) only on
a Mac with 32 GB or more. The 1,000 patients have about 7,000 events per simulated month, so 20 s per month is
about 350 events per second; on Windows the full rule set ran at about 2,500 events per second on 16 cores.

What to click:

1. `http://127.0.0.1:8894/` (live dashboard): the simulated clock, events per second and latency move every
   2 seconds; the live list shows each status change with the record that caused it.
2. `http://127.0.0.1:8893/patient` (static, full ten years with real answers): pick a recommended patient, open
   a "candidate to ruled out" key moment, show the rule, the value and the threshold.
3. `http://127.0.0.1:8893/query`: pick a trial, show candidates per month and the criteria table; then the
   registry tab (613K trials).

### Reset between rehearsals

```sh
docker stop ctm-stream
.venv/bin/python -m ctm.store.apply --schema stream_live --reset
.venv/bin/python jobs/07_replay_to_kafka.py topics --recreate
docker compose run --rm --no-deps spark python3 jobs/08_stream_match.py clean --name live
rm -f data/processed/stream/replayer/live.json
# then step 7's init-state again
```

The `topics --recreate` line carries the same warning as in step 7: it empties the default topics, so it must only
ever be run on a machine whose default topics hold nothing we need. The static part needs no reset (the web service
is read-only).

## 6. Host memory cap on macOS

`scripts/run_capped.py` uses a Windows Job Object on Windows. On Linux it sets `RLIMIT_AS` on the command (per
process, best effort). On macOS the kernel does not enforce `RLIMIT_AS`, so no hard cap is applied: the command
runs unlimited and one warning line says so, and the summary reports the peak resident memory of the largest
child. The demo steps above do not need the cap (the bundle import hashes and copies in 1 MiB chunks; the
export runs on Windows). **[the dispatch is unit-tested on Windows with a mocked platform; not yet run on macOS]**

## 7. Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| `docker compose --profile spark build spark` fails at the PySpark step with "JAVA_HOME is not set correctly" or "java: not found" | The amd64 `JAVA_HOME` in the Dockerfile on Apple Silicon (Section 3). |
| Port 5434, 9092 or 8893 already in use | Another local PostgreSQL / Kafka / service. Set `POSTGRES_PORT` in `.env` (Compose and the host tools both read it). For Kafka set `KAFKA_PORT` (Compose) and `KAFKA_BOOTSTRAP=127.0.0.1:<port>` (host tools). For the web service use `serve --port`. |
| Host tools cannot reach Kafka on `localhost` | Use `127.0.0.1`: the broker advertises `127.0.0.1:9092`, and `localhost` may resolve to `::1`. |
| `import` stops with "schema(s) already exist" | A previous import. Add `--replace --fresh-target` on the Mac. |
| `import` stops with "bundle is damaged" | The copy was incomplete; copy the folder again and run `verify`. |
| `pg_restore` fails with "unsupported version" | The bundle was dumped by PostgreSQL 18.7; the Mac must run the same `postgres:18.7` image. |
| Spark container killed (exit 137) or the stream falls behind | Docker Desktop memory too small: raise it, or lower `SPARK_DRIVER_MEMORY`, `local[N]`, or the replay speed. |
| Patient page shows no records for a patient | The events schema is `web_dev` (the default of `serve`); check that `web_dev.events` was restored. |
| Dashboard shows "idle" during the live segment | The stream is not running or has not caught up: check window 1; the first batch loads the initial state first. |
| Mac goes to sleep or Docker Desktop pauses during the talk | Turn off sleep and Docker Desktop's "Resource Saver" before the demo. |
