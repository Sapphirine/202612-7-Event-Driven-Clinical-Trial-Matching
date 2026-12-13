# Restoring the demo

The demo does not need the full pipeline. The data package ctm-data-v1 ([Data section of the
README](../../README.md#data)) holds everything the web pages and the live demo read for the 1,000-patient
sample: the processed files under `data/` and a database-only demo bundle under `demo/`. Restored on any machine
with Docker (Windows, Linux or macOS), the demo needs no network, no API key and no Spark job other than the live
stream itself.

## What the demo shows

| Part | Data | Needs |
|---|---|---|
| Stored run: Live, Patient, Trials and How it works pages | schema `stream_judge_1000`: the 1,000-patient sample, full rule set, real Haiku answers, the finished ten-year stream; `web_dev.events` for the patient page | PostgreSQL and the web service |
| Live demo: the pipeline running, records sent from the page | the same 1,000 patients replayed through Kafka and Spark into a new schema `stream_live` | Kafka, PostgreSQL, the Spark image ([../demo.md](../demo.md)) |

If the live part cannot run (for example for lack of memory), the stored run still works.

## What a demo bundle contains

A demo bundle is one folder written by `scripts/demo_bundle.py export` (`data/demo_bundle/<name>/` by default,
not tracked). The `demo/` folder of the data package is such a bundle with the database part only; the files
come with the package's `data/` folder instead.

| Path in the bundle | Content |
|---|---|
| `db/stream_judge_1000.dump` | the schema of the stored run, PostgreSQL custom format |
| `db/web_dev_events.dump` | table `web_dev.events`: the records of the 1,000 sample patients, for the patient page |
| `files/data/processed/...` | only in a bundle with files (not in the package): rule sets `full_a` and `pilot_v2`, patients, code vocabulary, the statistics files the pages read, and the events of the 1,000 sample patients |
| `manifest.json` | format `ctm-demo-bundle/1`; every file with its size and SHA-256, and the exact row count of every table at export |

The restored database takes about 1.8 GB; allow about 15 GB of free disk for Docker images, the database and
the live stream's checkpoint.

## Requirements

- Docker (Docker Desktop on Windows and macOS) with Kafka and PostgreSQL from `docker-compose.yml`; give Docker
  at least 4 GB of memory for the stored run, and see [../demo.md](../demo.md#requirements) for the live demo.
- Python 3.12 or newer and Git.
- Internet access for the first setup; building the Spark image downloads about 1.5 GB.

## Set up and restore

Run everything from the repository root. `python` may be `py` on Windows or `python3` elsewhere; after step 1
the project environment is `.venv\Scripts\python` on Windows and `.venv/bin/python` elsewhere.

1. Create the environment and run the tests:

   ```
   python scripts/bootstrap.py
   ```

2. Copy `.env.example` to `.env` (the demo needs no API key). Start Kafka and PostgreSQL, check them, and build
   the Spark image (only needed for the live demo):

   ```
   docker compose up -d
   docker compose ps                                   # both "healthy"
   .venv/bin/python scripts/smoke/infra_smoke.py
   docker compose --profile spark build spark
   ```

3. Download, check and unpack the data package in the repository root, and copy its `data/` folder into the
   repository's `data/`, as described in the [Data section of the README](../../README.md#data). This puts the
   rule sets, patients, vocabulary, statistics and the 1,000 sample patients' events in place.

4. Check the demo bundle and import it:

   ```
   .venv/bin/python scripts/demo_bundle.py verify ctm-data-v1/demo
   .venv/bin/python scripts/demo_bundle.py import ctm-data-v1/demo
   ```

   `verify` checks the size and SHA-256 of every file against `manifest.json` and prints `OK` or `FAILED`.
   `import` runs the same check first and changes nothing if any file is damaged; it then copies the bundle's
   files, if it has any, into `data/processed/` (an existing file with different content is left alone unless
   `--overwrite-files`),
   restores the two dumps with `pg_restore` inside the `ctm-postgres` container (`--pg-dump local` uses a local
   `pg_restore` instead), compares every table's row count with the manifest and runs `ANALYZE`. It ends with
   `[check] all row counts match the manifest`.

   Importing again needs `--replace`, which drops only the schemas named in the bundle. The schemas of a full
   pipeline installation (`stream`, `web_dev`, `stream_judge_1000` and a few others) are protected: on a machine
   used only for the demo add `--fresh-target` as well. `--files-only` copies the files and leaves the database
   alone.

## Run it

Stored run:

```
.venv/bin/python scripts/demo_bundle.py serve          # http://127.0.0.1:8893/
```

`serve` is the same as `jobs/12_serve.py --schema stream_judge_1000 --events-schema web_dev --rules full_a_conv3`.
Without `--rules full_a_conv3` the service loads the pilot rules, and most trials would show no rule text (the
pages then show a warning bar).

Live demo: follow [../demo.md](../demo.md) from `python scripts/demo_live.py preflight`. The package holds what
`preflight` checks for (rule set, processed data, `web_dev.events`); the starting state of the stream is
computed on the first `start`. Keep the sample at 1,000 patients (seed 6893): another sample draws other
patients, whose events are not in the package.

## Making a bundle

On an installation that holds the full processed data and the stored run `stream_judge_1000`, when nothing
else is loading PostgreSQL:

```
python scripts/run_capped.py --max-gb 4 -- python scripts/demo_bundle.py plan
python scripts/run_capped.py --max-gb 4 -- python scripts/demo_bundle.py export --name demo1000
python scripts/demo_bundle.py verify data/demo_bundle/demo1000
```

`plan` prints what would be exported with estimated sizes and changes nothing. Files are hashed and copied in
1 MiB chunks and event files are filtered one row group at a time, so memory stays small.

## Memory cap

`scripts/run_capped.py` uses a Job Object on Windows and `RLIMIT_AS` on Linux. macOS does not enforce
`RLIMIT_AS`, so there the command runs without a hard cap, with one warning line and the peak resident memory in
the summary. Restoring and serving the demo do not need the cap.

## Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| Port 5434, 9092 or 8893 already in use | Another local service. Set `POSTGRES_PORT` in `.env`; for Kafka set `KAFKA_PORT` and `KAFKA_BOOTSTRAP=127.0.0.1:<port>`; for the web service use `serve --port` |
| Host tools cannot reach Kafka on `localhost` | Use `127.0.0.1`; `localhost` may resolve to `::1` |
| `import` stops with "schema(s) already exist" | A previous import; add `--replace` (and `--fresh-target` on a demo-only machine) |
| `import` stops with "bundle is damaged" | The download or copy is incomplete; check the archive's SHA-256, unpack again and run `verify` |
| `pg_restore` fails with "unsupported version" | The bundle was dumped by PostgreSQL 18.7; use the `postgres:18.7` image of `docker-compose.yml` |
| The patient page shows no records | Check that `web_dev.events` was restored (the default events schema of `serve`) |
| Spark container killed (exit 137) or the stream falls behind | Too little memory for Docker; raise it, or lower the replay rate ([../demo.md](../demo.md)) |
| The machine sleeps or Docker Desktop pauses during a presentation | Turn off sleep and Docker Desktop's Resource Saver beforehand |
