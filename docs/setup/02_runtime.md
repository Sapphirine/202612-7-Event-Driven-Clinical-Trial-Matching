# Runtime: Kafka, PostgreSQL, Spark

How to set up and run the services. Everything runs on one machine with Docker.

## What runs where

| Component | Runs in | Version | Address |
|---|---|---|---|
| Kafka (single node, KRaft) | container `ctm-kafka` | apache/kafka 4.3.2 | `127.0.0.1:9092` from the host; `kafka:19092` between containers |
| PostgreSQL | container `ctm-postgres` | postgres 18.7 | `127.0.0.1:5434` from the host (`POSTGRES_PORT`); `postgres:5432` between containers |
| Spark, batch and streaming | container `spark`, started per job and removed after it | PySpark 4.2.1 (Scala 2.13), Python 3.13, OpenJDK 21 | Spark UI at `http://127.0.0.1:4040` while a job runs |
| Everything else (API, tests, model calls) | host `.venv` | Python 3.13 | |

Ports are bound to 127.0.0.1 only, so other machines on the network cannot connect.

Spark runs in a container because on a Windows host it cannot write Parquet without the unofficial `winutils.exe` and `hadoop.dll`, which we do not use. The image (`docker/spark/Dockerfile`) is `python:3.13-slim` with Debian's OpenJDK 21 and PySpark from pip, so the container and the host use the same Python version. The Kafka connector jar is fetched when the image is built, so jobs need no network.

Inside the container, `/workspace` is the repository (including `data/`), and `/scratch` is a Docker volume (`ctm_spark-scratch`) for Spark's temporary files. Reading from `/scratch` is about five times faster than from the host disk; copy large inputs there if the host disk is slow.

Versions are pinned in `docker-compose.yml` (Kafka, PostgreSQL), `docker/spark/requirements.txt` (PySpark; pandas 2.3.3 in the container, because PySpark 4.2.1 does not fully support pandas 3) and `requirements.txt` (host packages).

## First use

```bash
python3.13 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt -e .
docker compose --profile spark build spark     # a few minutes
```

On Windows use `py -3.13 -m venv .venv` and `.venv\Scripts\python`.

## Day to day

```bash
docker compose up -d          # start Kafka and PostgreSQL (not Spark)
docker compose ps             # both should be healthy
docker compose stop           # stop; data is kept
docker compose down           # remove the containers; data stays in the volumes
docker compose down -v        # also delete all Kafka and database data
docker compose exec postgres psql -U ctm -d ctm
```

Both services restart with Docker Desktop (`restart: unless-stopped`).

## Running Spark jobs

Scripts are run inside the container with paths relative to the repository root:

```bash
docker compose run --rm spark python3 scripts/smoke/spark_batch_smoke.py
```

`run` waits until Kafka and PostgreSQL are healthy; `--rm` removes the container afterwards.

- Inside the container connect to `kafka:19092` and `postgres:5432`; `KAFKA_BOOTSTRAP`, `PG_HOST` and `PG_PORT` are already set.
- Reading Kafka needs `spark.jars.packages=org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1` and `spark.jars.ivy=/opt/ivy`; `spark_session(..., kafka=True)` in `scripts/smoke/_common.py` sets both.
- Driver memory is 8g by default: `docker compose run --rm -e SPARK_DRIVER_MEMORY=10g spark ...`.
- Docker Desktop on WSL2 gets half of the host memory by default. If Spark needs more, set `memory=20GB` under `[wsl2]` in `%USERPROFILE%\.wslconfig`, run `wsl --shutdown` and restart Docker Desktop.

## Smoke tests

```bash
.venv/bin/python scripts/smoke/infra_smoke.py
docker compose run --rm spark python3 scripts/smoke/spark_batch_smoke.py
docker compose run --rm spark python3 scripts/smoke/spark_stream_smoke.py 20000
docker compose run --rm spark python3 scripts/smoke/spark_io_bench.py
```

| Script | Where | What it checks |
|---|---|---|
| `infra_smoke.py` | host | writes 5,000 Kafka messages and reads them back; writes 5,000 PostgreSQL rows twice (the second pass updates) |
| `spark_batch_smoke.py` | container | JSON to Parquet and back, row counts equal |
| `spark_stream_smoke.py N` | container | writes N messages, stops the stream after two batches, restarts from the checkpoint, restarts with no new input, then adds 4,000 messages; each step must give exactly the expected row count with no message written twice |
| `spark_io_bench.py` | container | read and write speed on 1 GB of registry-like JSON, host disk against `/scratch` |

The streaming smoke test writes with `foreachBatch` and `INSERT ... ON CONFLICT DO UPDATE`, so a batch replayed after a crash adds no rows.

## Environment variables

`docker-compose.yml` reads these; all have defaults meant for local development only.

| Variable | Default |
|---|---|
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` | `ctm` / `ctm_dev` / `ctm` |
| `POSTGRES_PORT` | `5434` |
| `KAFKA_PORT` | `9092` |
| `SPARK_DRIVER_MEMORY` | `8g` |
| `SPARK_UI_PORT` | `4040` |

Host scripts also read `KAFKA_BOOTSTRAP`, `PG_HOST` and `PG_PORT`; `PG_PORT` falls back to `POSTGRES_PORT`, then 5434.

## Troubleshooting

- **Connections from the host stall for about 2 seconds.** Use `127.0.0.1`, not `localhost`: on Windows `localhost` may resolve to `::1` first, while the ports are bound on IPv4 only.
- **Wrong password or "database does not exist".** You are probably talking to another PostgreSQL on 5432. Ours is on `POSTGRES_PORT` (5434 by default).
- **The PostgreSQL container does not start because the port is unavailable.** Windows can reserve port ranges after a reboot (`netsh interface ipv4 show excludedportrange protocol=tcp` lists them). Pick a free port and set it for the container and for every host shell that talks to the database, for example in PowerShell `$env:POSTGRES_PORT="15434"; docker compose up -d postgres` and `$env:PG_PORT="15434"`. Recreating the container keeps the data volume; inside the Spark container nothing changes.
- **PySpark on the host fails to write Parquet.** Run Spark only in the container; pyspark is not installed in the host `.venv`.
- **A Spark job behaves differently after editing `docker/spark/`.** Rebuild the image with `docker compose --profile spark build spark`.
- **A stream starts from the beginning.** Changing its checkpoint folder makes Spark read the topic from the start.
- **All data is gone.** `docker compose down -v` deletes the Kafka and database volumes.
