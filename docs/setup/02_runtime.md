# Runtime environment: Kafka, PostgreSQL, Spark

Written 2026-11-24. Everything runs on this laptop.

## 1. What runs where

| Component | Runs where | Version | Address |
|---|---|---|---|
| Kafka (single node, KRaft, no ZooKeeper) | Docker container `ctm-kafka` | apache/kafka 4.3.2 | `127.0.0.1:9092` from Windows; `kafka:19092` between containers |
| PostgreSQL | Docker container `ctm-postgres` | postgres 18.7 | `127.0.0.1:5434` from Windows; `postgres:5432` between containers |
| Spark (batch and streaming) | Docker container `spark` (started on demand, deleted after use) | PySpark 4.2.1, Python 3.13, OpenJDK 21 | Spark UI at `http://127.0.0.1:4040` while running |
| Other Python tools (FastAPI, tests, LLM calls, etc.) | Windows host `.venv` | Python 3.13.5 | — |

Ports are bound only to 127.0.0.1; other machines on the LAN cannot connect.

Why PostgreSQL uses 5434: on this machine 5432 is already taken by a Windows PostgreSQL, and 5433 by another project (soma-postgres).

## 2. Why Spark runs in Docker

Both approaches were tried:

| Approach | Result |
|---|---|
| A: run PySpark directly on the Windows host | Reading JSON works. Writing Parquet fails: `HADOOP_HOME and hadoop.home.dir are unset`. Hadoop needs `winutils.exe` and `hadoop.dll` to write local files on Windows; Apache does not provide these two files officially, they can only be downloaded from third parties, and we do not use them. It also needs `-Djdk.net.unixdomain.tmpdir` set before it will start. So this was dropped. |
| B: run Spark in a Docker container | Batch, streaming and checkpoints all work. **This one is adopted.** |

The Spark image is a small Dockerfile of our own (`docker/spark/Dockerfile`): the official `python:3.13-slim` image, plus Debian's OpenJDK 21, then PySpark 4.2.1 installed with pip. This way the Python in the container and the host `.venv` are both 3.13. The Kafka connector jar is downloaded from Maven Central when the image is built, so streaming does not need network access.

Directories seen inside the container:

| Inside the container | Maps to |
|---|---|
| `/workspace` | The whole repository (including `data/`), the same files as on Windows |
| `/scratch` | Docker's own disk (volume `ctm_spark-scratch`), much faster than `/workspace`; Spark's temporary files go here |

## 3. Versions

| Item | Version | Where it is set |
|---|---|---|
| Kafka | 4.3.2 | `docker-compose.yml` |
| PostgreSQL | 18.7 | `docker-compose.yml` |
| PySpark / Spark | 4.2.1 (Scala 2.13) | `docker/spark/requirements.txt` |
| Kafka connector | `org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1` | Determined automatically by the PySpark version |
| pandas in the container | 2.3.3 (PySpark 4.2.1 does not fully support pandas 3) | `docker/spark/requirements.txt` |
| Host Python packages | See `requirements.txt` (all versions pinned) | `requirements.txt` |

All host packages were checked on PyPI to confirm they support Python 3.13.

## 4. Start and stop

First use (only once):

```powershell
cd D:\Desktop\E6893\project
& "D:\Program Files\python\python.exe" -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
docker compose --profile spark build spark      # build the Spark image; takes a few minutes
```

Day to day:

```powershell
docker compose up -d          # start Kafka and PostgreSQL (not spark)
docker compose ps             # check status; both should be healthy
docker compose stop           # stop; data is kept
docker compose down           # remove containers; data stays in the volumes
docker compose down -v        # delete the data too (careful)
```

Both services have `restart: unless-stopped`, so they come up by themselves when Docker Desktop opens.

Connect to the database:

```powershell
docker compose exec postgres psql -U ctm -d ctm
```

## 5. How to run Spark jobs

Scripts live in the repository and run in the container. Paths are written relative to the repository root:

```powershell
docker compose run --rm spark python3 scripts/smoke/spark_batch_smoke.py
```

`run` automatically checks first that Kafka and PostgreSQL are healthy. `--rm` means the temporary container is deleted after the run.

When writing Spark code in the container:

- Connect to Kafka with `kafka:19092` and to PostgreSQL with `postgres:5432`. The environment variables `KAFKA_BOOTSTRAP`, `PG_HOST`, `PG_PORT` are already set.
- Reading Kafka needs `spark.jars.packages=org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1` and `spark.jars.ivy=/opt/ivy`. `spark_session(..., kafka=True)` in `scripts/smoke/_common.py` already does this and can be copied.
- Driver memory defaults to 8g and can be changed with an environment variable: `docker compose run --rm -e SPARK_DRIVER_MEMORY=10g spark ...`

## 6. Smoke tests

| Script | Runs where | What it does | Today's result |
|---|---|---|---|
| `scripts/smoke/infra_smoke.py` | host `.venv` | Writes 5,000 messages to Kafka and reads them back; creates a PostgreSQL table and writes 5,000 rows twice (the second pass is an update) | All match |
| `scripts/smoke/spark_batch_smoke.py` | spark container | Generates 20,000 rows of JSON, converts to Parquet, reads back and counts rows | 20,000 = 20,000 = 20,000 |
| `scripts/smoke/spark_stream_smoke.py` | spark container | See below | All passed |
| `scripts/smoke/spark_io_bench.py` | spark container | 1 GB read/write speed, see section 7 | — |

Run:

```powershell
.venv\Scripts\python scripts\smoke\infra_smoke.py
docker compose run --rm spark python3 scripts/smoke/spark_batch_smoke.py
docker compose run --rm spark python3 scripts/smoke/spark_stream_smoke.py 20000
docker compose run --rm spark python3 scripts/smoke/spark_io_bench.py
```

Steps of the streaming test (N = 20,000):

1. Write N messages to Kafka.
2. Start the streaming job, reading only part of the messages per batch; stop it after 2 batches (simulating a mid-run stop). The database then has about 10,000 rows.
3. Restart from the same checkpoint and read the rest. The database has exactly N rows.
4. Start once more with no new messages. The job reads 0 messages; the database still has N rows.
5. Write 4,000 more messages and start again. The database has exactly N + 4,000 rows.

Every step checks "how many times the same message was written" (column `times_seen` in the table); the maximum is always 1, no duplicates.
The sink uses `foreachBatch` plus `INSERT ... ON CONFLICT DO UPDATE`. Even if a batch is replayed after a crash, updating by primary key adds no extra rows.

Not yet tested: killing the container outright (not a normal stop) and then restarting. By Spark's design, the last batch may be replayed once; the primary-key update above covers that.

## 7. Read/write speed (1 GB of synthetic data)

Data: 60,749 JSON records, about 17.3 KB each, structured like ClinicalTrials.gov records, 1.00 GiB in total. Spark uses 24 cores.

| Step | Data in `data/tmp` (Windows disk) | Data in `/scratch` (Docker disk) |
|---|---|---|
| Read JSON, infer schema automatically, then count rows | 5.5–10.2 seconds | 2.2 seconds |
| Read JSON with a given schema, count rows | 1.9–2.1 seconds | 0.2 seconds |
| JSON to Parquet (snappy) | 6.5–7.7 seconds | 1.4 seconds |
| Read Parquet, count rows | 0.8–0.9 seconds | 0.2 seconds |
| Parquet size | 263 MiB (26% of the JSON) | Same as left |

The `data/tmp` column was run three times; the table shows the range.

Scaled up to the 10.6 GB full trial registry (data in `data/raw/`, i.e. the Windows disk):

| Step | Linear estimate |
|---|---|
| Infer schema | about 1–2 minutes |
| Convert to Parquet | about 1–1.5 minutes |

In practice it may be slower; allow **5 to 15 minutes**. Reasons:

- When measured, the files had just been written and were still in the memory cache. The first read of 10.6 GB of cold data will be slower.
- Real records have many more fields than the synthetic data (hundreds of nested fields), so schema inference and writing Parquet both take longer.
- Suggestion: infer the schema once on a small part of the data, save it, and give the schema directly for the full run, saving a whole pass over the data.

If the Windows disk is too slow, copy the raw data to `/scratch` first and read from there; that is about 5 times faster.

## 8. Resources

`docker info` shows Docker can use **24 cores and 15.3 GiB of memory** (WSL2 gives half of the host memory by default). There is no `.wslconfig` on this machine.

That is enough: Kafka about 1 GB, PostgreSQL very little, Spark driver 8 GB by default. If Spark needs more memory later, write in `%USERPROFILE%\.wslconfig`:

```ini
[wsl2]
memory=20GB
```

Then run `wsl --shutdown` and restart Docker Desktop. No change is needed for now.

## 9. Environment variables

`docker-compose.yml` reads these variables. All have defaults, so it runs without setting them. The defaults are only for local development.

| Variable | Default |
|---|---|
| `POSTGRES_USER` | `ctm` |
| `POSTGRES_PASSWORD` | `ctm_dev` |
| `POSTGRES_DB` | `ctm` |
| `POSTGRES_PORT` | `5434` |
| `KAFKA_PORT` | `9092` |
| `SPARK_DRIVER_MEMORY` | `8g` |
| `SPARK_UI_PORT` | `4040` |

Scripts also read `KAFKA_BOOTSTRAP`, `PG_HOST`, `PG_PORT` (already set in the spark container).

## 10. Common pitfalls

- **To connect to Kafka from Windows, write `127.0.0.1:9092`, not `localhost:9092`.** `localhost` may resolve to IPv6 `::1` first, while the port is bound only on IPv4, so every connection stalls for 2 seconds before retrying.
- **The PostgreSQL port is 5434, not 5432** (or whatever `POSTGRES_PORT` says, see the next item). 5432 is another PostgreSQL on this machine; connecting to the wrong one gives a wrong-password or database-does-not-exist error.
- **Windows can reserve the PostgreSQL port.** On 2026-12-03, after a reboot, Windows had reserved the TCP range 5433–5532 on this laptop
  (`netsh interface ipv4 show excludedportrange protocol=tcp` lists the reserved ranges), so Docker could not publish 5434 and the
  PostgreSQL container did not come up. Fix: publish another host port. Set `POSTGRES_PORT` for the container
  (`$env:POSTGRES_PORT="15434"; docker compose up -d postgres`, which recreates the container; the data volume is kept) and `PG_PORT`
  for every host command that talks to the database (`$env:PG_PORT="15434"`, in each new PowerShell window; host tools fall back to
  `POSTGRES_PORT`, then 5434). Inside the spark container nothing changes (`postgres:5432`). We are on 15434 since then.
- **Do not run PySpark on the Windows host.** Writing Parquet fails (no winutils). pyspark is not installed in the host `.venv`.
- **pandas is 2.3.3 in the container and 3.1.1 on the host.** Where Spark code uses pandas, the container version is the one that counts.
- Checkpoints under `data/` (Windows disk) work fine; changing the checkpoint directory means reading from the beginning.
- After changing files under `docker/spark/`, rebuild the image: `docker compose --profile spark build spark`.
- `docker compose down -v` deletes all data in Kafka and the database.
