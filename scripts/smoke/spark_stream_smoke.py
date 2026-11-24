"""Streaming smoke test: Kafka -> Spark Structured Streaming -> foreachBatch upsert into PostgreSQL.

Run in the spark container:
  docker compose run --rm spark python3 scripts/smoke/spark_stream_smoke.py [N]

Steps (each run uses a fresh topic, table and checkpoint):
  1. produce N messages to Kafka (Spark batch write)
  2. start the stream with small micro-batches, stop it after 2 batches (simulated crash/stop)
  3. restart from the same checkpoint (trigger=availableNow) -> expect N rows
  4. restart again with no new data                         -> expect 0 new rows processed
  5. produce M more, restart                                -> expect N+M rows
After each step: row count, and max(times_seen) (how often any key was upserted).
times_seen > 1 would mean a message was written twice.
"""
import shutil
import sys
import time
import uuid

import psycopg
from pyspark.sql import functions as F

from _common import KAFKA_BOOTSTRAP, PG_DSN, TMP, spark_session

N = int(sys.argv[1]) if len(sys.argv) > 1 else 10000
M = max(1, N // 5)
RUN = uuid.uuid4().hex[:8]
TOPIC = f"smoke-stream-{RUN}"
TABLE = "smoke_stream_events"
CKPT = TMP / "smoke_stream" / RUN / "checkpoint"


def produce(spark, start: int, n: int) -> None:
    df = (spark.range(start, start + n)
          .select(F.col("id").cast("string").alias("key"),
                  F.to_json(F.struct(F.col("id").alias("event_id"),
                                     (F.col("id") % 97).alias("patient_id"),
                                     F.lit("lab").alias("kind"))).alias("value")))
    df.write.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP).option("topic", TOPIC).save()


def upsert_batch(batch_df, batch_id: int) -> None:
    dsn = PG_DSN

    def write_partition(rows):
        rows = [(r.event_id, r.patient_id, r.kind, batch_id) for r in rows]
        if not rows:
            return
        with psycopg.connect(dsn) as conn, conn.cursor() as cur:
            cur.executemany(
                f"insert into {TABLE} (event_id, patient_id, kind, batch_id, times_seen) "
                f"values (%s, %s, %s, %s, 1) "
                f"on conflict (event_id) do update set times_seen = {TABLE}.times_seen + 1, "
                f"batch_id = excluded.batch_id",
                rows,
            )

    batch_df.foreachPartition(write_partition)


def stream(spark, trigger: dict, max_per_trigger: int | None = None):
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
              .option("subscribe", TOPIC)
              .option("startingOffsets", "earliest"))
    if max_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", max_per_trigger)
    parsed = (reader.load()
              .select(F.from_json(F.col("value").cast("string"),
                                  "event_id long, patient_id long, kind string").alias("e"))
              .select("e.*"))
    return (parsed.writeStream.foreachBatch(upsert_batch)
            .option("checkpointLocation", str(CKPT))
            .trigger(**trigger)
            .start())


def check(label: str, expect: int) -> bool:
    with psycopg.connect(PG_DSN) as conn:
        cnt, mx = conn.execute(f"select count(*), coalesce(max(times_seen),0) from {TABLE}").fetchone()
    ok = cnt == expect and mx == 1
    print(f"[stream] {label}: rows={cnt} expected={expect} max_times_seen={mx} -> {'OK' if ok else 'FAIL'}")
    return ok


def main() -> None:
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        conn.execute(f"drop table if exists {TABLE}")
        conn.execute(f"create table {TABLE} (event_id bigint primary key, patient_id bigint, kind text, "
                     f"batch_id bigint, times_seen int not null)")
    shutil.rmtree(CKPT.parent, ignore_errors=True)

    spark = spark_session("stream-smoke", kafka=True)
    print(f"[stream] topic={TOPIC} checkpoint={CKPT} N={N} M={M}")
    results = []

    produce(spark, 0, N)

    # 2. partial run, then stop
    t0 = time.time()
    q = stream(spark, {"processingTime": "1 second"}, max_per_trigger=max(1, N // 4))
    while sum(1 for p in q.recentProgress if p["numInputRows"] > 0) < 2 and time.time() - t0 < 300:
        time.sleep(0.2)
    q.stop()
    with psycopg.connect(PG_DSN) as conn:
        partial = conn.execute(f"select count(*) from {TABLE}").fetchone()[0]
    print(f"[stream] stopped after {len(q.recentProgress)} batches, rows so far={partial} ({time.time()-t0:.1f}s)")

    # 3. restart, drain
    t0 = time.time()
    q = stream(spark, {"availableNow": True})
    q.awaitTermination()
    print(f"[stream] restart drained in {time.time()-t0:.1f}s")
    results.append(check("after restart", N))

    # 4. restart, nothing new
    q = stream(spark, {"availableNow": True})
    q.awaitTermination()
    new_rows = sum(p["numInputRows"] for p in q.recentProgress)
    print(f"[stream] idle restart processed {new_rows} input rows (expected 0)")
    results.append(new_rows == 0)
    results.append(check("after idle restart", N))

    # 5. more data
    produce(spark, N, M)
    q = stream(spark, {"availableNow": True})
    q.awaitTermination()
    results.append(check("after producing M more", N + M))

    spark.stop()
    print(f"[stream] overall -> {'OK' if all(results) else 'FAIL'}")
    shutil.rmtree(CKPT.parent, ignore_errors=True)
    if not all(results):
        sys.exit(1)


if __name__ == "__main__":
    main()
