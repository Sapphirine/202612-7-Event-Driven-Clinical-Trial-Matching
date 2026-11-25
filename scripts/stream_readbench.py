"""Kafka read + parse cost alone (runs in the spark container), for the "where does the time go" split.

    docker compose run --rm spark python3 scripts/stream_readbench.py --master local[16]

Reads the whole patient-events topic as a batch query with the same parsing as the streaming job,
(a) read + parse + count, (b) the same plus the shuffle by patient (groupBy count). Prints JSON.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ctm.stream.config import EVENTS_TOPIC, kafka_bootstrap  # noqa: E402
from ctm.stream.spark_job import spark_session  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--master", default="local[16]")
    ap.add_argument("--partitions", type=int, default=24)
    a = ap.parse_args(argv)
    from pyspark.sql import functions as F

    spark = spark_session("ctm-readbench", a.master, a.partitions, kafka=True)
    raw = (spark.read.format("kafka").option("kafka.bootstrap.servers", kafka_bootstrap())
           .option("subscribe", EVENTS_TOPIC).option("startingOffsets", "earliest")
           .option("endingOffsets", "latest").option("minPartitions", str(a.partitions)).load())
    parsed = (raw.select(F.col("value").cast("string").alias("value"), F.unix_millis("timestamp").alias("kafka_ts"))
              .withColumn("j", F.from_json("value", "patient_id string, ts string, kind string"))
              .select("value", "kafka_ts", F.col("j.patient_id").alias("patient_id"),
                      F.to_timestamp(F.col("j.ts")).alias("ts")))
    out = {"master": a.master}
    for name, df in (("read_parse_count", parsed.filter(F.col("ts").isNotNull())),
                     ("read_parse_shuffle_by_patient", parsed.groupBy("patient_id").count())):
        df.count()  # warm-up (JIT, connector)
        t = time.perf_counter()
        n = df.count() if name.startswith("read_parse_count") else df.agg(F.sum("count")).first()[0]
        s = time.perf_counter() - t
        out[name] = {"rows": int(n), "s": round(s, 2), "rows_per_s": round(n / s, 1)}
    print(json.dumps(out))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
