"""Job 02: split every study's eligibility text into criteria rows (Parquet).

    docker compose run --rm spark python3 jobs/02_split_criteria.py
    # scaling runs (output to /scratch, not to data/processed):
    docker compose run --rm spark python3 jobs/02_split_criteria.py --master "local[4]" --bench
    docker compose run --rm spark python3 jobs/02_split_criteria.py --master "local[4]" --bench --sample 20

Input : data/processed/trials/     (job 01)
Output: data/processed/criteria/   (one row per top-level criterion; see src/ctm/trials/split.py)
Log   : data/processed/stats/job02_split[_<master>_<sample>].json

The splitter itself is pure Python (ctm.trials.split); Spark runs it with mapInPandas.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import IntegerType, StringType, StructField, StructType  # noqa: E402

from ctm.trials.sparkutil import CRITERIA_DIR, STATS_DIR, TRIALS_DIR, Timer, spark_session, write_json  # noqa: E402

OUT_SCHEMA = StructType([
    StructField("criterion_id", StringType(), False),
    StructField("nct_id", StringType(), False),
    StructField("polarity", StringType(), False),
    StructField("seq", IntegerType(), False),
    StructField("text", StringType(), False),
    StructField("heading", StringType(), True),
    StructField("n_children", IntegerType(), False),
    StructField("n_chars", IntegerType(), False),
    StructField("text_hash", StringType(), False),
])
COLS = [f.name for f in OUT_SCHEMA.fields]
N_PARTITIONS = 96  # fixed for every master so the scaling runs do the same work


def split_batches(batches):
    import pandas as pd

    from ctm.trials.split import split_study

    for pdf in batches:
        out = []
        for nct, text in zip(pdf["nct_id"], pdf["eligibility_text"]):
            out.extend(split_study(nct, text))
        yield pd.DataFrame(out, columns=COLS) if out else pd.DataFrame({c: [] for c in COLS})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--master", default=None, help='e.g. "local[8]" (default: local[*])')
    ap.add_argument("--sample", type=int, default=100, help="percent of studies, chosen by crc32(nct_id) %% 100")
    ap.add_argument("--bench", action="store_true", help="write to /scratch/bench/criteria (keeps data/processed intact)")
    args = ap.parse_args()

    t = Timer()
    spark = spark_session("ctm-02-split-criteria", master=args.master)
    t.mark("spark_start_s")
    master = spark.sparkContext.master
    out_dir = f"/scratch/bench/criteria_{master.replace('[', '_').replace(']', '')}_{args.sample}" if args.bench else str(CRITERIA_DIR)

    trials = spark.read.parquet(str(TRIALS_DIR)).select("nct_id", "eligibility_text")
    if args.sample < 100:
        trials = trials.where((F.crc32(F.col("nct_id")) % 100) < args.sample)
    trials = trials.repartition(N_PARTITIONS, "nct_id")

    crit = trials.mapInPandas(split_batches, schema=OUT_SCHEMA)
    crit.write.mode("overwrite").option("compression", "zstd").parquet(out_dir)
    t.mark("split_and_write_s")

    # ---- counts (separate, cheap passes over the outputs)
    written = spark.read.parquet(out_dir)
    n_rows = written.count()
    by_pol = {r["polarity"]: r["count"] for r in written.groupBy("polarity").count().collect()}
    n_studies_with_rows = written.select("nct_id").distinct().count()
    src = spark.read.parquet(str(TRIALS_DIR))
    if args.sample < 100:
        src = src.where((F.crc32(F.col("nct_id")) % 100) < args.sample)
    n_in = src.count()
    n_with_text = src.where(F.col("eligibility_text").isNotNull() & (F.trim("eligibility_text") != "")).count()
    dup_ids = n_rows - written.select("criterion_id").distinct().count()
    t.mark("checks_s")

    log = {
        "job": "02_split_criteria",
        "master": master,
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "partitions": N_PARTITIONS,
        "sample_percent": args.sample,
        "output": out_dir,
        "studies_in": n_in,
        "studies_with_text": n_with_text,
        "studies_with_rows": n_studies_with_rows,
        "criteria_rows": n_rows,
        "rows_by_polarity": by_pol,
        "duplicate_criterion_ids": dup_ids,
        "timing_s": t.marks,
        "wall_time_s": t.mark("total_s"),
    }
    name = "job02_split.json" if not args.bench else f"job02_bench_{master.replace('[', '').replace(']', '')}_{args.sample}.json"
    write_json(STATS_DIR / name, log)
    print(log)
    spark.stop()


if __name__ == "__main__":
    main()
