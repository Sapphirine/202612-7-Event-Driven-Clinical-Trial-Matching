"""Build the patient event table and code vocabulary from Synthea CSV output.

Run inside the Spark container (repo mounted at /workspace):

    docker compose run --rm -e SPARK_DRIVER_MEMORY=5g -e PYTHONPATH=/workspace/src spark \
        python3 jobs/04_build_patient_events.py \
        --cohort base=data/synthea/full_base --cohort enriched=data/synthea/full_enriched \
        --out data/processed

Outputs (contract shared with the streaming / rule code; see docs/results/02_patients.md):
    <out>/patients/                one row per patient (single Parquet file)
    <out>/events/phase=<history|replay>/ym=<YYYY-MM>/part-*.parquet
                                   one file per month, rows sorted by (ts, patient_id, event_id)
    <out>/events/_MANIFEST.json    counts, data-check results, fingerprints, stats, timings
    <out>/events_sample.jsonl      first 2,000 replay events (Kafka message format)
    <out>/vocab/vocab.parquet      + vocab_<group>.csv
After writing, the data checks in ctm.patients.checks run on the written files and the
job exits non-zero if any fails.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from ctm.patients import build as B  # noqa: E402
from ctm.patients import checks as K  # noqa: E402
from ctm.patients import codes as C  # noqa: E402
from ctm.patients import stats as S  # noqa: E402
from ctm.patients.vocab import finish_vocab, write_vocab  # noqa: E402


def spark_session() -> SparkSession:
    b = (SparkSession.builder.appName("04_build_patient_events")
         .master(os.getenv("SPARK_MASTER", "local[8]"))
         .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "5g"))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "64"))
         .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
         .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
         .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
         .config("spark.ui.showConsoleProgress", "false"))
    if Path("/scratch").is_dir():
        b = b.config("spark.local.dir", "/scratch/spark-local")
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    # no .crc side files next to the Parquet output
    jvm = spark._jvm
    jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration()).setWriteChecksum(False)
    jvm.org.apache.hadoop.fs.FileSystem.getLocal(spark._jsc.hadoopConfiguration()).setWriteChecksum(False)
    return spark


def dir_bytes(p: Path) -> int:
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file()) if p.exists() else 0


def log(msg: str, t0: float):
    print(f"[{time.time() - t0:7.1f}s] {msg}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cohort", action="append", required=True, help="name=synthea_dir (contains csv/)")
    ap.add_argument("--out", default="data/processed")
    ap.add_argument("--scratch", default="/scratch/ctm_patients" if Path("/scratch").is_dir() else "data/tmp/ctm_patients")
    ap.add_argument("--sample-size", type=int, default=2000)
    ap.add_argument("--no-stats", action="store_true")
    a = ap.parse_args()

    t0 = time.time()
    timings = {}
    cohorts = []
    for c in a.cohort:
        name, d = c.split("=", 1)
        cohorts.append((name, str((REPO / d).resolve() / "csv")))
    out = (REPO / a.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    ev_dir, pat_dir, vocab_dir = out / "events", out / "patients", out / "vocab"
    manifest_path = ev_dir / "_MANIFEST.json"
    previous = json.loads(manifest_path.read_text()) if manifest_path.exists() else None

    spark = spark_session()
    log(f"spark {spark.version}, master {spark.sparkContext.master}, cohorts {cohorts}", t0)
    raw = B.read_cohorts(spark, cohorts)

    # ---------------------------------------------------------------- patients
    patients = B.build_patients(raw)
    (patients.coalesce(1).sortWithinPartitions("patient_id")
     .write.mode("overwrite").parquet(str(pat_dir)))
    timings["patients"] = round(time.time() - t0, 1)
    log("patients written", t0)

    # ---------------------------------------------------------------- events (stage 1: build, to scratch)
    events_raw, diag = B.build_raw_events(raw)
    scratch = a.scratch.rstrip("/")
    events_raw.write.mode("overwrite").parquet(f"{scratch}/raw_events")
    timings["events_stage1"] = round(time.time() - t0, 1)
    log("raw events written to scratch", t0)

    c = diag["conditions"]
    cdiag = c.agg(
        F.count(F.lit(1)).alias("conditions"),
        F.sum(F.when(~F.col("onset_from_encounter"), 1).otherwise(0)).alias("onset_fallback_start_date"),
        F.sum(F.when(F.col("c_stop").isNotNull(), 1).otherwise(0)).alias("with_stop"),
        F.sum(F.when(F.col("c_stop").isNotNull() & F.col("resolved_from_encounter"), 1).otherwise(0))
         .alias("resolved_at_encounter_on_stop_date"),
        F.sum(F.when(F.col("c_stop").isNotNull() & ~F.col("resolved_from_encounter"), 1).otherwise(0))
         .alias("resolved_at_stop_midnight"),
        F.sum(F.when(F.col("resolved_clamped"), 1).otherwise(0)).alias("resolved_raised_to_onset_plus_1s"),
    ).first().asDict()
    m = diag["medications"]
    mdiag = m.agg(
        F.count(F.lit(1)).alias("medications"),
        F.sum(F.when(F.col("m_stop_raw").isNotNull(), 1).otherwise(0)).alias("with_stop"),
        F.sum(F.when(F.col("m_stop_raw") < F.col("m_start"), 1).otherwise(0)).alias("stop_before_start_raised"),
        F.sum(F.when(F.col("m_stop_raw") == F.col("m_start"), 1).otherwise(0)).alias("stop_equal_start_plus_1s"),
    ).first().asDict()
    ddiag = diag["deaths"].agg(
        F.count(F.lit(1)).alias("deaths"),
        F.sum(F.when(F.col("death_moved"), 1).otherwise(0)).alias("moved_after_last_clinical_event"),
        F.sum(F.when(F.col("d0") >= F.to_timestamp(F.lit(C.END), B.ISO_FMT), 1).otherwise(0))
         .alias("dated_at_or_after_end_dropped"),
    ).first().asDict()
    placement = {"conditions": cdiag, "medications": mdiag, "deaths": ddiag}
    log(f"placement: {placement}", t0)

    # ---------------------------------------------------------------- events (stage 2: ids, phase, layout)
    staged = spark.read.parquet(f"{scratch}/raw_events")
    final, dropped_df = B.finalize_events(staged)
    dropped = {r["kind"]: r["count"] for r in dropped_df.collect()}
    (final.repartition(int(os.getenv("EVENT_WRITE_PARTITIONS", "64")), "phase", "ym")
     .sortWithinPartitions("phase", "ym", "ts", "patient_id", "event_id")
     .write.mode("overwrite").partitionBy("phase", "ym").parquet(str(ev_dir)))
    timings["events_written"] = round(time.time() - t0, 1)
    log(f"events written; dropped at END: {dropped}", t0)

    # ---------------------------------------------------------------- checks on the written output
    events = spark.read.parquet(str(ev_dir))
    patients_out = spark.read.parquet(str(pat_dir))
    raw_rows = {t: raw[t].count() for t in B.TABLES}
    meta_rows = {}
    for _, d in cohorts:
        meta = Path(d).parent / "run_meta.json"
        if meta.exists():
            for t, v in json.loads(meta.read_text())["tables"].items():
                meta_rows[t] = meta_rows.get(t, 0) + v["rows"]
    checks = {}
    checks["counts"] = K.check_counts(events, K.expected_counts(raw), dropped,
                                      meta_rows if len(meta_rows) else None, raw_rows)
    log("check counts ok", t0)
    checks["columns"] = K.check_columns(events, patients_out)
    log("check columns ok", t0)
    checks["stop_after_start"] = K.check_stop_after_start(events)
    log("check stop>=start ok", t0)
    checks["layout"] = K.check_layout(ev_dir)
    log("check layout ok", t0)
    fp = K.fingerprint(events)
    fp_pat = K.fingerprint_df(patients_out)
    same = None
    if previous and previous.get("cohorts") == [list(x) for x in cohorts]:
        same = previous.get("fingerprint") == fp and previous.get("fingerprint_patients") == fp_pat
        K._require(same, "output differs from the previous run on the same input")
    checks["identical_to_previous_run"] = same
    log(f"fingerprint done; identical to previous run: {same}", t0)
    timings["checks"] = round(time.time() - t0, 1)

    # ---------------------------------------------------------------- Kafka-format sample
    cols = list(C.EVENT_COLUMNS)
    rows = (events.where(F.col("phase") == "replay").orderBy("ts", "patient_id", "event_id")
            .limit(a.sample_size).collect())
    with open(out / "events_sample.jsonl", "w", encoding="utf-8", newline="\n") as fh:
        for r in rows:
            d = {k: r[k] for k in cols}
            d["ts"] = C.iso_z(d["ts"])
            fh.write(json.dumps(d, ensure_ascii=False) + "\n")
    log(f"sample written ({len(rows)} rows)", t0)

    # ---------------------------------------------------------------- vocabulary
    vb = B.build_vocab_base(events).toPandas()
    vocab = finish_vocab(vb)
    vsizes = write_vocab(vocab, vocab_dir)
    med = vocab[vocab["kind_group"] == "med"]
    med_parse = med["ingredient_parse"].value_counts().to_dict()
    med_unclean = med[med["ingredient_parse"] != "ok"][["code", "display", "ingredients", "ingredient_parse"]]
    timings["vocab"] = round(time.time() - t0, 1)
    log(f"vocab written {vsizes}; med parse {med_parse}", t0)

    # ---------------------------------------------------------------- stats
    focus_rows = [(r.system, r.code, f) for r in vocab[vocab["kind_group"] == "cond"].itertuples()
                  if r.focus is not None for f in r.focus]
    focus_df = spark.createDataFrame(focus_rows, "system string, code string, focus string")
    focus_sets = {}
    for sysm, code, f in focus_rows:
        disp = vocab[(vocab["kind_group"] == "cond") & (vocab["system"] == sysm) & (vocab["code"] == code)]
        focus_sets.setdefault(f, []).append([sysm, code, disp["display"].iloc[0], int(disp["n_patients"].iloc[0])])
    st = None if a.no_stats else S.compute(events, patients_out, focus_df)
    timings["stats"] = round(time.time() - t0, 1)

    csv_bytes = {}
    for name, d in cohorts:
        meta = Path(d).parent / "run_meta.json"
        all_csv = sum(f.stat().st_size for f in Path(d).glob("*.csv"))
        used = sum((Path(d) / f"{t}.csv").stat().st_size for t in B.TABLES)
        csv_bytes[name] = {"all_csv": all_csv, "used_tables": used,
                           "generation": {k: v for k, v in json.loads(meta.read_text()).items()
                                          if k in ("wall_seconds", "patients_exported", "csv_bytes")}
                           if meta.exists() else None}
    sizes = {"csv": csv_bytes,
             "parquet_events": dir_bytes(ev_dir), "parquet_patients": dir_bytes(pat_dir),
             "parquet_events_history": dir_bytes(ev_dir / "phase=history"),
             "parquet_events_replay": dir_bytes(ev_dir / "phase=replay"),
             "vocab_dir": dir_bytes(vocab_dir)}
    timings["total"] = round(time.time() - t0, 1)
    manifest = {
        "cohorts": [list(x) for x in cohorts],
        "spark": {"version": spark.version, "master": spark.sparkContext.master,
                  "driver_memory": spark.conf.get("spark.driver.memory")},
        "time_rules": {"history_cutoff": C.HISTORY_CUTOFF, "end_exclusive": C.END, "local_tz": C.LOCAL_TZ},
        "placement": placement,
        "dropped_at_end": dropped,
        "checks": checks,
        "fingerprint": fp,
        "fingerprint_patients": fp_pat,
        "vocab_sizes": vsizes,
        "vocab_systems": vocab.groupby(["kind_group", "system"]).size().rename("n").reset_index()
                              .to_dict(orient="records"),
        "med_ingredient_parse": med_parse,
        "med_unclean": med_unclean.astype(str).to_dict(orient="records"),
        "focus_code_sets": focus_sets,
        "sizes": sizes,
        "stats": st,
        "timings_s": timings,
        "previous_run_timings_s": previous.get("timings_s") if previous else None,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2, default=str), encoding="utf-8")
    log(f"done; manifest {manifest_path}", t0)
    spark.stop()


if __name__ == "__main__":
    main()
