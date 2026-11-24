"""Data checks run after the job on the WRITTEN output. Any failure raises CheckFailed.

Each check returns a short dict that ends up in events/_MANIFEST.json.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from . import codes as C


class CheckFailed(AssertionError):
    pass


def _require(ok: bool, msg: str):
    if not ok:
        raise CheckFailed(msg)


def expected_counts(raw: dict[str, DataFrame]) -> dict[str, int]:
    """Rows each event kind comes from, counted straight from the CSV tables."""
    return {
        "condition_onset": raw["conditions"].count(),
        "condition_resolved": raw["conditions"].where(F.col("STOP").isNotNull()).count(),
        "observation": raw["observations"].count(),
        "medication_start": raw["medications"].count(),
        "medication_stop": raw["medications"].where(F.col("STOP").isNotNull()).count(),
        "procedure": raw["procedures"].count(),
        "encounter": raw["encounters"].count(),
        "death": raw["patients"].where(F.col("DEATHDATE").isNotNull()).count(),
    }


def check_counts(events: DataFrame, expected: dict[str, int], dropped: dict[str, int],
                 run_meta_rows: dict[str, int] | None, raw_rows: dict[str, int]) -> dict:
    got = {r["kind"]: r["count"] for r in events.groupBy("kind").count().collect()}
    _require(set(got) <= set(C.KINDS), f"unknown kinds {set(got) - set(C.KINDS)}")
    rows = {}
    for k in C.KINDS:
        n, d, e = got.get(k, 0), dropped.get(k, 0), expected[k]
        rows[k] = {"events": n, "dropped_at_end": d, "source_rows": e}
        _require(n + d == e, f"count mismatch for {k}: events {n} + dropped {d} != source rows {e}")
    if run_meta_rows:
        for t, n in raw_rows.items():
            if t in run_meta_rows:
                _require(run_meta_rows[t] == n,
                         f"{t}: Spark read {n} rows but run_meta.json line count says {run_meta_rows[t]}")
    return rows


def check_columns(events: DataFrame, patients: DataFrame) -> dict:
    end = F.to_timestamp(F.lit(C.END), "yyyy-MM-dd'T'HH:mm:ssX")
    cut = F.to_timestamp(F.lit(C.HISTORY_CUTOFF), "yyyy-MM-dd'T'HH:mm:ssX")
    bad = events.select(
        F.sum(F.when(F.col("patient_id").isNull() | F.col("ts").isNull() | F.col("kind").isNull()
                     | F.col("event_id").isNull(), 1).otherwise(0)).alias("null_keys"),
        F.sum(F.when((F.col("kind") != "death") & (F.col("system").isNull() | F.col("code").isNull()), 1)
              .otherwise(0)).alias("null_code"),
        F.sum(F.when((F.col("kind") == "death") & F.col("system").isNotNull(), 1).otherwise(0)).alias("death_with_system"),
        F.sum(F.when(F.col("system") != F.upper(F.col("system")), 1).otherwise(0)).alias("system_not_upper"),
        F.sum(F.when(F.col("ts") >= end, 1).otherwise(0)).alias("after_end"),
        F.sum(F.when(F.col("phase") != F.when(F.col("ts") < cut, "history").otherwise("replay"), 1)
              .otherwise(0)).alias("wrong_phase"),
        F.sum(F.when(F.col("ym") != F.date_format("ts", "yyyy-MM"), 1).otherwise(0)).alias("wrong_ym"),
        F.sum(F.when(F.date_trunc("second", F.col("ts")) != F.col("ts"), 1).otherwise(0)).alias("sub_second"),
        F.sum(F.when((F.col("kind") != "observation") & (F.col("value_num").isNotNull()
                     | F.col("value_text").isNotNull()), 1).otherwise(0)).alias("value_on_non_obs"),
        F.sum(F.when(F.col("value_num").isNotNull() & F.col("value_text").isNotNull(), 1).otherwise(0))
         .alias("both_values"),
        F.min("ts").cast("string").alias("min_ts"), F.max("ts").cast("string").alias("max_ts"),
    ).first().asDict()
    for k in ("null_keys", "null_code", "death_with_system", "system_not_upper", "after_end", "wrong_phase",
              "wrong_ym", "sub_second", "value_on_non_obs", "both_values"):
        _require((bad[k] or 0) == 0, f"column check {k} failed: {bad[k]} rows")
    orphans = events.select("patient_id").distinct().join(patients, "patient_id", "left_anti").count()
    _require(orphans == 0, f"{orphans} event patient_ids are not in patients/")
    n, n_ids = events.count(), events.select("event_id").distinct().count()
    _require(n == n_ids, f"event_id not unique: {n} rows, {n_ids} distinct ids")
    np_, np_ids = patients.count(), patients.select("patient_id").distinct().count()
    _require(np_ == np_ids, f"patient_id not unique in patients/: {np_} rows, {np_ids} distinct")
    sexes = {r[0] for r in patients.select("sex").distinct().collect()}
    _require(sexes <= {"M", "F"}, f"unexpected sex values {sexes}")
    cohorts = {r[0] for r in patients.select("cohort").distinct().collect()}
    _require(cohorts <= {"base", "enriched"}, f"unexpected cohorts {cohorts}")
    dead_no_event = (patients.where(F.col("death_date").isNotNull()).select("patient_id")
                     .join(events.where(F.col("kind") == "death").select("patient_id"), "patient_id", "left_anti")
                     .count())
    _require(dead_no_event == 0, f"{dead_no_event} dead patients have no death event")
    return {**bad, "orphan_patients": orphans, "events": n, "distinct_event_ids": n_ids, "patients": np_}


def check_stop_after_start(events: DataFrame) -> dict:
    """Pair the k-th start with the k-th stop (both sorted by ts) inside each
    (patient, system, code, encounter_id) group; every stop must be >= its start.
    If this holds, a valid start->stop matching exists for every group."""
    out = {}
    for start, stop in (("condition_onset", "condition_resolved"), ("medication_start", "medication_stop")):
        g = ["patient_id", "system", "code", "enc"]
        w = Window.partitionBy(*g).orderBy("ts", "event_id")
        ev = events.withColumn("enc", F.coalesce(F.col("encounter_id"), F.lit("")))
        s = (ev.where(F.col("kind") == start).withColumn("k", F.row_number().over(w))
             .select(*g, "k", F.col("ts").alias("t0")))
        e = (ev.where(F.col("kind") == stop).withColumn("k", F.row_number().over(w))
             .select(*g, "k", F.col("ts").alias("t1")))
        j = e.join(s, g + ["k"], "left")
        r = j.select(F.sum(F.when(F.col("t0").isNull(), 1).otherwise(0)).alias("stop_without_start"),
                     F.sum(F.when(F.col("t1") < F.col("t0"), 1).otherwise(0)).alias("stop_before_start"),
                     F.sum(F.when(F.col("t1") == F.col("t0"), 1).otherwise(0)).alias("stop_equals_start"),
                     F.count(F.lit(1)).alias("pairs")).first().asDict()
        _require((r["stop_without_start"] or 0) == 0, f"{stop}: {r['stop_without_start']} without a start")
        _require((r["stop_before_start"] or 0) == 0, f"{stop}: {r['stop_before_start']} earlier than start")
        out[stop] = r  # stop_equals_start is informational (rank pairing can tie across episodes)
    return out


def check_layout(events_dir: Path) -> dict:
    """One Parquet file per phase/ym directory, rows sorted by (ts, patient_id, event_id)."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    dirs = sorted(p for p in events_dir.glob("phase=*/ym=*") if p.is_dir())
    _require(len(dirs) > 0, "no partitions written")
    n_rows = 0
    for d in dirs:
        files = sorted(d.glob("*.parquet"))
        _require(len(files) == 1, f"{d}: expected 1 parquet file, found {len(files)}")
        t = pq.read_table(files[0], columns=["ts", "patient_id", "event_id"])
        n_rows += t.num_rows
        if t.num_rows < 2:
            continue
        ts = t.column("ts").cast("int64").to_numpy()
        pid = t.column("patient_id").to_pylist()
        eid = t.column("event_id").to_pylist()
        keys = list(zip(ts.tolist(), pid, eid))
        _require(all(keys[i] < keys[i + 1] for i in range(len(keys) - 1)), f"{d}: rows not sorted")
        ym = d.name.split("=", 1)[1]
        lo = pc.min(t.column("ts")).as_py().strftime("%Y-%m")
        hi = pc.max(t.column("ts")).as_py().strftime("%Y-%m")
        _require(lo == ym and hi == ym, f"{d}: rows outside the month ({lo}..{hi})")
    return {"partitions": len(dirs), "rows_checked": n_rows}


def fingerprint(events: DataFrame) -> dict:
    """Order-independent content hash per partition (count + sum of row hashes)."""
    cols = [c for c in events.columns]
    h = F.xxhash64(*[F.col(c) for c in cols]).cast("decimal(38,0)")
    rows = (events.groupBy("phase", "ym").agg(F.count(F.lit(1)).alias("n"), F.sum(h).alias("h"))
            .orderBy("phase", "ym").collect())
    return {f"{r['phase']}/{r['ym']}": [int(r["n"]), str(r["h"])] for r in rows}


def fingerprint_df(df: DataFrame) -> list:
    h = F.xxhash64(*[F.col(c) for c in df.columns]).cast("decimal(38,0)")
    r = df.agg(F.count(F.lit(1)).alias("n"), F.sum(h).alias("h")).first()
    return [int(r["n"]), str(r["h"])]
