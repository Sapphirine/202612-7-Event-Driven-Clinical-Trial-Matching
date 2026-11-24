"""Spark transformations: Synthea CSV tables -> patients + events + vocabulary.

All functions take/return DataFrames; reading and writing live in the job script.

Time rules (documented in docs/results/02_patients.md):
  * Timestamps are parsed as UTC (Synthea writes ...Z) with second precision.
  * condition_onset  = start of the encounter the condition references, if that
    encounter's local date (America/New_York) is within 1 day of the condition START;
    otherwise START at 00:00:00Z (about 1% of rows: Synthea sometimes points a
    condition at an older encounter).
  * condition_resolved (STOP is a local date): start of the patient's first encounter
    on that local date that is not before the onset; if there is none,
    STOP at 00:00:00Z. Then raised to >= onset.
  * medication_stop: STOP (to the second), raised to >= START.
  * A stop/resolved event that would tie its own start is moved 1 second later, so
    that ordering by ts alone always puts it after its start.
  * death (DEATHDATE is a local date): DEATHDATE 00:00:00Z, or 1 second after the
    patient's last clinical event if that is later (the death-certificate encounter,
    its observations and encounter-less QALY/DALY/QOLS rows are ignored here).
  * Events at or after END (2026-11-01T00:00:00Z) are dropped and counted.
"""
from __future__ import annotations

from functools import reduce

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from . import codes as C

# ----------------------------------------------------------------------------- CSV schemas
CSV_COLUMNS = {
    "patients": ["Id", "BIRTHDATE", "DEATHDATE", "SSN", "DRIVERS", "PASSPORT", "PREFIX", "FIRST",
                 "MIDDLE", "LAST", "SUFFIX", "MAIDEN", "MARITAL", "RACE", "ETHNICITY", "GENDER",
                 "BIRTHPLACE", "ADDRESS", "CITY", "STATE", "COUNTY", "FIPS", "ZIP", "LAT", "LON",
                 "HEALTHCARE_EXPENSES", "HEALTHCARE_COVERAGE", "INCOME"],
    "conditions": ["START", "STOP", "PATIENT", "ENCOUNTER", "SYSTEM", "CODE", "DESCRIPTION"],
    "observations": ["DATE", "PATIENT", "ENCOUNTER", "CATEGORY", "CODE", "DESCRIPTION", "VALUE",
                     "UNITS", "TYPE"],
    "medications": ["START", "STOP", "PATIENT", "PAYER", "ENCOUNTER", "CODE", "DESCRIPTION",
                    "BASE_COST", "PAYER_COVERAGE", "DISPENSES", "TOTALCOST", "REASONCODE",
                    "REASONDESCRIPTION"],
    "procedures": ["START", "STOP", "PATIENT", "ENCOUNTER", "SYSTEM", "CODE", "DESCRIPTION",
                   "BASE_COST", "REASONCODE", "REASONDESCRIPTION"],
    "encounters": ["Id", "START", "STOP", "PATIENT", "ORGANIZATION", "PROVIDER", "PAYER",
                   "ENCOUNTERCLASS", "CODE", "DESCRIPTION", "BASE_ENCOUNTER_COST",
                   "TOTAL_CLAIM_COST", "PAYER_COVERAGE", "REASONCODE", "REASONDESCRIPTION"],
}
TABLES = tuple(CSV_COLUMNS)

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType(), False),
    T.StructField("patient_id", T.StringType(), False),
    T.StructField("ts", T.TimestampType(), False),
    T.StructField("kind", T.StringType(), False),
    T.StructField("system", T.StringType(), True),
    T.StructField("code", T.StringType(), True),
    T.StructField("display", T.StringType(), True),
    T.StructField("value_num", T.DoubleType(), True),
    T.StructField("value_text", T.StringType(), True),
    T.StructField("unit", T.StringType(), True),
    T.StructField("encounter_id", T.StringType(), True),
    T.StructField("phase", T.StringType(), False),
])

ISO_FMT = "yyyy-MM-dd'T'HH:mm:ssX"
ISO_OUT_FMT = "yyyy-MM-dd'T'HH:mm:ss'Z'"


def read_table(spark: SparkSession, csv_dir: str, table: str) -> DataFrame:
    """Read one Synthea CSV as all-string columns (empty -> null). Fails on malformed rows."""
    cols = CSV_COLUMNS[table]
    schema = T.StructType([T.StructField(c, T.StringType(), True) for c in cols])
    df = (spark.read.option("header", True).option("mode", "FAILFAST")
          .option("enforceSchema", False)          # header must match the schema
          .schema(schema).csv(f"{csv_dir}/{table}.csv"))
    # stable key of the source row: table + sha1 of all raw fields
    raw = F.concat_ws("\x1f", *[F.coalesce(F.col(c), F.lit("")) for c in cols])
    return df.withColumn("_src", F.concat(F.lit(table + ":"), F.sha1(raw)))


def read_cohorts(spark: SparkSession, cohorts: list[tuple[str, str]]) -> dict[str, DataFrame]:
    """cohorts = [(name, csv_dir), ...] -> {table: union of all cohorts, with a 'cohort' column}."""
    out = {}
    for t in TABLES:
        parts = [read_table(spark, d, t).withColumn("cohort", F.lit(name)) for name, d in cohorts]
        out[t] = reduce(DataFrame.unionByName, parts)
    return out


# ----------------------------------------------------------------------------- helpers
def _ts(col):
    return F.to_timestamp(col, ISO_FMT)


def _date_ts(col):
    """'2026-04-22' -> 2026-04-22T00:00:00Z (session time zone is UTC)."""
    return F.to_timestamp(F.to_date(col, "yyyy-MM-dd"))


def _local_date(ts_col):
    return F.to_date(F.from_utc_timestamp(ts_col, C.LOCAL_TZ))


def _sys_norm(col):
    s = F.regexp_replace(F.trim(col), r"(?i)[-_ ]CT$", "")
    return F.upper(F.regexp_replace(s, r"[^A-Za-z0-9]", ""))


def _obs_system(code):
    return (F.when(code.rlike(C.LOINC_RE), F.lit("LOINC"))
            .when(code.rlike(C.SNOMED_RE), F.lit("SNOMED"))
            .otherwise(F.lit("SYNTHEA")))


def _event(df: DataFrame, kind: str, ts, system, code, display, value_num=None, value_text=None,
           unit=None, encounter_id=None) -> DataFrame:
    """Project a source DataFrame to the event columns (+ _src, kept for ids)."""
    def lit_or(x, typ="string"):
        return x if x is not None else F.lit(None).cast(typ)
    return df.select(
        F.col("PATIENT").alias("patient_id") if "PATIENT" in df.columns else F.col("patient_id"),
        ts.alias("ts"),
        F.lit(kind).alias("kind"),
        lit_or(system).alias("system"),
        lit_or(code).alias("code"),
        lit_or(display).alias("display"),
        lit_or(value_num, "double").alias("value_num"),
        lit_or(value_text).alias("value_text"),
        lit_or(unit).alias("unit"),
        lit_or(encounter_id).alias("encounter_id"),
        F.col("_src"),
    )


# ----------------------------------------------------------------------------- patients
def build_patients(t: dict[str, DataFrame]) -> DataFrame:
    """death_date is set to null when Synthea dates the death at or after END (it
    simulates a few days past the end date): at the end of the window that patient is alive."""
    p = t["patients"]
    dd = F.to_date("DEATHDATE", "yyyy-MM-dd")
    return p.select(
        F.col("Id").alias("patient_id"),
        F.to_date("BIRTHDATE", "yyyy-MM-dd").alias("birth_date"),
        F.when(dd < F.to_date(F.lit(C.END[:10])), dd).alias("death_date"),
        F.col("GENDER").alias("sex"),
        F.col("RACE").alias("race"),
        F.col("ETHNICITY").alias("ethnicity"),
        F.col("cohort"),
    )


# ----------------------------------------------------------------------------- events
def build_raw_events(t: dict[str, DataFrame]) -> tuple[DataFrame, dict]:
    """All events before the END cut, phase and ids. Returns (events_with_src, info).

    `info` holds Python-side counters filled lazily by the caller (see finalize_events).
    """
    enc = t["encounters"].select(
        F.col("Id").alias("e_id"), F.col("PATIENT").alias("e_pat"),
        _ts(F.col("START")).alias("e_start"), F.col("CODE").alias("e_code"))
    enc_local = enc.withColumn("e_ldate", _local_date(F.col("e_start")))

    # ---- conditions
    c = (t["conditions"]
         .withColumn("c_start", F.to_date("START", "yyyy-MM-dd"))
         .withColumn("c_stop", F.to_date("STOP", "yyyy-MM-dd"))
         .join(enc_local.select("e_id", "e_start", "e_ldate"),
               F.col("ENCOUNTER") == F.col("e_id"), "left"))
    use_enc = F.col("e_start").isNotNull() & (F.abs(F.datediff("c_start", "e_ldate")) <= 1)
    c = (c.withColumn("onset_ts", F.when(use_enc, F.col("e_start")).otherwise(F.to_timestamp("c_start")))
         .withColumn("onset_from_encounter", use_enc))
    # resolved: first encounter of the patient on the STOP local date, not before onset
    stops = c.where(F.col("c_stop").isNotNull()).select("_src", "PATIENT", "c_stop", "onset_ts")
    match = (stops.join(enc_local.select("e_pat", "e_ldate", "e_start"),
                        (F.col("PATIENT") == F.col("e_pat")) & (F.col("c_stop") == F.col("e_ldate"))
                        & (F.col("e_start") >= F.col("onset_ts")), "inner")
             .groupBy("_src").agg(F.min("e_start").alias("stop_enc_ts")))
    c = c.join(match, "_src", "left")
    resolved_raw = F.coalesce(F.col("stop_enc_ts"), F.to_timestamp("c_stop"))
    resolved_ts = F.greatest(resolved_raw, F.col("onset_ts"))
    resolved_ts = F.when(resolved_ts == F.col("onset_ts"), resolved_ts + F.expr("INTERVAL 1 SECOND")) \
                   .otherwise(resolved_ts)
    c = (c.withColumn("resolved_ts", F.when(F.col("c_stop").isNotNull(), resolved_ts))
          .withColumn("resolved_from_encounter", F.col("stop_enc_ts").isNotNull())
          .withColumn("resolved_clamped", F.col("c_stop").isNotNull() & (resolved_raw <= F.col("onset_ts"))))
    c_sys = _sys_norm(F.col("SYSTEM"))
    ev_onset = _event(c, "condition_onset", F.col("onset_ts"), c_sys, F.col("CODE"), F.col("DESCRIPTION"),
                      encounter_id=F.col("ENCOUNTER"))
    ev_resolved = _event(c.where(F.col("c_stop").isNotNull()), "condition_resolved", F.col("resolved_ts"),
                         c_sys, F.col("CODE"), F.col("DESCRIPTION"), encounter_id=F.col("ENCOUNTER"))

    # ---- observations
    o = t["observations"]
    is_num = F.col("TYPE") == F.lit("numeric")
    num = F.col("VALUE").try_cast("double")
    ev_obs = _event(
        o, "observation", _ts(F.col("DATE")), _obs_system(F.col("CODE")), F.col("CODE"), F.col("DESCRIPTION"),
        value_num=F.when(is_num, num),
        value_text=F.when(~is_num | num.isNull(), F.col("VALUE")),
        unit=F.col("UNITS"), encounter_id=F.col("ENCOUNTER"))

    # ---- medications
    m = t["medications"].withColumn("m_start", _ts(F.col("START"))).withColumn("m_stop_raw", _ts(F.col("STOP")))
    m_stop = F.greatest(F.col("m_stop_raw"), F.col("m_start"))
    m_stop = F.when(m_stop == F.col("m_start"), m_stop + F.expr("INTERVAL 1 SECOND")).otherwise(m_stop)
    m = m.withColumn("m_stop", F.when(F.col("m_stop_raw").isNotNull(), m_stop))
    ev_mstart = _event(m, "medication_start", F.col("m_start"), F.lit("RXNORM"), F.col("CODE"),
                       F.col("DESCRIPTION"), encounter_id=F.col("ENCOUNTER"))
    ev_mstop = _event(m.where(F.col("m_stop_raw").isNotNull()), "medication_stop", F.col("m_stop"),
                      F.lit("RXNORM"), F.col("CODE"), F.col("DESCRIPTION"), encounter_id=F.col("ENCOUNTER"))

    # ---- procedures / encounters
    p = t["procedures"]
    ev_proc = _event(p, "procedure", _ts(F.col("START")), _sys_norm(F.col("SYSTEM")), F.col("CODE"),
                     F.col("DESCRIPTION"), encounter_id=F.col("ENCOUNTER"))
    e = t["encounters"]
    ev_enc = _event(e, "encounter", _ts(F.col("START")), F.lit("SNOMED"), F.col("CODE"), F.col("DESCRIPTION"),
                    encounter_id=F.col("Id"))

    clinical = reduce(DataFrame.unionByName,
                      [ev_onset, ev_resolved, ev_obs, ev_mstart, ev_mstop, ev_proc, ev_enc])

    # ---- death
    pats = t["patients"].where(F.col("DEATHDATE").isNotNull()).select(
        F.col("Id").alias("patient_id"), _date_ts(F.col("DEATHDATE")).alias("d0"), "_src")
    cert_enc = enc.where(F.col("e_code") == C.DEATH_CERT_ENCOUNTER_CODE).select(F.col("e_id").alias("cert_id"))
    end = F.to_timestamp(F.lit(C.END), ISO_FMT)
    last = (clinical.where(F.col("encounter_id").isNotNull())
            .join(F.broadcast(cert_enc), F.col("encounter_id") == F.col("cert_id"), "left_anti")
            .join(pats.select("patient_id", "d0"), "patient_id")
            .where((F.col("ts") < F.col("d0") + F.expr("INTERVAL 2 DAYS")) & (F.col("ts") < end))
            .groupBy("patient_id").agg(F.max("ts").alias("last_ts")))
    # deaths dated before END stay before END; deaths dated at/after END are dropped later
    death_ts = F.greatest(F.col("d0"), F.col("last_ts") + F.expr("INTERVAL 1 SECOND"))
    death_ts = F.when(F.col("d0") < end, F.least(death_ts, end - F.expr("INTERVAL 1 SECOND"))) \
                .otherwise(F.col("d0"))
    d = pats.join(last, "patient_id", "left").withColumn("death_ts", death_ts)
    d = d.withColumn("death_moved", F.col("death_ts") > F.col("d0"))
    ev_death = _event(d, "death", F.col("death_ts"), None, None, F.lit("Death"))

    events = clinical.unionByName(ev_death)
    diag = {"conditions": c, "medications": m, "deaths": d}
    return events, diag


def finalize_events(events: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Cut at END, add phase / ym / event_id. Returns (kept, dropped_counts_by_kind)."""
    end = F.to_timestamp(F.lit(C.END), ISO_FMT)
    cutoff = F.to_timestamp(F.lit(C.HISTORY_CUTOFF), ISO_FMT)
    dropped = events.where(F.col("ts") >= end).groupBy("kind").count()
    ev = events.where(F.col("ts") < end)
    ev = ev.withColumn("phase", F.when(F.col("ts") < cutoff, "history").otherwise("replay"))
    ev = ev.withColumn("ym", F.date_format("ts", "yyyy-MM"))
    base = F.sha1(F.concat_ws("|", F.col("patient_id"), F.col("kind"), F.coalesce(F.col("system"), F.lit("")),
                              F.coalesce(F.col("code"), F.lit("")), F.date_format("ts", ISO_OUT_FMT),
                              F.col("_src")))
    ev = ev.withColumn("_base", base)
    # identical CSV rows give identical base ids; number them (any order: the rows are identical)
    w = Window.partitionBy("_base").orderBy("_base")
    ev = ev.withColumn("_n", F.row_number().over(w))
    ev = ev.withColumn("event_id", F.when(F.col("_n") == 1, F.col("_base"))
                       .otherwise(F.sha1(F.concat_ws("#", F.col("_base"), F.col("_n").cast("string")))))
    cols = list(C.EVENT_COLUMNS) + ["ym"]
    return ev.select(*cols), dropped


# ----------------------------------------------------------------------------- vocabulary
def build_vocab_base(events: DataFrame) -> DataFrame:
    """One row per (kind_group, system, code) with counts, years and lab value stats."""
    kg = F.create_map(*[x for k, g in C.KIND_GROUP.items() for x in (F.lit(k), F.lit(g))])
    ev = events.where(F.col("kind").isin(list(C.KIND_GROUP))).withColumn("kind_group", kg[F.col("kind")])
    keys = ["kind_group", "system", "code"]
    # most common display per code (ties -> smallest string)
    disp = (ev.groupBy(*keys, "display").count()
            .withColumn("r", F.row_number().over(
                Window.partitionBy(*keys).orderBy(F.desc("count"), F.asc("display"))))
            .where("r = 1").select(*keys, "display"))
    agg = ev.groupBy(*keys).agg(
        F.countDistinct("patient_id").alias("n_patients"),
        F.count(F.lit(1)).alias("n_events"),
        F.year(F.min("ts")).alias("first_year"),
        F.year(F.max("ts")).alias("last_year"),
        F.sum(F.when(F.col("value_num").isNotNull(), 1).otherwise(0)).alias("n_numeric"),
        F.sum(F.when(F.col("value_text").isNotNull(), 1).otherwise(0)).alias("n_text"),
        F.expr("percentile(value_num, array(0.01, 0.5, 0.99))").alias("_pct"),
    )
    unit = (ev.where(F.col("kind_group") == "lab").where(F.col("unit").isNotNull())
            .groupBy(*keys, "unit").count()
            .withColumn("r", F.row_number().over(
                Window.partitionBy(*keys).orderBy(F.desc("count"), F.asc("unit"))))
            .where("r = 1").select(*keys, "unit"))
    v = agg.join(disp, keys, "left").join(unit, keys, "left")
    is_lab = F.col("kind_group") == "lab"
    v = v.select(
        *keys, "display", "n_patients", "n_events", "first_year", "last_year",
        F.when(is_lab, F.when(F.col("n_numeric") >= F.col("n_text"), "numeric").otherwise("text")).alias("value_type"),
        F.when(is_lab, F.col("n_numeric")).alias("n_numeric"),
        F.when(is_lab, F.col("n_text")).alias("n_text"),
        F.when(is_lab, F.col("unit")).alias("unit"),
        F.when(is_lab, F.col("_pct")[0]).alias("p1"),
        F.when(is_lab, F.col("_pct")[1]).alias("p50"),
        F.when(is_lab, F.col("_pct")[2]).alias("p99"),
    )
    return v
