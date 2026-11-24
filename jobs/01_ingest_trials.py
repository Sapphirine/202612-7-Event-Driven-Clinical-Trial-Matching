"""Job 01: ClinicalTrials.gov NDJSON shards -> one row per study (Parquet).

    docker compose run --rm spark python3 jobs/01_ingest_trials.py

Input : data/raw/ctgov/ndjson/part-*.jsonl   (API v2 study JSON, one per line)
Output: data/processed/trials/               (Parquet, overwritten)
Log   : data/processed/stats/job01_ingest.json (counts in/out, nulls per column, wall time)

The JSON schema is given explicitly (only the fields we use), so Spark never infers
the schema over the full 10.6 GB corpus.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    ArrayType, BooleanType, LongType, StringType, StructField, StructType,
)

from ctm.trials.sparkutil import RAW_NDJSON, STATS_DIR, TRIALS_DIR, Timer, spark_session, write_json  # noqa: E402


def S(*fields):
    return StructType(list(fields))


def f(name, typ):
    return StructField(name, typ, True)


STR = StringType()
DATE_STRUCT = S(f("date", STR), f("type", STR))
MESH = ArrayType(S(f("id", STR), f("term", STR)))

STUDY_SCHEMA = S(
    f("protocolSection", S(
        f("identificationModule", S(f("nctId", STR), f("briefTitle", STR), f("officialTitle", STR))),
        f("statusModule", S(
            f("overallStatus", STR),
            f("startDateStruct", DATE_STRUCT),
            f("studyFirstPostDateStruct", DATE_STRUCT),
            f("lastUpdatePostDateStruct", DATE_STRUCT),
        )),
        f("sponsorCollaboratorsModule", S(f("leadSponsor", S(f("name", STR), f("class", STR))))),
        f("conditionsModule", S(f("conditions", ArrayType(STR)), f("keywords", ArrayType(STR)))),
        f("designModule", S(
            f("studyType", STR),
            f("phases", ArrayType(STR)),
            f("enrollmentInfo", S(f("count", LongType()), f("type", STR))),
        )),
        f("armsInterventionsModule", S(f("interventions", ArrayType(S(f("type", STR), f("name", STR)))))),
        f("eligibilityModule", S(
            f("eligibilityCriteria", STR),
            f("healthyVolunteers", BooleanType()),
            f("sex", STR),
            f("minimumAge", STR),
            f("maximumAge", STR),
            f("stdAges", ArrayType(STR)),
        )),
    )),
    f("derivedSection", S(f("conditionBrowseModule", S(f("meshes", MESH), f("ancestors", MESH))))),
)

# "18 Years", "6 Months", "2 Weeks", "28 Days", "12 Hours", "30 Minutes"; anything else -> null
AGE_RE = r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]+)\s*$"
UNIT_TO_YEARS = {
    "year": 1.0, "month": 1 / 12, "week": 7 / 365.25, "day": 1 / 365.25,
    "hour": 1 / 8766.0, "minute": 1 / 525960.0,
}


def age_years(col):
    num = F.regexp_extract(col, AGE_RE, 1)
    unit = F.regexp_replace(F.lower(F.regexp_extract(col, AGE_RE, 2)), "s$", "")
    factor = F.lit(None).cast("double")
    for u, k in UNIT_TO_YEARS.items():
        factor = F.when(unit == u, F.lit(k)).otherwise(factor)
    return F.when(num != "", num.cast("double") * factor)


def to_date(col):
    # dates come as yyyy-MM-dd or yyyy-MM; the latter becomes the first of the month
    return F.coalesce(F.try_to_date(col, "yyyy-MM-dd"), F.try_to_date(col, "yyyy-MM"))


def main():
    t = Timer()
    spark = spark_session("ctm-01-ingest-trials")
    src = str(RAW_NDJSON / "part-*.jsonl")

    raw = spark.read.schema(STUDY_SCHEMA).option("mode", "PERMISSIVE").json(src)
    p = "protocolSection"
    trials = raw.select(
        F.col(f"{p}.identificationModule.nctId").alias("nct_id"),
        F.col(f"{p}.identificationModule.briefTitle").alias("brief_title"),
        F.col(f"{p}.identificationModule.officialTitle").alias("official_title"),
        F.col(f"{p}.statusModule.overallStatus").alias("overall_status"),
        F.col(f"{p}.designModule.studyType").alias("study_type"),
        F.col(f"{p}.designModule.phases").alias("phases"),
        F.col(f"{p}.conditionsModule.conditions").alias("conditions"),
        F.col(f"{p}.conditionsModule.keywords").alias("keywords"),
        F.transform(F.col("derivedSection.conditionBrowseModule.meshes"), lambda m: m["term"]).alias("condition_mesh_terms"),
        F.transform(F.col("derivedSection.conditionBrowseModule.ancestors"), lambda m: m["term"]).alias("condition_mesh_ancestors"),
        F.col(f"{p}.armsInterventionsModule.interventions").alias("interventions"),
        to_date(F.col(f"{p}.statusModule.startDateStruct.date")).alias("start_date"),
        to_date(F.col(f"{p}.statusModule.studyFirstPostDateStruct.date")).alias("first_post_date"),
        to_date(F.col(f"{p}.statusModule.lastUpdatePostDateStruct.date")).alias("last_update_post_date"),
        F.col(f"{p}.designModule.enrollmentInfo.count").alias("enrollment"),
        F.col(f"{p}.sponsorCollaboratorsModule.leadSponsor.class").alias("lead_sponsor_class"),
        F.col(f"{p}.eligibilityModule.sex").alias("sex"),
        F.col(f"{p}.eligibilityModule.minimumAge").alias("min_age_raw"),
        F.col(f"{p}.eligibilityModule.maximumAge").alias("max_age_raw"),
        F.col(f"{p}.eligibilityModule.stdAges").alias("std_ages"),
        F.col(f"{p}.eligibilityModule.healthyVolunteers").alias("healthy_volunteers"),
        F.col(f"{p}.eligibilityModule.eligibilityCriteria").alias("eligibility_text"),
    )
    trials = (
        trials.withColumn("first_post_year", F.year("first_post_date"))
        .withColumn("min_age_years", age_years(F.col("min_age_raw")))
        .withColumn("max_age_years", age_years(F.col("max_age_raw")))
    )
    order = [
        "nct_id", "brief_title", "official_title", "overall_status", "study_type", "phases", "conditions",
        "keywords", "condition_mesh_terms", "condition_mesh_ancestors", "interventions", "start_date",
        "first_post_date", "last_update_post_date", "first_post_year", "enrollment", "lead_sponsor_class",
        "sex", "min_age_raw", "max_age_raw", "min_age_years", "max_age_years", "std_ages",
        "healthy_volunteers", "eligibility_text",
    ]
    trials = trials.select(*order)

    (trials.repartition(32, "nct_id").sortWithinPartitions("nct_id")
     .write.mode("overwrite").option("compression", "zstd").parquet(str(TRIALS_DIR)))
    t.mark("write_parquet_s")

    # ---- checks (separate passes so the main write is a single scan) ----
    lines_in = spark.read.text(src).filter(F.length(F.trim("value")) > 0).count()
    t.mark("count_input_lines_s")
    out = spark.read.parquet(str(TRIALS_DIR))
    n_out = out.count()
    n_distinct = out.select("nct_id").distinct().count()
    null_exprs = []
    for c, typ in out.dtypes:
        cond = F.col(c).isNull()
        if typ.startswith("array"):
            cond = cond | (F.size(c) == 0)
        elif typ == "string":
            cond = cond | (F.trim(F.col(c)) == "")
        null_exprs.append(F.sum(F.when(cond, 1).otherwise(0)).alias(c))
    nulls = out.agg(*null_exprs).first().asDict()
    # age strings that are present but not parseable (e.g. 'N/A' is not present in API v2: the field is omitted)
    age_unparsed = out.agg(
        F.sum(F.when(F.col("min_age_raw").isNotNull() & F.col("min_age_years").isNull(), 1).otherwise(0)).alias("min"),
        F.sum(F.when(F.col("max_age_raw").isNotNull() & F.col("max_age_years").isNull(), 1).otherwise(0)).alias("max"),
    ).first().asDict()
    age_units = [r.asDict() for r in out.select(
        F.regexp_extract("max_age_raw", AGE_RE, 2).alias("unit")).groupBy("unit").count().orderBy(F.desc("count")).collect()]
    t.mark("checks_s")

    log = {
        "job": "01_ingest_trials",
        "input": src,
        "output": str(TRIALS_DIR),
        "master": spark.sparkContext.master,
        "records_in_nonempty_lines": lines_in,
        "records_out": n_out,
        "distinct_nct_id": n_distinct,
        "nulls_or_empty_per_column": nulls,
        "age_present_but_unparsed": age_unparsed,
        "max_age_units": age_units,
        "timing_s": t.marks,
        "wall_time_s": t.mark("total_s"),
    }
    write_json(STATS_DIR / "job01_ingest.json", log)
    print({k: v for k, v in log.items() if k != "nulls_or_empty_per_column"})
    print("nulls:", nulls)
    spark.stop()


if __name__ == "__main__":
    main()
