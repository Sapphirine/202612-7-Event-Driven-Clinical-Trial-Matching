"""Job 03: registry-level statistics over trials + criteria -> small CSV tables.

    docker compose run --rm spark python3 jobs/03_registry_stats.py

Inputs : data/processed/trials/, data/processed/criteria/
Outputs: data/processed/stats/*.csv and job03_stats.json (all numbers quoted in docs/results/01_registry.md)
"""
from __future__ import annotations

import glob
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pandas as pd  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from ctm.trials.sparkutil import CRITERIA_DIR, STATS_DIR, TRIALS_DIR, Timer, spark_session, write_json  # noqa: E402

# --------------------------------------------------------------------------------------------
# Focus-disease matching rule. A trial matches a disease if ANY of its `conditions` strings
# matches `cond` (case-insensitive, and does not match `cond_not` in the same string), OR ANY
# of its derived MeSH condition terms (`condition_mesh_terms`, NLM's mapping of the conditions)
# matches `mesh` (case-insensitive, whole term). MeSH ancestors are NOT used (too broad).
# --------------------------------------------------------------------------------------------
CANCER = r"(cancer|carcinoma|neoplasm|adenocarcinoma|tumou?r|malignan)"
DISEASES = {
    "type2_diabetes": {
        "cond": r"type\s*(2|ii|two)\b.{0,15}diabet|diabet\w*.{0,25}type\s*(2|ii|two)\b|\bt2d(m)?\b|\bdm\s*(2|ii)\b"
                r"|non[- ]?insulin[- ]?dependent diabet|\bniddm\b|adult[- ]onset diabet",
        "cond_not": None,
        "mesh": r"diabetes mellitus, type 2",
    },
    "hypertension": {
        "cond": r"\bhypertensi(on|ve)\b|high blood pressure|\bhtn\b",
        "cond_not": r"pulmonary|portal|intracranial|ocular|intra-?ocular|pregnan|gestation|eclampsia|intra-?abdominal"
                    r"|venous|neonat|persistent fetal|\bpah\b|\bcteph\b|hypotension",
        "mesh": r"hypertension|essential hypertension|hypertension, malignant|masked hypertension",
    },
    "chronic_kidney_disease": {
        "cond": r"chronic kidney|chronic renal (disease|failure|insufficiency|impairment)|\bckd\b|end[- ]stage (renal|kidney)"
                r"|\besrd\b|\beskd\b|diabetic (nephropathy|kidney disease)|kidney failure, chronic|renal insufficiency, chronic",
        "cond_not": None,
        "mesh": r"renal insufficiency, chronic|kidney failure, chronic|diabetic nephropathies",
    },
    "asthma": {
        "cond": r"\basthma",
        "cond_not": None,
        "mesh": r"asthma.*|status asthmaticus",
    },
    "copd": {
        "cond": r"\bcopd\b|\baecopd\b|chronic obstructive (pulmonary|lung|airway|respiratory|bronch)|\bemphysema\b|chronic bronchitis",
        "cond_not": r"subcutaneous|interstitial",
        "mesh": r"pulmonary disease, chronic obstructive|pulmonary emphysema|bronchitis, chronic",
    },
    "breast_cancer": {
        "cond": r"breast.{0,30}" + CANCER + r"|mammary (carcinoma|cancer)|\bdcis\b|ductal carcinoma in situ|\btnbc\b",
        "cond_not": None,
        "mesh": r"breast neoplasms.*|.*breast neoplasms|breast carcinoma in situ|carcinoma, ductal, breast",
    },
    "colorectal_cancer": {
        "cond": r"\b(colorectal|colon|colonic|rectal|rectum|rectosigmoid|sigmoid|large bowel|large intestine)\b.{0,30}" + CANCER
                + r"|\bm?crc\b",
        "cond_not": None,
        "mesh": r"colorectal neoplasms.*|colonic neoplasms|rectal neoplasms|sigmoid neoplasms",
    },
    "lung_cancer": {
        "cond": r"\blung\b.{0,30}" + CANCER + r"|\bnsclc\b|\bsclc\b|non[- ]?small[- ]?cell|small[- ]cell lung"
                r"|bronch(ogenic|ial) (carcinoma|cancer)",
        "cond_not": None,
        "mesh": r"lung neoplasms|carcinoma, non-small-cell lung|small cell lung carcinoma|adenocarcinoma of lung",
    },
}
FIRST_FIVE = ["type2_diabetes", "hypertension", "chronic_kidney_disease", "asthma", "copd"]
ALL_EIGHT = list(DISEASES)


def disease_flags(df):
    for name, rule in DISEASES.items():
        cond_pat = "(?i)(" + rule["cond"] + ")"
        not_pat = "(?i)(" + rule["cond_not"] + ")" if rule["cond_not"] else None
        mesh_pat = "(?i)^(" + rule["mesh"] + ")$"

        # Spark counts lambda parameters, so bind the patterns with factories (no default args)
        def make_cond(cp, np_):
            def f(x):
                m = x.rlike(cp)
                return m & ~x.rlike(np_) if np_ else m
            return f

        def make_mesh(mp):
            return lambda x: x.rlike(mp)

        by_text = F.coalesce(F.exists("conditions", make_cond(cond_pat, not_pat)), F.lit(False))
        by_mesh = F.coalesce(F.exists("condition_mesh_terms", make_mesh(mesh_pat)), F.lit(False))
        df = df.withColumn(f"{name}__text", by_text).withColumn(f"{name}__mesh", by_mesh) \
               .withColumn(name, by_text | by_mesh)
    df = df.withColumn("first_five", F.greatest(*[F.col(d) for d in FIRST_FIVE])) \
           .withColumn("all_eight", F.greatest(*[F.col(d) for d in ALL_EIGHT]))
    return df


def to_csv(sdf_or_pdf, name):
    pdf = sdf_or_pdf.toPandas() if hasattr(sdf_or_pdf, "toPandas") else sdf_or_pdf
    path = STATS_DIR / name
    pdf.to_csv(path, index=False, encoding="utf-8")
    return pdf


def main():
    t = Timer()
    spark = spark_session("ctm-03-registry-stats")
    STATS_DIR.mkdir(parents=True, exist_ok=True)
    trials = spark.read.parquet(str(TRIALS_DIR))
    crit = spark.read.parquet(str(CRITERIA_DIR)).cache()
    out: dict = {}

    # ---------------------------------------------------------------- 1) criteria overview
    n_rows = crit.count()
    by_pol = {r["polarity"]: r["count"] for r in crit.groupBy("polarity").count().collect()}
    chars = crit.agg(F.avg("n_chars").alias("mean"), F.expr("percentile(n_chars, 0.5)").alias("median"),
                     F.expr("percentile(n_chars, 0.9)").alias("p90"), F.expr("percentile(n_chars, 0.99)").alias("p99"),
                     F.sum("n_chars").alias("total"), F.avg("n_children").alias("mean_children"),
                     F.avg(F.when(F.col("n_children") > 0, 1).otherwise(0)).alias("share_with_children")).first().asDict()
    per_study = crit.groupBy("nct_id").agg(
        F.count("*").alias("n"),
        F.sum(F.when(F.col("polarity") == "inclusion", 1).otherwise(0)).alias("n_inc"),
        F.sum(F.when(F.col("polarity") == "exclusion", 1).otherwise(0)).alias("n_exc"),
        F.sum(F.when(F.col("polarity") == "unknown", 1).otherwise(0)).alias("n_unk"),
    ).cache()
    dist = per_study.agg(
        F.count("*").alias("studies_with_rows"), F.avg("n").alias("mean"),
        F.expr("percentile(n, 0.5)").alias("median"), F.expr("percentile(n, 0.9)").alias("p90"),
        F.expr("percentile(n, 0.99)").alias("p99"), F.max("n").alias("max"),
        F.avg(F.when(F.col("n_unk") == F.col("n"), 1).otherwise(0)).alias("share_all_unknown"),
        F.avg(F.when((F.col("n_unk") > 0) & (F.col("n_unk") < F.col("n")), 1).otherwise(0)).alias("share_some_unknown"),
        F.avg(F.when(F.col("n_inc") == 0, 1).otherwise(0)).alias("share_no_inclusion_rows"),
        F.avg(F.when(F.col("n_exc") == 0, 1).otherwise(0)).alias("share_no_exclusion_rows"),
    ).first().asDict()
    n_text = trials.where(F.col("eligibility_text").isNotNull() & (F.trim("eligibility_text") != "")).count()
    dist["studies_with_text"] = n_text
    dist["studies_with_text_but_no_rows"] = n_text - dist["studies_with_rows"]
    out["criteria_rows"] = n_rows
    out["rows_by_polarity"] = by_pol
    out["chars_per_criterion"] = chars
    out["per_study"] = dist
    hist = per_study.withColumn("bucket", F.when(F.col("n") >= 100, F.lit(100)).otherwise(F.col("n"))) \
        .groupBy("bucket").count().orderBy("bucket")
    to_csv(hist, "per_study_rows_histogram.csv")
    t.mark("overview_s")

    # ---------------------------------------------------------------- 2) de-duplication
    hc = crit.groupBy("text_hash").agg(
        F.count("*").alias("n_rows"), F.countDistinct("nct_id").alias("n_studies"),
        F.min("text").alias("example_text"),
        F.sum(F.when(F.col("polarity") == "inclusion", 1).otherwise(0)).alias("n_inc"),
        F.sum(F.when(F.col("polarity") == "exclusion", 1).otherwise(0)).alias("n_exc"),
    ).cache()
    n_distinct = hc.count()
    w = Window.orderBy(F.desc("n_rows"), F.asc("text_hash"))
    ranked = hc.select("text_hash", "n_rows").withColumn("rank", F.row_number().over(w)) \
               .where(F.col("rank") <= 100000).toPandas()
    ranked["cum"] = ranked["n_rows"].cumsum()
    cover = []
    for k in (100, 1000, 10000, 100000):
        cover.append({"top_k_hashes": k, "rows_covered": int(ranked["cum"].iloc[k - 1]),
                      "share_of_rows": round(float(ranked["cum"].iloc[k - 1]) / n_rows, 4)})
    singletons = hc.where(F.col("n_rows") == 1).count()
    out["dedup"] = {
        "distinct_text_hash": n_distinct,
        "distinct_polarity_hash": crit.select("polarity", "text_hash").distinct().count(),
        "rows_per_distinct_hash": round(n_rows / n_distinct, 3),
        "hashes_seen_once": singletons,
        "share_rows_unique_text": round(singletons / n_rows, 4),
        "coverage": cover,
    }
    to_csv(pd.DataFrame(cover), "dedup_coverage.csv")
    top50 = hc.orderBy(F.desc("n_rows"), F.asc("text_hash")).limit(50)
    to_csv(top50.select("n_rows", "n_studies", "n_inc", "n_exc", "example_text", "text_hash"), "top50_criteria.csv")
    t.mark("dedup_s")

    # ---------------------------------------------------------------- 3) focus subsets
    tf = disease_flags(trials.select("nct_id", "overall_status", "study_type", "conditions",
                                     "condition_mesh_terms", "first_post_year", "max_age_years", "min_age_years"))
    tf = tf.cache()
    focus_names = ALL_EIGHT + ["first_five", "all_eight"]

    def subset_table(status_list, label):
        base = tf.where(F.col("study_type") == "INTERVENTIONAL").where(F.col("overall_status").isin(status_list))
        rows_ = []
        cb = crit.join(base.select("nct_id", *focus_names), "nct_id")
        cb = cb.cache()
        for name in focus_names:
            tri = base.where(F.col(name))
            n_tr = tri.count()
            c = cb.where(F.col(name))
            agg = c.agg(F.count("*").alias("rows"), F.countDistinct("text_hash").alias("distinct"),
                        F.avg("n_chars").alias("mean_chars")).first()
            dd = c.groupBy("text_hash").agg(F.min("n_chars").alias("nc")).agg(
                F.avg("nc").alias("mean_chars_distinct"), F.sum("nc").alias("total_chars_distinct")).first()
            extra = {}
            if name in DISEASES:
                extra = {
                    "trials_by_text_only": tri.where(F.col(f"{name}__text") & ~F.col(f"{name}__mesh")).count(),
                    "trials_by_mesh_only": tri.where(~F.col(f"{name}__text") & F.col(f"{name}__mesh")).count(),
                }
            rows_.append({
                "subset": name, "statuses": label, "trials": n_tr, "trials_with_criteria": c.select("nct_id").distinct().count(),
                "criteria_rows": agg["rows"], "distinct_criteria": agg["distinct"],
                "mean_chars_per_criterion": round(agg["mean_chars"] or 0, 1),
                "mean_chars_per_distinct_criterion": round(dd["mean_chars_distinct"] or 0, 1),
                "total_chars_distinct": dd["total_chars_distinct"], **extra,
            })
        cb.unpersist()
        return rows_

    focus = pd.DataFrame(subset_table(["RECRUITING"], "RECRUITING"))
    to_csv(focus, "focus_subsets_recruiting.csv")
    focus2 = pd.DataFrame(subset_table(["RECRUITING", "NOT_YET_RECRUITING"], "RECRUITING+NOT_YET_RECRUITING"))
    to_csv(focus2, "focus_subsets_recruiting_or_not_yet.csv")
    out["focus_recruiting"] = focus.to_dict(orient="records")
    out["focus_recruiting_or_not_yet"] = focus2.to_dict(orient="records")
    out["focus_rule"] = {k: v for k, v in DISEASES.items()}
    out["focus_rule_note"] = ("interventional trials (study_type = INTERVENTIONAL) with overall_status RECRUITING; a trial "
                              "matches if any conditions string matches `cond` (and not `cond_not`), or any derived "
                              "MeSH condition term fully matches `mesh`; case-insensitive Java regex")
    # top condition strings per disease, to eyeball false positives
    ex = tf.where(F.col("study_type") == "INTERVENTIONAL").where(F.col("overall_status") == "RECRUITING")
    tops = []
    for name in ALL_EIGHT:
        top = ex.where(F.col(name)).select(F.explode("conditions").alias("c")).groupBy("c").count() \
            .orderBy(F.desc("count")).limit(15).toPandas()
        top.insert(0, "disease", name)
        tops.append(top)
    to_csv(pd.concat(tops), "focus_top_conditions.csv")
    t.mark("focus_s")

    # ---------------------------------------------------------------- 4) age upper limits over time
    iv = tf.where(F.col("study_type") == "INTERVENTIONAL")

    def age_exprs():
        return [
            F.count("*").alias("trials"),
            F.avg(F.when(F.col("max_age_years").isNotNull(), 1).otherwise(0)).alias("share_any_upper"),
            F.avg(F.when(F.col("max_age_years") <= 65, 1).otherwise(0)).alias("share_upper_le_65"),
            F.avg(F.when(F.col("max_age_years") <= 75, 1).otherwise(0)).alias("share_upper_le_75"),
        ]

    by_year = iv.groupBy("first_post_year").agg(*age_exprs()).orderBy("first_post_year")
    by_year_pdf = to_csv(by_year, "age_upper_limit_by_year.csv")
    # adults only: drop pediatric-only trials (upper limit < 18), otherwise "<= 65" mostly counts children's trials
    adult = iv.where(F.col("max_age_years").isNull() | (F.col("max_age_years") >= 18))
    by_year_adult = adult.groupBy("first_post_year").agg(*age_exprs()).orderBy("first_post_year")
    to_csv(by_year_adult, "age_upper_limit_by_year_adult_trials.csv")
    period = (F.when(F.col("first_post_year") <= 2005, "1999-2005")
              .when(F.col("first_post_year") <= 2010, "2006-2010")
              .when(F.col("first_post_year") <= 2015, "2011-2015")
              .when(F.col("first_post_year") <= 2020, "2016-2020")
              .otherwise("2021-2026"))
    dis_rows = []
    for name in ALL_EIGHT:
        d = adult.where(F.col(name)).withColumn("period", period).groupBy("period").agg(*age_exprs()).orderBy("period").toPandas()
        d.insert(0, "disease", name)
        dis_rows.append(d)
    all_adult = adult.withColumn("period", period).groupBy("period").agg(*age_exprs()).orderBy("period").toPandas()
    all_adult.insert(0, "disease", "all_interventional")
    age_dis = pd.concat([all_adult] + dis_rows)
    to_csv(age_dis, "age_upper_limit_by_disease_period_adult_trials.csv")
    out["age_by_year"] = by_year_pdf.to_dict(orient="records")
    out["age_by_disease_period_adult"] = age_dis.to_dict(orient="records")
    t.mark("age_s")

    # ---------------------------------------------------------------- 5) Spark timings from the job logs
    tim = []
    for p in sorted(glob.glob(str(STATS_DIR / "job0*.json"))):
        if p.endswith("job03_stats.json"):
            continue
        j = json.loads(Path(p).read_text(encoding="utf-8"))
        tim.append({"log": Path(p).name, "job": j.get("job"), "master": j.get("master"),
                    "sample_percent": j.get("sample_percent", 100), "rows_out": j.get("criteria_rows", j.get("records_out")),
                    "main_step_s": j["timing_s"].get("split_and_write_s", j["timing_s"].get("write_parquet_s")),
                    "wall_time_s": j.get("wall_time_s")})
    out["wall_time_s"] = t.mark("total_s")
    tim.append({"log": "job03_stats.json", "job": "03_registry_stats", "master": spark.sparkContext.master,
                "sample_percent": 100, "rows_out": None, "main_step_s": None, "wall_time_s": out["wall_time_s"]})
    to_csv(pd.DataFrame(tim), "spark_timings.csv")
    out["timing_s"] = t.marks
    write_json(STATS_DIR / "job03_stats.json", out)
    print(json.dumps({k: out[k] for k in ("criteria_rows", "rows_by_polarity", "per_study", "dedup", "wall_time_s")},
                     indent=1, default=str))
    print(focus.to_string())
    spark.stop()


if __name__ == "__main__":
    main()
