"""Summary numbers of the patient event table, computed from the written output."""
from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from . import codes as C


def _q(values, qs=(0.5, 0.9, 0.95, 0.99)):
    import numpy as np
    a = np.asarray(values, dtype=float)
    return {f"p{int(q * 100)}": float(np.quantile(a, q)) for q in qs} | {
        "mean": float(a.mean()), "max": float(a.max()), "min": float(a.min())}


def _weighted_q(sizes_counts: list[tuple[int, int]], qs=(0.5, 0.9, 0.99)):
    """Quantiles of a distribution given as (value, frequency) pairs."""
    pairs = sorted(sizes_counts)
    total = sum(c for _, c in pairs)
    out = {}
    for q in qs:
        target, acc = q * total, 0
        for v, c in pairs:
            acc += c
            if acc >= target:
                out[f"p{int(q * 100)}"] = v
                break
    out["mean"] = sum(v * c for v, c in pairs) / total
    out["max"] = pairs[-1][0]
    out["groups"] = total
    return out


def compute(events: DataFrame, patients: DataFrame, focus_codes: DataFrame) -> dict:
    s: dict = {}
    # ---- patients
    s["patients"] = {
        f"{r['cohort']}/{'dead' if r['dead'] else 'alive'}": r["count"]
        for r in patients.groupBy("cohort", F.col("death_date").isNotNull().alias("dead")).count().collect()}
    # ---- events by kind / phase
    s["events_by_kind_phase"] = {f"{r['kind']}/{r['phase']}": r["count"]
                                 for r in events.groupBy("kind", "phase").count().collect()}
    s["events_by_cohort"] = {r["cohort"]: r["count"] for r in
                             events.join(patients.select("patient_id", "cohort"), "patient_id")
                             .groupBy("cohort").count().collect()}

    # ---- rows dated after the patient's own death event (death certificate, yearly QALY/DALY scores)
    dth = events.where(F.col("kind") == "death").select("patient_id", F.col("ts").alias("dts"))
    s["events_after_death"] = {
        f"{r['kind']}/{r['code']}": r["count"] for r in
        events.join(dth, "patient_id").where(F.col("ts") > F.col("dts"))
        .groupBy("kind", "code").count().orderBy(F.desc("count")).limit(15).collect()}
    s["events_after_death_total"] = events.join(dth, "patient_id").where(F.col("ts") > F.col("dts")).count()

    # ---- replay velocity per simulated (UTC) day
    rp = events.where(F.col("phase") == "replay")
    per_day = {r["d"]: (r["n"], r["p"]) for r in
               rp.groupBy(F.to_date("ts").alias("d"))
                 .agg(F.count(F.lit(1)).alias("n"), F.countDistinct("patient_id").alias("p")).collect()}
    d0, d1 = date(2016, 11, 1), date(2026, 10, 31)
    days = [d0 + timedelta(i) for i in range((d1 - d0).days + 1)]
    ev_day = [per_day.get(d, (0, 0))[0] for d in days]
    pt_day = [per_day.get(d, (0, 0))[1] for d in days]
    s["replay_days"] = len(days)
    s["replay_days_without_events"] = sum(1 for x in ev_day if x == 0)
    s["events_per_day"] = _q(ev_day)
    s["patients_per_day"] = _q(pt_day)
    by_year = {}
    for d, n in zip(days, ev_day):
        by_year[d.year] = by_year.get(d.year, 0) + n
    s["replay_events_by_year"] = by_year
    top_days = sorted(zip(ev_day, days), reverse=True)[:5]
    s["busiest_days"] = [(str(d), n) for n, d in top_days]

    # ---- events per patient (all phases, and replay only)
    for label, df in (("all", events), ("replay", rp)):
        cnt = {r["patient_id"]: r["n"] for r in df.groupBy("patient_id").agg(F.count(F.lit(1)).alias("n")).collect()}
        all_ids = [r[0] for r in patients.select("patient_id").collect()]
        vals = sorted((cnt.get(p, 0) for p in all_ids), reverse=True)
        top = max(1, len(vals) // 100)
        s[f"events_per_patient_{label}"] = _q(vals) | {
            "top1pct_patients": top, "top1pct_share": sum(vals[:top]) / max(1, sum(vals)),
            "patients_with_zero": sum(1 for v in vals if v == 0)}

    # ---- same-timestamp bursts (replay)
    sizes = (rp.groupBy("patient_id", "ts").count().groupBy("count").agg(F.count(F.lit(1)).alias("f"))
             .collect())
    pairs = [(r["count"], r["f"]) for r in sizes]
    s["burst_rows_per_patient_ts"] = _weighted_q(pairs)
    total_rows = sum(v * c for v, c in pairs)
    s["burst_share_rows_in_groups_ge_10"] = sum(v * c for v, c in pairs if v >= 10) / total_rows
    s["burst_share_rows_alone"] = sum(v * c for v, c in pairs if v == 1) / total_rows
    # global same-second load (all patients): rows per distinct replay ts
    gs = rp.groupBy("ts").count().agg(F.max("count").alias("max"), F.avg("count").alias("mean"),
                                      F.count(F.lit(1)).alias("distinct_ts")).first().asDict()
    s["rows_per_distinct_ts_all_patients"] = gs

    # ---- focus diseases
    cut = F.to_timestamp(F.lit(C.HISTORY_CUTOFF), "yyyy-MM-dd'T'HH:mm:ssX")
    onset = (events.where(F.col("kind") == "condition_onset")
             .join(F.broadcast(focus_codes), ["system", "code"])
             .groupBy("focus", "patient_id").agg(F.min("ts").alias("first")))
    f = (onset.join(patients.select("patient_id", "cohort", "death_date"), "patient_id")
         .groupBy("focus", "cohort").agg(
             F.count(F.lit(1)).alias("ever"),
             F.sum(F.when(F.col("death_date").isNull(), 1).otherwise(0)).alias("alive_end"),
             F.sum(F.when(F.col("first") >= cut, 1).otherwise(0)).alias("new_in_replay"),
             F.sum(F.when((F.col("first") >= cut) & F.col("death_date").isNull(), 1).otherwise(0))
              .alias("new_in_replay_alive")).collect())
    s["focus"] = {f"{r['focus']}/{r['cohort']}": {k: r[k] for k in ("ever", "alive_end", "new_in_replay",
                                                                     "new_in_replay_alive")} for r in f}
    return s
