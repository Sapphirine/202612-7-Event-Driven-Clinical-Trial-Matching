"""Spark glue of the trial update consumer (runs in the ``spark`` container).

* :func:`build_snapshot` - every patient's state at the simulated time ``as_of``
  (patient records + events of both phases up to ``as_of``, none after death),
  one row per patient: the gate fields in plain columns, the state as zlib JSON.
  Built once per (patient set, ``as_of``) and read by every micro-batch.
* :func:`start_consumer` - Kafka ``trial-updates`` -> ``foreachBatch``: the driver
  resolves the batch's trial versions (:class:`ctm.trialupd.consumer.Consumer`),
  the executors evaluate them against the snapshot (``mapInArrow``; a state is
  decoded only for patients the candidate gate admits to one of the trials), and
  the driver writes the pairs and their changes in one transaction.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

SNAPSHOT_DDL = ("patient_id string, sex string, birth_date string, death_ts long, keys array<string>, "
                "cohort string, state binary")
PAIR_DDL = ("patient_id string, nct_id string, version string, cohort string, status string, blocking int, "
            "failed int, pending int, to_confirm int, opaque_pending int, unconverted int, deceased boolean")
PAIR_NAMES = [c.split()[0] for c in PAIR_DDL.split(", ")]

_CODE_SETS: dict[str, dict] = {}


def code_sets(manifest: str) -> dict:
    cs = _CODE_SETS.get(manifest)
    if cs is None:
        from ctm.replay.rulesets import load_code_sets

        cs = _CODE_SETS[manifest] = load_code_sets(manifest)
    return cs


def _snapshot_fn(as_of: int, manifest: str):
    def fn(left, right):
        import pandas as pd

        from ctm.stream.messages import decode

        from .match import build_state, snapshot_row

        cs = code_sets(manifest)
        focus = frozenset().union(*cs.values())
        rec = left.iloc[0].to_dict()
        rec = {k: (None if (v is None or (isinstance(v, float) and v != v) or v is pd.NaT) else v)
               for k, v in rec.items()}
        events = [decode(v) for v in right["value"]]
        st = build_state(rec, events, as_of)
        return pd.DataFrame([snapshot_row(st, focus)])

    return fn


def build_snapshot(spark, patient_ids: list[str] | None, as_of: str, out_dir: str, events_dir: str,
                   patients_dir: str, manifest: str, partitions: int = 16) -> dict:
    from pyspark.sql import functions as F

    from ctm.state import to_epoch

    t0 = time.perf_counter()
    t = to_epoch(as_of)
    pats = spark.read.parquet(patients_dir)
    ev = spark.read.parquet(events_dir).filter(F.unix_seconds("ts") <= F.lit(t))
    if patient_ids is not None:
        ids = spark.createDataFrame([(p,) for p in patient_ids], "patient_id string")
        pats = pats.join(F.broadcast(ids), "patient_id")
        ev = ev.join(F.broadcast(ids), "patient_id")
    cols = ["event_id", "patient_id", "kind", "system", "code", "display", "value_num", "value_text", "unit",
            "encounter_id"]
    ev = ev.select("patient_id", F.to_json(F.struct(*[F.col(c) for c in cols],
                                                    F.unix_seconds("ts").alias("ts"))).alias("value"))
    pats = pats.select("patient_id", "birth_date", "death_date", "sex", "race", "ethnicity", "cohort")
    out = (pats.groupBy("patient_id").cogroup(ev.groupBy("patient_id"))
           .applyInPandas(_snapshot_fn(t, manifest), SNAPSHOT_DDL))
    out.repartition(partitions, "patient_id").write.mode("overwrite").parquet(out_dir)
    snap = spark.read.parquet(out_dir)
    n = snap.count()
    n_keys = snap.filter(F.size("keys") > 0).count()
    return {"patients": n, "patients_with_focus_condition": n_keys, "as_of": as_of,
            "wall_s": round(time.perf_counter() - t0, 1)}


def spark_evaluator(spark, snapshot: str, manifest: str, as_of: str, window: tuple[str, str]):
    """bundles -> pair rows, evaluated on the executors over the snapshot."""

    def evaluate(bundles: list[dict]) -> list[dict]:
        payload = json.dumps(bundles)

        def fn(batches):
            import pyarrow as pa

            from .match import TrialEvaluator, unpack_state

            ev = TrialEvaluator(json.loads(payload), code_sets(manifest), as_of, window)
            schema = None
            for b in batches:
                out = list(ev.evaluate_rows(b.to_pylist(), lambda r: unpack_state(r["state"])))
                if schema is None:
                    schema = pa.schema([("patient_id", pa.string()), ("nct_id", pa.string()),
                                        ("version", pa.string()), ("cohort", pa.string()), ("status", pa.string()),
                                        ("blocking", pa.int32()), ("failed", pa.int32()), ("pending", pa.int32()),
                                        ("to_confirm", pa.int32()), ("opaque_pending", pa.int32()),
                                        ("unconverted", pa.int32()), ("deceased", pa.bool_())])
                yield pa.RecordBatch.from_pylist([{k: r.get(k) for k in PAIR_NAMES} for r in out], schema=schema)

        df = spark.read.parquet(snapshot).mapInArrow(fn, PAIR_DDL)
        return df.toArrow().to_pylist()

    return evaluate


def start_consumer(spark, consumer, *, topic: str, checkpoint: str, max_offsets: int | None,
                   trigger: str = "available_now", query_name: str = "trial-updates", metrics_file: str | None = None,
                   log=print):
    from pyspark.sql import functions as F

    from ctm.stream.config import kafka_bootstrap

    src = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", kafka_bootstrap())
           .option("subscribe", topic)
           .option("startingOffsets", "earliest"))
    if max_offsets:
        src = src.option("maxOffsetsPerTrigger", str(max_offsets))
    raw = src.load().select(F.col("value").cast("string").alias("value"), "partition", "offset",
                            F.unix_millis("timestamp").alias("kafka_ts"))

    def crash_hook(var: str, b: int) -> None:
        # test hook: die hard at a given point of a given batch (once per checkpoint)
        mark = Path(checkpoint, f"_crashed_{var}")
        if os.getenv(var) == str(b) and not mark.exists():
            mark.write_text(str(b))
            log(f"[trialupd] {var}: hard exit in batch {b}")
            os._exit(137)

    def write(df, batch_id):
        rows = [r.asDict() for r in df.collect()]
        if not rows:
            return
        b = int(batch_id)
        consumer.before_commit = lambda: crash_hook("CTM_CRASH_BEFORE_COMMIT", b)
        m = consumer.process(b, rows)
        crash_hook("CTM_CRASH_AFTER_COMMIT", b)
        if metrics_file and not m.get("skipped"):
            Path(metrics_file).parent.mkdir(parents=True, exist_ok=True)
            with open(metrics_file, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(m, default=str) + "\n")

    w = raw.writeStream.foreachBatch(write).option("checkpointLocation", checkpoint).queryName(query_name)
    w = w.trigger(availableNow=True) if trigger == "available_now" else w.trigger(processingTime=trigger)
    return w.start()
