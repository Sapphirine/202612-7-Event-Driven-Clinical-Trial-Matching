"""Spark glue: the initial-state batch job, the streaming query, the sink and its metrics.

Runs inside the ``spark`` container (PySpark 4.2.1). The per-key logic lives in
:mod:`ctm.stream.processor`; this module only wires it to Spark:

* ``ctm.stream.spark_procs`` - the ``StatefulProcessor`` (``transformWithState``, Row API, by default;
  ``transformWithStateInPandas`` with ``api="pandas"``): event-time mode, one ``ValueState`` and one
  event-time timer per patient;
* :func:`build_initial_state` - history phase -> per-patient envelopes (Parquet) and the
  initial status changes / judge requests / pair rows (PostgreSQL, ``batch_id = -1``);
* :func:`start_query` - Kafka source -> parse -> watermark -> group by patient -> operator ->
  ``foreachBatch`` sink (PostgreSQL), plus a listener that stores each batch's progress.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

from .config import EVENTS_TOPIC, IN_CONTAINER, ProcessorConfig, kafka_bootstrap, pg_dsn, repo_path
from .processor import OUTPUT_COLUMNS, OUTPUT_DDL, build_context
from .spark_procs import _cfg_from_dict, pandas_processor_class, row_processor_class

ROCKSDB = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
BOOT_DDL = OUTPUT_DDL + ", blob binary, timer_ms long, digests string"


def spark_session(app: str, master: str = "local[*]", shuffle_partitions: int = 24, kafka: bool = True,
                  driver_memory: str | None = None, extra: dict | None = None):
    import pyspark
    from pyspark.sql import SparkSession

    b = (SparkSession.builder.appName(app).master(master)
         .config("spark.driver.memory", driver_memory or os.getenv("SPARK_DRIVER_MEMORY", "8g"))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.execution.arrow.pyspark.enabled", "true")
         .config("spark.sql.streaming.stateStore.providerClass", ROCKSDB)
         .config("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled", "true")
         .config("spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage", "true")
         # one shared bound for block cache and write buffers of every state store instance in the JVM
         .config("spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB", os.getenv("CTM_ROCKSDB_MAX_MB", "1024"))
         .config("spark.python.worker.reuse", "true")
         # keep the checkpoint small: every batch rewrites the blobs of the patients it touched
         .config("spark.sql.streaming.minBatchesToRetain", os.getenv("CTM_MIN_BATCHES_TO_RETAIN", "10"))
         # RocksDB changelog checkpointing: a snapshot every N versions; the changelogs since the oldest snapshot
         # that is still needed are kept (on the full population each batch's changelogs are ~1.3 GB)
         .config("spark.sql.streaming.stateStore.minDeltasForSnapshot", os.getenv("CTM_MIN_DELTAS_FOR_SNAPSHOT", "10"))
         # rows per vectorized Parquet read batch: the initial-state blobs are up to a few MB each, and 16 tasks x
         # 4,096 blobs did not fit a 4 GB driver heap when the first batch of a new checkpoint loads every patient
         .config("spark.sql.parquet.columnarReaderBatchSize", os.getenv("CTM_PARQUET_READER_BATCH", "4096")))
    if os.getenv("SPARK_IVY_DIR"):
        b = b.config("spark.jars.ivy", os.environ["SPARK_IVY_DIR"])
    if Path("/scratch").is_dir():
        b = b.config("spark.local.dir", "/scratch/spark-local")
    if kafka:
        b = b.config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
    for k, v in (extra or {}).items():
        b = b.config(k, str(v))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ------------------------------------------------------------------ operator
# The StatefulProcessor classes live in ctm.stream.spark_procs (Row API and pandas API variants).

# ------------------------------------------------------------------ initial state


def _boot_fn(cfg_d: dict, as_of: int, state_only: bool = False):
    def fn(left, right):
        import pandas as pd

        from .messages import decode
        from .processor import initial_envelope

        cfg = _cfg_from_dict(cfg_d)
        ctx = build_context(cfg)
        rec = left.iloc[0].to_dict()
        rec = {k: (None if (v is None or (isinstance(v, float) and v != v) or v is pd.NaT) else v)
               for k, v in rec.items()}
        hist = sorted((decode(v) for v in right["value"]), key=lambda e: (e["ts"], e["event_id"]))
        env, rows = initial_envelope(ctx, cfg, rec, hist, as_of)
        packed = env.pack(cfg.compress_level)
        out = [] if state_only else [{k: r.get(k) for k in OUTPUT_COLUMNS} for r in rows]
        for r in out:
            r.update(blob=None, timer_ms=None, digests=None)
        out.append({**{k: None for k in OUTPUT_COLUMNS}, "kind": "state", "patient_id": rec["patient_id"],
                    "blob": packed[0], "timer_ms": packed[1], "digests": packed[3]})
        return pd.DataFrame(out)

    return fn


def build_initial_state(spark, cfg: ProcessorConfig, patient_ids: list[str] | None, out_dir: str,
                        events_dir: str, patients_dir: str, state_only: bool = False) -> dict:
    """History phase -> envelopes (Parquet at ``out_dir/state``) and initial rows (``out_dir/rows``).

    ``state_only``: only the envelopes, written directly (no intermediate copy, no initial rows); for load
    tests whose results are never compared and whose disk space is tight.
    """
    from pyspark.sql import functions as F

    from ctm.state import to_epoch

    t0 = time.perf_counter()
    as_of = to_epoch(cfg.engine.window_start)
    pats = spark.read.parquet(repo_path(patients_dir))
    hist = spark.read.parquet(repo_path(events_dir) + "/phase=history")
    if patient_ids is not None:
        ids = spark.createDataFrame([(p,) for p in patient_ids], "patient_id string")
        pats = pats.join(F.broadcast(ids), "patient_id")
        hist = hist.join(F.broadcast(ids), "patient_id")
    cols = ["event_id", "patient_id", "kind", "system", "code", "display", "value_num", "value_text", "unit",
            "encounter_id"]
    hist = hist.select("patient_id", F.to_json(F.struct(*[F.col(c) for c in cols],
                                                        F.unix_seconds("ts").alias("ts"))).alias("value"))
    pats = pats.select("patient_id", "birth_date", "death_date", "sex", "race", "ethnicity", "cohort")
    out = (pats.groupBy("patient_id").cogroup(hist.groupBy("patient_id"))
           .applyInPandas(_boot_fn(cfg.to_dict(), as_of, state_only), BOOT_DDL))
    if state_only:
        out.select("patient_id", "blob", "timer_ms", "digests").write.mode("overwrite").parquet(
            out_dir.rstrip("/") + "/state")
        n_state = spark.read.parquet(out_dir.rstrip("/") + "/state").count()
        return {"patients": n_state, "wall_s": round(time.perf_counter() - t0, 1), "state_only": True}
    tmp = out_dir.rstrip("/") + "/_all"
    out.write.mode("overwrite").parquet(tmp)
    allr = spark.read.parquet(tmp)
    allr.filter("kind = 'state'").select("patient_id", "blob", "timer_ms", "digests") \
        .write.mode("overwrite").parquet(out_dir.rstrip("/") + "/state")
    allr.filter("kind != 'state'").select(*OUTPUT_COLUMNS).write.mode("overwrite").parquet(
        out_dir.rstrip("/") + "/rows")
    n_state = spark.read.parquet(out_dir.rstrip("/") + "/state").count()
    return {"patients": n_state, "wall_s": round(time.perf_counter() - t0, 1)}


# ------------------------------------------------------------------ streaming query


class _Progress:
    """StreamingQueryListener that writes each batch's progress to batch_metrics."""

    def __new__(cls, schema: str, log=print):
        from pyspark.sql.streaming import StreamingQueryListener

        from ctm.store import sink

        class L(StreamingQueryListener):
            def __init__(self):
                self.conn = sink.connect(pg_dsn(), schema)
                self.last: dict | None = None

            def onQueryStarted(self, event):
                pass

            def onQueryProgress(self, event):
                p = json.loads(event.progress.json)
                self.last = p
                try:
                    sink.write_progress(self.conn, p)
                except Exception as e:  # never kill the query because of metrics
                    log(f"[stream] progress write failed: {e}")
                    try:
                        self.conn.rollback()
                    except Exception:
                        pass

            def onQueryIdle(self, event):
                pass

            def onQueryTerminated(self, event):
                pass

        return L()


def start_query(spark, cfg: ProcessorConfig, *, schema: str, checkpoint: str, init_state: str | None,
                topic: str = EVENTS_TOPIC, max_offsets: int | None = 200_000, delay_s: int = 1,
                min_partitions: int | None = None, trigger: str = "available_now", query_name: str = "match",
                api: str = "row", log=print, request_rows: bool = True, sink_mode: str = "parallel"):
    from pyspark.sql import functions as F

    from ctm.store import sink

    src = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", kafka_bootstrap())
           .option("subscribe", topic)
           .option("startingOffsets", "earliest"))
    if min_partitions:  # split the partition's offset range into parallel read tasks
        src = src.option("minPartitions", str(min_partitions))
    if max_offsets:
        src = src.option("maxOffsetsPerTrigger", str(max_offsets))
    raw = src.load()
    # offset: the processor takes a key's messages in log order (events and judge answers interleaved);
    # the events topic has one partition, so the offset is a total order
    parsed = (raw.select(F.col("value").cast("string").alias("value"),
                         F.unix_millis(F.col("timestamp")).alias("kafka_ts"), F.col("offset"))
              .withColumn("j", F.from_json("value", "patient_id string, ts string, kind string"))
              .select("value", "kafka_ts", "offset", F.col("j.patient_id").alias("patient_id"),
                      F.col("j.kind").alias("kind"), F.to_timestamp(F.col("j.ts")).alias("ts")))
    # judge answers have no ts -> null event time: they do not move the watermark and are never late
    # ticks promise "everything up to ts is written": their event time counts ts + delay
    parsed = parsed.withColumn("event_time", F.when(F.col("kind") == "tick",
                                                    F.timestamp_seconds(F.unix_seconds(F.col("ts")) + F.lit(delay_s)))
                               .otherwise(F.col("ts")))
    # drop ticks after the watermark node; the condition mentions event_time on purpose: Spark pushes a
    # filter below EventTimeWatermark when it does not reference the event-time column, and the ticks
    # would then never reach the watermark
    wm = parsed.withWatermark("event_time", f"{delay_s} seconds").filter(
        F.col("kind").isNull() | (F.col("kind") != "tick") | F.col("event_time").isNull())
    grouped = wm.select("patient_id", "value", "kafka_ts", "offset", "event_time").groupBy("patient_id")
    init = None
    if init_state:
        init = spark.read.parquet(init_state).groupBy("patient_id")
    if api == "pandas":
        out = grouped.transformWithStateInPandas(pandas_processor_class()(cfg.to_dict()), OUTPUT_DDL, "append",
                                                 "EventTime", initialState=init)
    else:
        out = grouped.transformWithState(row_processor_class()(cfg.to_dict()), OUTPUT_DDL, "append", "EventTime",
                                         initialState=init)
    conn = sink.connect(pg_dsn(), schema)

    def crash_hook(var: str, batch_id) -> None:
        # test hooks: die hard at a given point of a given batch (once per checkpoint)
        mark = Path(checkpoint, f"_crashed_{var}")
        if os.getenv(var) == str(batch_id) and not mark.exists():
            mark.write_text(str(batch_id))
            log(f"[stream] {var}: hard exit in batch {batch_id}")
            os._exit(137)

    def write_parallel(df, batch_id):
        """Executors stage their rows; the driver merges once (``ctm.store.staging``)."""
        from ctm.store import staging

        from pyspark import StorageLevel

        t0 = time.time()
        b = int(batch_id)
        if staging.is_merged(conn, b):
            df.count()  # the state store needs the run (in the JVM: no extra Python worker); nothing is written
            staging.note_rerun(conn, b)
            log(f"[stream] batch {b}: merged before (re-run after a crash); not written again")
            return
        staging.clear(conn)                   # leftovers of an attempt that was not merged
        p0 = time.perf_counter()
        # Two jobs, not one: run the stateful step first (its output rows go to local disk), then stage them.
        # In one job each task would need two Python workers at the same time (the transformWithState worker
        # and the foreachPartition worker); with worker reuse both end up holding the rule set: 32 workers
        # instead of 16 on local[16].
        df.persist(StorageLevel.DISK_ONLY)
        try:
            df.count()
            p1 = time.perf_counter()
            df.foreachPartition(staging.partition_writer(pg_dsn(), schema, b))
        finally:
            df.unpersist()
        collect_ms = int((time.perf_counter() - p0) * 1000)
        log(f"[stream] batch {b}: stateful step {int((p1 - p0) * 1000)} ms, staging "
            f"{int((time.perf_counter() - p1) * 1000)} ms")
        crash_hook("CTM_CRASH_AFTER_STAGING", b)
        try:
            m = staging.merge_batch(conn, b, request_rows=request_rows, query_name=query_name, started_at=t0,
                                    collect_ms=collect_ms)
        except Exception:
            conn.rollback()
            raise
        staging.clear(conn)
        if m is None:
            log(f"[stream] batch {b}: merged before; not written again")
        else:
            log(f"[stream] batch {b}: {m['staged_rows']} rows, events {m['counters'].get('events_in', 0)}, "
                f"changes {m['status_changes']}, judge {m['judge_requests']}, stage {collect_ms} ms, "
                f"merge {m['sink_ms']} ms, p50 {m['latency_p50_ms']} ms, sim {m['sim_ts_max']}")
        crash_hook("CTM_CRASH_AFTER_SINK", b)

    def write(df, batch_id):
        t0 = time.time()
        p0 = time.perf_counter()
        tbl = df.toArrow()
        collect_ms = int((time.perf_counter() - p0) * 1000)
        rows = tbl.to_pylist()
        try:
            m = sink.write_batch(conn, int(batch_id), rows, query_name=query_name, started_at=t0,
                                 collect_ms=collect_ms, request_rows=request_rows)
        except Exception:
            conn.rollback()
            raise
        log(f"[stream] batch {batch_id}: {len(rows)} rows, events {m['counters'].get('events_in', 0)}, "
            f"changes {m['status_changes']}, judge {m['judge_requests']}, collect {collect_ms} ms, "
            f"sink {m['sink_ms']} ms, p50 {m['latency_p50_ms']} ms, sim {m['sim_ts_max']}"
            + (f", replaced {m['replaced_rows']} rows of an earlier attempt" if m["replaced_rows"] else ""))
        if os.getenv("CTM_CRASH_AFTER_SINK") == str(batch_id) and not Path(checkpoint, "_crashed").exists():
            # test hook: die hard after the database commit and before Spark commits the batch
            Path(checkpoint, "_crashed").write_text(str(batch_id))
            log(f"[stream] CTM_CRASH_AFTER_SINK: hard exit after batch {batch_id}")
            os._exit(137)

    spark.streams.addListener(_Progress(schema, log))
    fn = write_parallel if sink_mode == "parallel" else write
    w = (out.writeStream.foreachBatch(fn).option("checkpointLocation", checkpoint).queryName(query_name))
    if trigger == "available_now":
        w = w.trigger(availableNow=True)
    else:
        w = w.trigger(processingTime=trigger)
    return w.start()


def jvm_memory(spark) -> dict:
    """The driver JVM's own view of its memory (MiB): heap used / committed / max, non-heap (metaspace, code
    cache) used / committed, and the direct and mapped buffer pools. Native memory outside these (RocksDB,
    thread stacks, the allocator) is the JVM's resident size minus them."""
    jvm = spark.sparkContext._jvm
    mf = jvm.java.lang.management.ManagementFactory
    mib = 2 ** 20
    heap = mf.getMemoryMXBean().getHeapMemoryUsage()
    non = mf.getMemoryMXBean().getNonHeapMemoryUsage()
    out = {"heap_used_mib": round(heap.getUsed() / mib), "heap_committed_mib": round(heap.getCommitted() / mib),
           "heap_max_mib": round(heap.getMax() / mib), "nonheap_used_mib": round(non.getUsed() / mib),
           "nonheap_committed_mib": round(non.getCommitted() / mib)}
    try:
        cls = jvm.java.lang.Class.forName("java.lang.management.BufferPoolMXBean")
        for b in mf.getPlatformMXBeans(cls):
            out[f"buffers_{b.getName().split(' ')[0].lower()}_mib"] = round(b.getMemoryUsed() / mib)
    except Exception:  # noqa: BLE001 - the buffer pools are optional detail
        pass
    return out


def write_jvm_memory(spark, path: str) -> None:
    """Write :func:`jvm_memory` with the time to ``path`` (JSON, replaced atomically); never raises."""
    try:
        d = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "wall": time.time(), **jvm_memory(spark)}
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(d), encoding="utf-8")
        os.replace(tmp, p)
    except Exception:  # noqa: BLE001 - a memory note must never stop the stream
        pass


def write_initial_rows(spark, rows_path: str, schema: str, request_rows: bool = True) -> dict:
    """Send the initial-state rows (Parquet) to PostgreSQL as batch -1."""
    from ctm.store import sink

    from collections import Counter

    import pyarrow.dataset as ds

    # in parts of 200,000 rows: the initial rows of a large run (millions) do not fit in the driver at once
    # The batches are streamed with one batch of look-ahead (to know which one is last): holding all of them
    # at once took about 6 GB of driver memory on the full population with the full rule set.
    conn = sink.connect(pg_dsn(), schema)

    def with_last(it):
        prev = None
        for x in it:
            if prev is not None:
                yield prev, False
            prev = x
        yield prev, True  # None when there are no rows at all

    carry: Counter = Counter()
    tot = Counter()
    m = {}
    batches = ds.dataset(rows_path, format="parquet").to_batches(batch_size=200_000)
    for i, (b, last) in enumerate(with_last(batches)):
        rows = b.to_pylist() if b is not None else []
        m = sink.write_batch(conn, -1, rows, query_name="initial_state", request_rows=request_rows,
                             replace=i == 0, metrics=last, carry=carry if last else None)
        if not last:
            carry.update(m["counters"])
        for k in ("status_changes", "judge_requests", "pair_rows"):
            tot[k] += m[k]
    conn.close()
    return dict(tot)


__all__ = ["build_initial_state", "jvm_memory", "spark_session", "start_query", "write_initial_rows",
           "write_jvm_memory", "IN_CONTAINER"]
