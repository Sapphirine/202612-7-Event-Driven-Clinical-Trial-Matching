"""Small helpers shared by the trial-side Spark jobs (jobs/01..03).

Spark is imported lazily so that the rest of ``ctm.trials`` stays importable on the host.
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
RAW_NDJSON = ROOT / "data" / "raw" / "ctgov" / "ndjson"
TRIALS_DIR = ROOT / "data" / "processed" / "trials"
CRITERIA_DIR = ROOT / "data" / "processed" / "criteria"
STATS_DIR = ROOT / "data" / "processed" / "stats"


def spark_session(app: str, master: str | None = None):
    """Local SparkSession; settings follow scripts/smoke/_common.py (driver memory <= 8g)."""
    from pyspark.sql import SparkSession

    master = master or os.getenv("SPARK_MASTER", "local[*]")
    # Python workers must find the ctm package (PYTHONPATH is also set in docker-compose.yml).
    src = str(ROOT / "src")
    if src not in os.environ.get("PYTHONPATH", "").split(os.pathsep):
        os.environ["PYTHONPATH"] = os.pathsep.join(p for p in (src, os.environ.get("PYTHONPATH")) if p)
    b = (
        SparkSession.builder.appName(app)
        .master(master)
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "8g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "48"))
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
    )
    if Path("/scratch").is_dir():
        b = b.config("spark.local.dir", "/scratch/spark-local")
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


class Timer:
    def __init__(self):
        self.t0 = time.perf_counter()
        self.marks: dict[str, float] = {}

    def mark(self, name: str) -> float:
        self.marks[name] = round(time.perf_counter() - self.t0, 2)
        return self.marks[name]


def write_json(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
