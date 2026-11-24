"""Shared settings for the smoke scripts.

Works both inside the `spark` container (repo mounted at /workspace) and on the host.
Connection settings come from env vars; defaults match docker-compose.yml.
"""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TMP = ROOT / "data" / "tmp"

IN_CONTAINER = Path("/.dockerenv").exists()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:19092" if IN_CONTAINER else "127.0.0.1:9092")
PG_HOST = os.getenv("PG_HOST", "postgres" if IN_CONTAINER else "127.0.0.1")
PG_PORT = os.getenv("PG_PORT", "5432" if IN_CONTAINER else os.getenv("POSTGRES_PORT", "5434"))
PG_DB = os.getenv("POSTGRES_DB", "ctm")
PG_USER = os.getenv("POSTGRES_USER", "ctm")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "ctm_dev")
PG_DSN = f"host={PG_HOST} port={PG_PORT} dbname={PG_DB} user={PG_USER} password={PG_PASSWORD}"


def spark_session(app: str, kafka: bool = False):
    from pyspark.sql import SparkSession
    import pyspark

    b = (
        SparkSession.builder.appName(app)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "8g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "48"))
        .config("spark.ui.showConsoleProgress", "false")
    )
    if os.getenv("SPARK_IVY_DIR"):  # set in the image: Kafka connector jars are cached there
        b = b.config("spark.jars.ivy", os.environ["SPARK_IVY_DIR"])
    if Path("/scratch").is_dir():  # docker volume on the Linux disk: much faster than the bind mount
        b = b.config("spark.local.dir", "/scratch/spark-local")
    if kafka:
        ver = pyspark.__version__
        b = b.config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{ver}")
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
