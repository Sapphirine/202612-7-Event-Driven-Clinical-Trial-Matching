# Spark runtime for this project: Python 3.13 (same as the host .venv) + OpenJDK 21 + PySpark.
# Built only from official images / Debian packages / PyPI / Maven Central.
FROM python:3.13-slim-trixie

ARG SPARK_VERSION=4.2.1

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-21-jre-headless procps tini \
 && rm -rf /var/lib/apt/lists/*

# The JDK folder name carries the architecture (java-21-openjdk-amd64 / -arm64). A fixed link keeps
# JAVA_HOME the same on Intel/AMD and Apple Silicon hosts.
RUN ln -s "java-21-openjdk-$(dpkg --print-architecture)" /usr/lib/jvm/java-21 \
 && test -x /usr/lib/jvm/java-21/bin/java

ENV JAVA_HOME=/usr/lib/jvm/java-21 \
    PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    SPARK_IVY_DIR=/opt/ivy

COPY requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt \
 && python -c "import pyspark; assert pyspark.__version__ == '${SPARK_VERSION}', pyspark.__version__"

# Pre-fetch the Kafka connector (and its dependencies) from Maven Central into /opt/ivy,
# so streaming jobs start offline and fast.
RUN python - <<EOF
from pyspark.sql import SparkSession
s = (SparkSession.builder.master("local[1]")
     .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:${SPARK_VERSION}")
     .config("spark.jars.ivy", "/opt/ivy").getOrCreate())
s.stop()
EOF

WORKDIR /workspace
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["bash"]
