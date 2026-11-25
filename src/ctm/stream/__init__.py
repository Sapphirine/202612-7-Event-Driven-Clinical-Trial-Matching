"""Streaming layer: Kafka replayer, the per-patient stateful step for Spark, and helpers.

Modules
-------
``config``     topic names, defaults, the replay window
``messages``   Kafka message encoding (events, ticks) and burst grouping
``replayer``   reads the event Parquet in time order and produces to Kafka
``topics``     topic creation (``patient-events``, ``trial-updates``)
``session``    one patient's step session over the pure step (tracing outputs)
``processor``  the per-key logic of the stateful operator (Spark-free, testable)
``bootstrap``  initial per-patient blobs from the history phase
``spark_job``  Spark glue: initial-state job, the streaming query, the sink, metrics
"""
