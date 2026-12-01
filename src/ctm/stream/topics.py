"""Kafka topics of the project.

``patient-events`` (1 partition, key = patient_id)
    One message per patient event (``ctm.stream.messages``) in global time
    order. Why one partition:

    * Spark's event-time watermark is global: max event time seen in earlier
      batches minus the delay, over *all* partitions (Flink would take the
      minimum over partitions; Spark does not). With several partitions, a
      rate-limited micro-batch (``maxOffsetsPerTrigger``, needed for bounded
      batches, catch-up and restarts) takes the same *share of offsets* from
      every partition, not the same *time range*, so partitions drift apart in
      event time. Measured on the 1,000-patient replay (key-hash partitions,
      proportional reads like Spark's): the delay needed so that no event is
      late is 0 days with 1 partition, 177 days with 4, 616 days with 16 and
      about 1,200 days with 32 (``data/processed/stream/skew_1000.json``). A
      late row is dropped by Spark, which would break equality with the
      offline replay; a delay of years would make time-driven changes years late.
    * Parallelism does not come from Kafka partitions here: Spark splits the
      one partition's offset range into ``minPartitions`` read tasks, and the
      per-patient work runs in the shuffle partitions of the stateful operator.
    * One partition of one broker takes far more than this workload
      (19.2 M messages, about 7 GB) at the rates measured.

    The key is still the patient, so moving to more partitions later keeps
    per-patient order; it would need the stream to stay close to the head of
    the log (small skew) or a per-partition watermark.

``trial-updates`` (4 partitions, key = nct_id)
    One message per change of a trial, so that new or edited trials reach the
    matcher the same way patient events do (format in ``ctm.trialupd.study``)::

        {"nct_id": "NCT01234567", "op": "upsert" | "withdraw", "ts": "2026-11-25T00:00:00Z",
         "source": "ctgov:2026-11-25", "study": {<the study's registry fields and eligibility text>}}

    (or, instead of ``study``, ``trial`` metadata plus already converted ``criteria``).
    ``upsert`` replaces the trial and all its criteria; ``withdraw`` stops
    tracking it. Consumed by jobs/13 (``ctm.trialupd``): each new trial version is
    evaluated against every patient's state at one simulated time, outside the
    per-patient stateful operator of the patient stream.
"""

from __future__ import annotations

from .config import EVENTS_PARTITIONS, EVENTS_TOPIC, TRIALS_PARTITIONS, TRIALS_TOPIC

TOPICS = {
    EVENTS_TOPIC: {"partitions": EVENTS_PARTITIONS, "config": {"retention.ms": "-1", "cleanup.policy": "delete"}},
    TRIALS_TOPIC: {"partitions": TRIALS_PARTITIONS, "config": {"retention.ms": "-1", "cleanup.policy": "delete"}},
}


def ensure_topics(bootstrap: str, recreate: bool = False, names: list[str] | None = None,
                  partitions: dict[str, int] | None = None, log=print) -> dict:
    """Create the topics (and delete them first with ``recreate``). Returns {name: partitions}."""
    import time

    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    names = names or list(TOPICS)
    existing = admin.list_topics(timeout=10).topics
    if recreate:
        dele = [n for n in names if n in existing]
        if dele:
            for n, f in admin.delete_topics(dele, operation_timeout=30).items():
                f.result()
                log(f"[topics] deleted {n}")
            for _ in range(60):  # deletion is asynchronous
                if not any(n in admin.list_topics(timeout=10).topics for n in dele):
                    break
                time.sleep(0.5)
        existing = admin.list_topics(timeout=10).topics
    new = []
    for n in names:
        if n in existing:
            continue
        spec = TOPICS.get(n, TOPICS[EVENTS_TOPIC])  # other names: like patient-events (one partition)
        p = (partitions or {}).get(n, spec["partitions"])
        new.append(NewTopic(n, num_partitions=p, replication_factor=1, config=spec["config"]))
    if new:
        for n, f in admin.create_topics(new, operation_timeout=30).items():
            f.result()
            log(f"[topics] created {n}")
    for _ in range(40):  # creation is asynchronous too
        md = admin.list_topics(timeout=10).topics
        if all(n in md and md[n].partitions for n in names):
            break
        time.sleep(0.25)
    return {n: len(md[n].partitions) for n in names if n in md}


def partition_count(bootstrap: str, topic: str) -> int:
    from confluent_kafka.admin import AdminClient

    md = AdminClient({"bootstrap.servers": bootstrap}).list_topics(topic, timeout=10)
    return len(md.topics[topic].partitions)


def end_offsets(bootstrap: str, topic: str) -> dict[int, int]:
    """High watermark (next offset) of every partition."""
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "ctm-offsets-probe", "enable.auto.commit": False})
    try:
        md = c.list_topics(topic, timeout=10)
        out = {}
        for p in md.topics[topic].partitions:
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            out[p] = hi
        return out
    finally:
        c.close()
