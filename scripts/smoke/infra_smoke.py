"""Smoke test for Kafka and PostgreSQL from the Windows host.

Run:  .venv\\Scripts\\python scripts\\smoke\\infra_smoke.py [N]

- Kafka: produce N messages to a fresh topic, consume them back, compare.
- PostgreSQL: create a table, upsert N rows twice (second pass updates), check counts.
"""
import os
import sys
import time
import uuid

import psycopg
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

N = int(sys.argv[1]) if len(sys.argv) > 1 else 5000
BOOTSTRAP = f"127.0.0.1:{os.getenv('KAFKA_PORT', '9092')}"
PG_DSN = (
    f"host=127.0.0.1 port={os.getenv('POSTGRES_PORT', '5434')} "
    f"dbname={os.getenv('POSTGRES_DB', 'ctm')} user={os.getenv('POSTGRES_USER', 'ctm')} "
    f"password={os.getenv('POSTGRES_PASSWORD', 'ctm_dev')}"
)


def kafka_test() -> None:
    topic = f"smoke-{uuid.uuid4().hex[:8]}"
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    admin.create_topics([NewTopic(topic, num_partitions=4, replication_factor=1)])[topic].result()

    t0 = time.time()
    p = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 5})
    for i in range(N):
        p.produce(topic, key=str(i), value=f'{{"i": {i}}}')
        if i % 1000 == 0:
            p.poll(0)
    p.flush(30)
    t_prod = time.time() - t0

    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"g-{topic}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    seen = set()
    t0 = time.time()
    while len(seen) < N and time.time() - t0 < 60:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            continue
        seen.add(int(msg.key()))
    c.close()
    t_cons = time.time() - t0
    admin.delete_topics([topic])[topic].result()
    ok = seen == set(range(N))
    print(f"[kafka] topic={topic} produced={N} consumed={len(seen)} "
          f"produce={t_prod:.2f}s consume={t_cons:.2f}s -> {'OK' if ok else 'FAIL'}")
    assert ok


def pg_test() -> None:
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        ver = conn.execute("select version()").fetchone()[0]
        conn.execute("drop table if exists smoke_upsert")
        conn.execute("create table smoke_upsert (id int primary key, v int, updated_at timestamptz default now())")
        sql = ("insert into smoke_upsert (id, v) values (%s, %s) "
               "on conflict (id) do update set v = excluded.v, updated_at = now()")
        t0 = time.time()
        with conn.cursor() as cur:
            cur.executemany(sql, [(i, 1) for i in range(N)])
            cur.executemany(sql, [(i, 2) for i in range(N)])
        dt = time.time() - t0
        cnt, s = conn.execute("select count(*), sum(v) from smoke_upsert").fetchone()
        conn.execute("drop table smoke_upsert")
    ok = cnt == N and s == 2 * N
    print(f"[postgres] {ver.split(' on ')[0]} rows={cnt} sum={s} 2x{N} upserts={dt:.2f}s -> {'OK' if ok else 'FAIL'}")
    assert ok


if __name__ == "__main__":
    kafka_test()
    pg_test()
