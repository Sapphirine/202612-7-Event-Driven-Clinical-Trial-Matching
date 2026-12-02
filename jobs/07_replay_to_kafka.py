"""Replay patient events (Parquet, global time order) into Kafka topic ``patient-events``.

Runs on the Windows host (``.venv``) or in the spark container. Examples::

    # create the topics (patient-events: 16 partitions, trial-updates: 4); --recreate empties them
    .venv\\Scripts\\python jobs\\07_replay_to_kafka.py topics

    # the 1,000-patient sample (same sampling as jobs/06_local_replay.py), as fast as possible
    .venv\\Scripts\\python jobs\\07_replay_to_kafka.py run --sample 1000 --fast --state data\\processed\\stream\\replayer\\acc.json

    # everyone, paced: one simulated month in about 10 wall seconds
    .venv\\Scripts\\python jobs\\07_replay_to_kafka.py run --sample 0 --speed 263000 --state ...\\demo.json

    # fixed arrival rate (messages per wall second), or a ladder of rate:seconds steps
    .venv\\Scripts\\python jobs\\07_replay_to_kafka.py run --sample 0 --rate 1500:300,2000:300 ...

    # a time slice only (for throughput tests)
    .venv\\Scripts\\python jobs\\07_replay_to_kafka.py run --sample 0 --fast --from 2016-11-01 --to 2017-11-01 ...

    # end of replay: a tick just past the window end (send it once the stream has caught up)
    .venv\\Scripts\\python jobs\\07_replay_to_kafka.py tick --at 2026-11-01T00:00:01Z

Restart: with ``--state`` the position is saved after every flush; running the
same command again continues from there (``--fresh`` starts over). Messages
sent after the last saved position may be sent twice; the stream ignores an
``event_id`` it has already applied.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.replay.source import load_patients, sample_patients  # noqa: E402
from ctm.state.timeutil import to_epoch  # noqa: E402
from ctm.stream.config import EVENTS_DIR, EVENTS_TOPIC, PATIENTS_DIR, kafka_bootstrap, repo_path  # noqa: E402
from ctm.stream.messages import encode_tick  # noqa: E402
from ctm.stream.replayer import RateSchedule, Replayer, ReplayPlan  # noqa: E402
from ctm.stream.topics import ensure_topics, partition_count  # noqa: E402


def read_ids(path: str) -> list[str]:
    """Patient ids, one per line (blank lines and '#' comments ignored)."""
    out = []
    for ln in Path(path).read_text(encoding="utf-8").splitlines():
        ln = ln.strip()
        if ln and not ln.startswith("#"):
            out.append(ln)
    return out


def producer(bootstrap: str):
    from confluent_kafka import Producer

    return Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all",
                     "linger.ms": 20, "batch.size": 1_000_000, "compression.type": "lz4",
                     "queue.buffering.max.messages": 1_000_000, "queue.buffering.max.kbytes": 1_048_576,
                     "partitioner": "murmur2_random"})


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default=None, help="Kafka bootstrap (default from KAFKA_BOOTSTRAP)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    t = sub.add_parser("topics", help="create patient-events and trial-updates")
    t.add_argument("--recreate", action="store_true", help="delete and recreate (drops all messages)")
    r = sub.add_parser("run", help="replay events")
    r.add_argument("--topic", default=EVENTS_TOPIC)
    r.add_argument("--events", default=EVENTS_DIR)
    r.add_argument("--patients", default=PATIENTS_DIR)
    r.add_argument("--phase", default="replay", choices=("replay", "history"))
    r.add_argument("--sample", type=int, default=1000, help="stratified sample as jobs/06 (0 = everyone)")
    r.add_argument("--seed", type=int, default=6893)
    r.add_argument("--from", dest="t_from", default=None, help="first simulated time (inclusive)")
    r.add_argument("--to", dest="t_to", default=None, help="end simulated time (exclusive)")
    g = r.add_mutually_exclusive_group(required=True)
    g.add_argument("--fast", action="store_true", help="as fast as possible")
    g.add_argument("--speed", type=float, help="simulated seconds per wall-clock second")
    g.add_argument("--rate", default=None,
                   help="fixed arrival rate in messages per wall-clock second, independent of simulated time; "
                        "a ladder as 'rate:seconds,rate:seconds,...' (stops when the schedule ends)")
    r.add_argument("--patients-file", default=None,
                   help="only these patients (one patient_id per line); replaces --sample")
    r.add_argument("--state", default=None, help="position file (enables restart)")
    r.add_argument("--fresh", action="store_true", help="ignore the position file and start over")
    r.add_argument("--tick-every", type=int, default=0, help="simulated seconds between ticks (0 = none)")
    r.add_argument("--final-tick", action="store_true", help="send the end tick right after the last event "
                   "(safe only when the stream keeps up; otherwise use the tick command later)")
    r.add_argument("--max-messages", type=int, default=None, help="stop after this many (testing restarts)")
    r.add_argument("--stats-out", default=None, help="write replay statistics (JSON) here")
    k = sub.add_parser("tick", help="send one tick to every partition")
    k.add_argument("--topic", default=EVENTS_TOPIC)
    k.add_argument("--at", required=True)
    a = ap.parse_args(argv)
    bs = a.bootstrap or kafka_bootstrap()

    if a.cmd == "topics":
        print(json.dumps(ensure_topics(bs, recreate=a.recreate)))
        return 0
    if a.cmd == "tick":
        p = producer(bs)
        n = partition_count(bs, a.topic)
        v = encode_tick(to_epoch(a.at))
        for i in range(n):
            p.produce(a.topic, value=v, partition=i)
        p.flush()
        print(f"[tick] {a.at} -> {n} partitions of {a.topic}")
        return 0

    ids = None
    if a.patients_file:
        ids = read_ids(a.patients_file)
    elif a.sample:
        ids = [p["patient_id"] for p in sample_patients(load_patients(repo_path(a.patients)), a.sample, a.seed)]
    plan = ReplayPlan(repo_path(a.events), a.phase, ids, a.t_from, a.t_to)
    pacer = RateSchedule.parse(a.rate) if a.rate else None
    rp = Replayer(producer(bs), a.topic, partition_count(bs, a.topic), plan,
                  speed=None if (a.fast or pacer) else a.speed, pacer=pacer,
                  state_path=a.state, tick_every=a.tick_every, final_tick=a.final_tick)
    t0 = time.time()
    pos = rp.run(resume=not a.fresh, max_messages=a.max_messages)
    out = {"messages_total": pos.sent, "done": pos.done, "wall_s": round(time.time() - t0, 2), **rp.stats,
           "patients": len(ids) if ids else "all", "from": a.t_from, "to": a.t_to,
           "speed": None if (a.fast or pacer) else a.speed, "rate": a.rate}
    print(json.dumps(out))
    if a.stats_out:
        Path(a.stats_out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.stats_out).write_text(json.dumps(out, indent=1), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
