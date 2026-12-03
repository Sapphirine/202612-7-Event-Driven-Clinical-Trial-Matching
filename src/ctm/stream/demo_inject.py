"""Live demo: put one new patient record into the running replay, in time order.

Why not produce it directly from the web service: the stream drops a row whose event time is below the
watermark (max event time of earlier micro-batches minus 1 s), and it moves the watermark with every row it
reads. At 200 events/s the replay advances about one simulated day per wall second, so the newest event time in
the topic changes every few milliseconds:

* a record stamped with an older time than records already in the log can land in a batch whose watermark has
  passed it (dropped as late);
* a record stamped later than the replay moves the watermark ahead of the replay, and the replay's own next
  events are then dropped as late.

The record is therefore produced by the paced producer itself, between two seconds of the replay, stamped with
the second whose events were all just produced (``ctm.stream.replayer.Replayer.on_second``). In the log it then
sits exactly where an event of that second would: every record before it has an event time <= its own, every
record after it >= its own. Its own batch's watermark is at most that second minus 1 s, so it is never late,
and it never moves the watermark past the replay.

Hand-over between the web service and the producer: files in a spool directory.

* the service writes ``<event_id>.req.json`` (the record without time) and waits for ``<event_id>.done.json``;
* the producer (``Injector.on_second``) picks up requests at most every ``poll_s``, produces each with the
  current second, flushes, and writes the ``.done.json`` with the Kafka offset and the producer's timestamp;
* the producer also writes a heartbeat file (pid, simulated second, messages sent) about once a second.

When no producer is running (the replay ended or was stopped), nothing else writes events to the topic, so
:func:`produce_direct` may stamp the record with the last replay second (from the heartbeat) and produce it
itself; that is safe for the same reason.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping

from ctm.state.timeutil import to_iso

from .messages import DEMO_EVENT_PREFIX, encode_event

RECORD_FIELDS = ("kind", "system", "code", "display", "value_num", "value_text", "unit")


class ProducerNotRunning(RuntimeError):
    pass


def new_event_id() -> str:
    return DEMO_EVENT_PREFIX + uuid.uuid4().hex[:16]


def demo_event(patient_id: str, record: Mapping[str, Any], ts: int, event_id: str) -> dict:
    """The event dict of one demo record (same fields as a replayed event; phase ``demo``)."""
    e = {k: record.get(k) for k in RECORD_FIELDS}
    e.update(event_id=event_id, patient_id=patient_id, ts=int(ts), encounter_id=None, phase="demo")
    return e


def _write_json(path: Path, obj: Any) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj, separators=(",", ":"), default=str), encoding="utf-8")
    for i in range(40):  # Windows: the replace fails while a reader has the file open
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            if i == 39:
                raise
            time.sleep(0.05)


@dataclass
class SpoolPaths:
    root: Path

    @property
    def spool(self) -> Path:
        return self.root / "inject"

    @property
    def heartbeat(self) -> Path:
        return self.root / "producer_heartbeat.json"

    @property
    def stop_file(self) -> Path:
        return self.root / "producer.stop"

    @property
    def log(self) -> Path:
        return self.root / "injections.jsonl"


def read_heartbeat(paths: SpoolPaths) -> dict | None:
    try:
        return json.loads(paths.heartbeat.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def producer_alive(paths: SpoolPaths, max_age_s: float = 5.0) -> bool:
    hb = read_heartbeat(paths)
    return bool(hb) and not hb.get("stopped") and time.time() - float(hb.get("wall", 0)) <= max_age_s


class Injector:
    """Producer side: the ``on_second`` / ``should_stop`` hooks of the demo replay."""

    def __init__(self, producer, topic: str, paths: SpoolPaths, *, poll_s: float = 0.1,
                 clock: Callable[[], float] = time.time, log=print):
        self.producer, self.topic, self.paths, self.poll_s, self.clock, self.log = producer, topic, paths, poll_s, clock, log
        self.paths.spool.mkdir(parents=True, exist_ok=True)
        self.last_ts: int | None = None
        self.sent = 0
        self.injected = 0
        self._checked = 0.0
        self._beat = 0.0

    # -- hooks -------------------------------------------------------------------------------------------
    def on_second(self, last_ts: int | None) -> None:
        if last_ts is not None:
            self.last_ts = int(last_ts)
        now = self.clock()
        if now - self._beat >= 1.0:
            self.heartbeat()
        if now - self._checked < self.poll_s:
            return
        self._checked = now
        if self.last_ts is None:
            return  # nothing replayed yet: no time to stamp a record with
        for req in sorted(self.paths.spool.glob("*.req.json")):
            self._inject(req)

    def should_stop(self) -> bool:
        return self.paths.stop_file.exists()

    def heartbeat(self, stopped: bool = False, **extra) -> None:
        self._beat = self.clock()
        try:
            self._write_beat(stopped, extra)
        except OSError as e:  # a heartbeat may be skipped; the replay must go on
            self.log(f"[inject] heartbeat not written: {e}")

    def _write_beat(self, stopped: bool, extra: dict) -> None:
        _write_json(self.paths.heartbeat, {"pid": os.getpid(), "wall": self._beat, "last_ts": self.last_ts,
                                           "last_iso": to_iso(self.last_ts) if self.last_ts is not None else None,
                                           "injected": self.injected, "topic": self.topic, "stopped": stopped,
                                           **extra})

    # -- one record ----------------------------------------------------------------------------------------
    def _inject(self, req: Path) -> None:
        try:
            r = json.loads(req.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return  # being written; next time
        eid = str(r["event_id"])
        e = demo_event(r["patient_id"], r["record"], self.last_ts, eid)
        res = produce_one(self.producer, self.topic, e)
        res["via"] = "producer"
        _write_json(self.paths.spool / f"{eid}.done.json", res)
        req.unlink(missing_ok=True)
        self.injected += 1
        self.log(f"[inject] {eid} patient {e['patient_id']} at {to_iso(self.last_ts)} -> offset {res['offset']}")


def produce_one(producer, topic: str, e: Mapping[str, Any], timeout_s: float = 10.0) -> dict:
    """Produce one event (burst of one) and wait for the broker's acknowledgement."""
    got: dict = {}

    def done(err, msg):
        if err is not None:
            got["error"] = str(err)
        else:
            got["offset"] = msg.offset()
            got["partition"] = msg.partition()
            got["kafka_ts_ms"] = msg.timestamp()[1]

    key, value = encode_event(e, burst_n=1, phase="demo")
    producer.produce(topic, value=value, key=key, on_delivery=done)
    left = producer.flush(timeout_s)
    if left or "offset" not in got:
        raise RuntimeError(f"the record was not acknowledged by Kafka ({got.get('error') or 'timeout'})")
    ms = got["kafka_ts_ms"]
    return {"event_id": e["event_id"], "patient_id": e["patient_id"], "ts": int(e["ts"]), "ts_iso": to_iso(int(e["ts"])),
            "offset": got["offset"], "partition": got["partition"], "kafka_ts_ms": ms,
            "produced_at": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(ms / 1000)) + f".{ms % 1000:03d}Z"}


def request_injection(paths: SpoolPaths, patient_id: str, record: Mapping[str, Any], event_id: str,
                      timeout_s: float = 8.0) -> dict:
    """Service side: hand the record to the running producer and wait for its offset."""
    if not producer_alive(paths):
        raise ProducerNotRunning("the paced producer is not running")
    paths.spool.mkdir(parents=True, exist_ok=True)
    _write_json(paths.spool / f"{event_id}.req.json", {"event_id": event_id, "patient_id": patient_id,
                                                        "record": {k: record.get(k) for k in RECORD_FIELDS},
                                                        "requested_at": time.time()})
    done = paths.spool / f"{event_id}.done.json"
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        if done.exists():
            try:
                res = json.loads(done.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                time.sleep(0.02)
                continue
            done.unlink(missing_ok=True)
            return res
        time.sleep(0.02)
    # not picked up: take the request back if it is still there (else the producer has it and will finish it)
    req = paths.spool / f"{event_id}.req.json"
    try:
        req.unlink()
    except FileNotFoundError:
        pass
    else:
        raise ProducerNotRunning("the producer did not pick up the record in time")
    raise TimeoutError("the producer took the record but did not confirm it in time")


def produce_direct(bootstrap: str, topic: str, paths: SpoolPaths, patient_id: str, record: Mapping[str, Any],
                   event_id: str) -> dict:
    """No producer running: stamp with the last replayed second and produce from here (nothing else is writing
    events to the topic, so the record is still in time order)."""
    hb = read_heartbeat(paths) or {}
    if hb.get("last_ts") is None:
        raise ProducerNotRunning("no replay has run yet: no simulated time to stamp the record with")
    if producer_alive(paths):
        raise RuntimeError("the producer is running; use request_injection")
    from confluent_kafka import Producer

    p = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all", "linger.ms": 0,
                  "partitioner": "murmur2_random"})
    res = produce_one(p, topic, demo_event(patient_id, record, int(hb["last_ts"]), event_id))
    res["via"] = "direct"
    return res


def log_injection(paths: SpoolPaths, entry: Mapping[str, Any]) -> None:
    paths.root.mkdir(parents=True, exist_ok=True)
    with paths.log.open("a", encoding="utf-8") as f:
        f.write(json.dumps(entry, separators=(",", ":"), default=str) + "\n")


def read_injections(paths: SpoolPaths) -> list[dict]:
    if not paths.log.exists():
        return []
    out = []
    for ln in paths.log.read_text(encoding="utf-8").splitlines():
        if ln.strip():
            try:
                out.append(json.loads(ln))
            except json.JSONDecodeError:
                continue
    return out


__all__ = ["Injector", "ProducerNotRunning", "RECORD_FIELDS", "SpoolPaths", "demo_event", "log_injection",
           "new_event_id", "produce_direct", "produce_one", "producer_alive", "read_heartbeat", "read_injections",
           "request_injection"]
