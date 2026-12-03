"""Replay the event Parquet into Kafka, in global time order.

Reading: the month files of ``data/processed/events/phase=<phase>/`` in name
order (each file is sorted by ``ts, patient_id, event_id`` and months do not
overlap), optionally only some patients and a time range ``[from, to)``.

Producing: one message per event (``ctm.stream.messages``), key = patient_id,
so one patient's events stay in one partition in time order. Every message
carries ``burst_n`` (size of its patient-second burst).

Pacing: ``speed`` simulated seconds per wall-clock second (a same-second group
of events is sent once the wall clock reaches it), or ``speed=None`` for as
fast as possible.

Restart: after every flush the position (month, row inside the month after
filtering, messages sent) is written to a small JSON state file. ``resume``
continues from there. Messages produced after the last saved position may be
sent again after a crash; the stream drops them (``event_id`` already applied),
and the producer is idempotent so broker retries never duplicate.

Fixed arrival rate (throughput tests): ``pacer`` (a :class:`RateSchedule`)
sets how many messages per wall-clock second are sent, independent of the
simulated time; a schedule of steps (rate, seconds) makes a rate ladder. When
the schedule ends, the run stops at the next second boundary (position saved).

Ticks: after a flush, a tick ``{"kind": "tick", "ts": X}`` goes to every
partition; it promises all events <= X are already in the topic. A final tick
at the end of the range lets the stream fire time-driven changes up to there.
"""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Callable, Iterator, Protocol

from ctm.replay.source import month_files, read_month
from ctm.state.timeutil import to_epoch, to_iso

from .config import WINDOW_END
from .messages import burst_sizes, encode_event, encode_tick


class Producer(Protocol):
    def produce(self, topic: str, value: bytes = ..., key: bytes | None = ..., partition: int = ...) -> None: ...
    def poll(self, timeout: float = ...) -> int: ...
    def flush(self, timeout: float = ...) -> int: ...


@dataclass
class ReplayPlan:
    events_dir: str
    phase: str = "replay"
    patient_ids: list[str] | None = None
    t_from: str | None = None   # inclusive
    t_to: str | None = None     # exclusive

    def signature(self) -> str:
        ids = hashlib.sha1("\n".join(sorted(self.patient_ids)).encode()).hexdigest() if self.patient_ids else None
        return json.dumps({"phase": self.phase, "ids": ids, "from": self.t_from, "to": self.t_to}, sort_keys=True)


@dataclass
class Position:
    ym: str | None = None
    row: int = 0
    sent: int = 0
    ticks: int = 0
    last_ts: int | None = None
    done: bool = False
    plan: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


def iter_rows(plan: ReplayPlan, start: Position | None = None) -> Iterator[tuple[str, int, dict, int]]:
    """``(ym, row_index, row, burst_n)`` in time order, from ``start`` on."""
    ids = None
    if plan.patient_ids is not None:
        import pyarrow as pa

        ids = pa.array(sorted(set(plan.patient_ids)), pa.string())
    lo = to_epoch(plan.t_from) if plan.t_from else None
    hi = to_epoch(plan.t_to) if plan.t_to else None
    for ym, files in month_files(plan.events_dir, plan.phase):
        if start is not None and start.ym is not None and ym < start.ym:
            continue
        if lo is not None and ym < to_iso(lo)[:7]:
            continue
        if hi is not None and ym > to_iso(hi - 1)[:7]:
            break
        rows = read_month(files, ids)
        if lo is not None or hi is not None:
            rows = [r for r in rows if (lo is None or r["ts"] >= lo) and (hi is None or r["ts"] < hi)]
        sizes = burst_sizes(rows)
        first = start.row if (start is not None and start.ym == ym) else 0
        for i in range(first, len(rows)):
            yield ym, i, rows[i], sizes[i]


@dataclass
class RateSchedule:
    """Piecewise constant arrival rate: ``steps = [(messages per second, seconds), ...]``.

    ``due(n)`` is the wall-clock offset (seconds after the start) at which message number ``n`` (0-based) may be
    sent, or None once the schedule is used up. A step with rate 0 is a pause. ``boundaries()`` gives each
    step's start and end offset and its planned number of messages.
    """

    steps: list[tuple[float, float]]

    def __post_init__(self):
        if not self.steps:
            raise ValueError("empty rate schedule")
        for r, s in self.steps:
            if r < 0 or s <= 0:
                raise ValueError(f"bad step ({r}, {s})")

    @classmethod
    def parse(cls, text: str) -> "RateSchedule":
        """``"1000:300,1500:300"`` (rate:seconds, comma separated); a bare rate means one endless step."""
        steps = []
        for part in text.split(","):
            part = part.strip()
            if not part:
                continue
            if ":" in part:
                r, s = part.split(":", 1)
                steps.append((float(r), float(s)))
            else:
                steps.append((float(part), float("inf")))
        return cls(steps)

    def boundaries(self) -> list[dict]:
        out, t, n = [], 0.0, 0
        for i, (r, s) in enumerate(self.steps):
            k = r * s if s != float("inf") else float("inf")
            out.append({"step": i, "rate": r, "start_s": t, "end_s": t + s, "first_msg": n, "messages": k})
            t += s
            n += k
        return out

    def due(self, n: int) -> float | None:
        t, first = 0.0, 0.0
        for r, s in self.steps:
            k = r * s if s != float("inf") else float("inf")
            if n < first + k:
                return t + (n - first) / r
            t += s
            first += k
        return None


@dataclass
class Replayer:
    producer: Producer
    topic: str
    partitions: int
    plan: ReplayPlan
    speed: float | None = None           # simulated seconds per wall second; None = as fast as possible
    pacer: RateSchedule | None = None    # fixed arrival rate (messages per wall second); overrides speed
    on_progress: Callable[[float, int], None] | None = None  # (wall clock, messages sent in this run), ~1/s
    state_path: str | None = None
    flush_every: int = 50_000            # messages between flushes (and saved positions)
    tick_every: int = 0                  # simulated seconds between ticks (0 = only the final tick)
    final_tick: bool = True
    window_end: str = WINDOW_END         # final tick when the plan has no upper bound
    log:Callable[[str], None] = print
    log_every_s: float = 10.0
    # Live demo (ctm.stream.demo_inject): ``on_second(last_ts)`` is called between two seconds of the replay (every
    # event of second ``last_ts`` is produced, none of the next one), so a record produced there with ``ts = last_ts``
    # sits in time order in the log. ``should_stop()`` is checked at the same place; True stops like max_messages
    # (flush, position saved). Both None: no change.
    on_second: Callable[[int | None], None] | None = None
    should_stop: Callable[[], bool] | None = None
    sleep: Callable[[float], None] = time.sleep
    clock: Callable[[], float] = time.monotonic
    stats: dict = field(default_factory=dict)

    # -- state file -----------------------------------------------------------

    def load_position(self) -> Position:
        if not self.state_path or not Path(self.state_path).is_file():
            return Position(plan=self.plan.signature())
        d = json.loads(Path(self.state_path).read_text(encoding="utf-8"))
        pos = Position(**d)
        if pos.plan != self.plan.signature():
            raise ValueError(f"state file {self.state_path} belongs to another plan; use a new state file")
        return pos

    def save_position(self, pos: Position) -> None:
        if not self.state_path:
            return
        p = Path(self.state_path)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(p.suffix + ".tmp")
        tmp.write_text(json.dumps(pos.to_dict()), encoding="utf-8")
        tmp.replace(p)

    # -- producing --------------------------------------------------------------

    def _ticks(self, ts: int, pos: Position) -> None:
        self.producer.flush()
        v = encode_tick(ts)
        for p in range(self.partitions):
            self.producer.produce(self.topic, value=v, partition=p)
        self.producer.flush()
        pos.ticks += 1

    def run(self, resume: bool = True, max_messages: int | None = None) -> Position:
        pos = self.load_position() if resume else Position(plan=self.plan.signature())
        if pos.done:
            self.log(f"[replay] already finished ({pos.sent} messages); nothing to do")
            return pos
        start_wall = self.clock()
        sim0 = None
        last_log = start_wall
        last_progress = start_wall
        since_flush = 0
        next_tick = None
        sent_at_start = pos.sent
        cur_ts = None
        for ym, i, row, n in iter_rows(self.plan, pos):
            ts = row["ts"]
            if self.tick_every and next_tick is None:
                next_tick = (ts // self.tick_every + 1) * self.tick_every
            if ts != cur_ts:  # a new second: pacing, ticks, flush points sit between seconds
                if self.on_second is not None:
                    self.on_second(cur_ts if cur_ts is not None else pos.last_ts)
                if next_tick is not None and ts > next_tick:
                    while next_tick + self.tick_every < ts:
                        next_tick += self.tick_every
                    pos.ym, pos.row = ym, i
                    self._ticks(next_tick, pos)  # every event <= next_tick (< ts) is already sent
                    next_tick += self.tick_every
                    self.save_position(pos)
                    since_flush = 0
                if since_flush >= self.flush_every:
                    self.producer.flush()
                    pos.ym, pos.row = ym, i
                    self.save_position(pos)
                    since_flush = 0
                if self.speed and self.pacer is None:
                    if sim0 is None:
                        sim0 = ts
                    due = start_wall + (ts - sim0) / self.speed
                    wait = due - self.clock()
                    if wait > 0.001:
                        self.sleep(wait)
                cur_ts = ts
                stop_why = None
                if max_messages is not None and pos.sent - sent_at_start >= max_messages:
                    stop_why = "max_messages"
                elif self.pacer is not None and self.pacer.due(pos.sent - sent_at_start) is None:
                    stop_why = "end of the rate schedule"
                elif self.should_stop is not None and self.should_stop():
                    stop_why = "stop requested"
                if stop_why:
                    self.producer.flush()
                    pos.ym, pos.row = ym, i
                    self.save_position(pos)
                    self.log(f"[replay] stopped after {pos.sent - sent_at_start} messages ({stop_why})")
                    self._finish_stats(pos, sent_at_start, start_wall)
                    return pos
            if self.pacer is not None:
                due = self.pacer.due(pos.sent - sent_at_start)
                if due is not None:  # None: the schedule ends at the next second boundary
                    wait = start_wall + due - self.clock()
                    if wait > 0.001:
                        self.sleep(wait)
            key, value = encode_event(row, n, self.plan.phase)
            while True:
                try:
                    self.producer.produce(self.topic, value=value, key=key)
                    break
                except BufferError:  # local queue full: let the client deliver
                    self.producer.poll(0.05)
            pos.sent += 1
            pos.last_ts = ts
            since_flush += 1
            if self.on_progress is not None and (pos.sent - sent_at_start) % 100 == 0:
                now = self.clock()
                if now - last_progress >= 1.0:
                    self.on_progress(now, pos.sent - sent_at_start)
                    last_progress = now
            if pos.sent % 1000 == 0:
                self.producer.poll(0)
                now = self.clock()
                if now - last_log >= self.log_every_s:
                    rate = (pos.sent - sent_at_start) / max(1e-9, now - start_wall)
                    self.log(f"[replay] {pos.sent:,} sent, sim {to_iso(ts)}, {rate:,.0f} msg/s")
                    last_log = now
        self.producer.flush()
        pos.ym, pos.row = None, 0
        if self.final_tick:
            # one second past the end of the range: the stream's watermark then passes every
            # timer up to and including the end (its horizon stops the patients at the end itself)
            end = to_epoch(self.plan.t_to) if self.plan.t_to else to_epoch(self.window_end)
            self._ticks(end + 1, pos)
        pos.done = True
        self.save_position(pos)
        self._finish_stats(pos, sent_at_start, start_wall)
        self.log(f"[replay] done: {self.stats}")
        return pos

    def _finish_stats(self, pos: Position, sent_at_start: int, start_wall: float) -> None:
        wall = self.clock() - start_wall
        self.stats = {"messages": pos.sent - sent_at_start, "wall_s": round(wall, 2),
                      "msg_per_s": round((pos.sent - sent_at_start) / wall, 1) if wall > 0 else None,
                      "ticks": pos.ticks}
        if self.on_progress is not None:
            self.on_progress(self.clock(), pos.sent - sent_at_start)


class ListProducer:
    """In-memory producer for tests: records (topic, partition, key, value) with a key hash partitioner."""

    def __init__(self, partitions: int = 4):
        self.partitions = partitions
        self.records: list[tuple[str, int, bytes | None, bytes]] = []
        self.flushes = 0

    def produce(self, topic: str, value: bytes = b"", key: bytes | None = None, partition: int | None = None):
        if partition is None:
            partition = int(hashlib.md5(key or b"").hexdigest(), 16) % self.partitions
        self.records.append((topic, partition, key, value))

    def poll(self, timeout: float = 0) -> int:
        return 0

    def flush(self, timeout: float = 0) -> int:
        self.flushes += 1
        return 0
