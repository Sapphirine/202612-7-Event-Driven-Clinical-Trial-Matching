"""Kafka message format of topic ``patient-events`` and burst grouping.

Event message (key = ``patient_id``, value = UTF-8 JSON, one event per message)::

    {"event_id": "...", "patient_id": "...", "ts": "2016-11-01T00:02:11Z", "kind": "condition_onset",
     "system": "SNOMED", "code": "90460009", "display": "...", "value_num": null, "value_text": null,
     "unit": null, "encounter_id": "...", "phase": "replay", "burst_n": 3}

The fields are exactly those of ``data/processed/events_sample.jsonl`` plus
``burst_n``: the number of events of this patient with this timestamp (the
burst the event belongs to). The stream uses it to know when a burst is
complete even if a micro-batch boundary falls inside it. A message without
``burst_n`` (another producer) is still accepted; its burst is then complete
once a later event of the same patient arrives or the watermark passes it.

Tick message (no key, sent to every partition, after a producer flush)::

    {"kind": "tick", "ts": "2026-11-01T00:00:00Z", "event_id": null, "patient_id": null}

A tick promises that every event with ``ts`` <= the tick time has already been
written. The stream uses ticks only to move its watermark (the final tick lets
time-driven changes up to the end of the window fire).
"""

from __future__ import annotations

import json
from typing import Any, Iterable, Mapping

from ctm.state.timeutil import to_epoch, to_iso

EVENT_FIELDS = ("event_id", "patient_id", "ts", "kind", "system", "code", "display", "value_num",
                "value_text", "unit", "encounter_id", "phase")
TICK = "tick"


def _clean(v: Any) -> Any:
    # pyarrow gives None for nulls; guard against NaN from pandas paths
    if isinstance(v, float) and v != v:
        return None
    return v


def event_value(e: Mapping[str, Any], burst_n: int | None = None, phase: str | None = None) -> dict:
    """The JSON object of one event (``ts`` as ISO-8601 UTC)."""
    out = {k: _clean(e.get(k)) for k in EVENT_FIELDS}
    out["ts"] = to_iso(to_epoch(e["ts"]))
    if phase is not None:
        out["phase"] = phase
    if burst_n is not None:
        out["burst_n"] = int(burst_n)
    return out


def encode_event(e: Mapping[str, Any], burst_n: int | None = None, phase: str | None = None
                 ) -> tuple[bytes, bytes]:
    """(key, value) bytes of one event message."""
    v = event_value(e, burst_n, phase)
    return str(e["patient_id"]).encode(), json.dumps(v, separators=(",", ":"), ensure_ascii=False).encode()


def encode_tick(ts) -> bytes:
    return json.dumps({"kind": TICK, "ts": to_iso(to_epoch(ts)), "event_id": None, "patient_id": None},
                      separators=(",", ":")).encode()


def decode(value: bytes | str) -> dict:
    """Message value -> event dict with integer epoch ``ts`` (what the engine uses).

    Judge answers (``kind == "judge_answer"``) carry no ``ts``: they are not events and take effect at the
    patient's clock when they arrive."""
    d = json.loads(value)
    if d.get("ts") is not None:
        d["ts"] = to_epoch(d["ts"])
    return d


ANSWER = "judge_answer"
VIEW_REQUEST = "view_request"
NO_TS_KINDS = (ANSWER, VIEW_REQUEST)   # control messages: null event time, never late

# Records sent by the live demo controls (``ctm.stream.demo_inject``) carry event ids with this prefix. They are
# ordinary events for the engine; the operator only additionally writes a trace row for them (``event_traces``).
DEMO_EVENT_PREFIX = "demo-"


def is_demo_event(e: Mapping[str, Any]) -> bool:
    return str(e.get("event_id") or "").startswith(DEMO_EVENT_PREFIX)


def encode_view_request(patient_id: str, criterion_id: str, facts_hash: str, as_of: int | None
                        ) -> tuple[bytes, bytes]:
    """Batch drain: ask the operator for the fact view of (criterion, facts_hash) of one patient."""
    v = {"kind": VIEW_REQUEST, "patient_id": patient_id, "criterion_id": criterion_id, "facts_hash": facts_hash,
         "as_of": as_of}
    return str(patient_id).encode(), json.dumps(v, separators=(",", ":")).encode()


def encode_answer(answer: Mapping[str, Any]) -> tuple[bytes, bytes]:
    """(key, value) bytes of one judge answer message on the patient-events topic (key = patient_id).

    No ``ts``: Spark gives it a null event time, so it neither moves the watermark nor is dropped as late."""
    v = {"kind": ANSWER, **{k: v for k, v in answer.items() if k != "kind"}}
    v.pop("ts", None)
    return str(answer["patient_id"]).encode(), json.dumps(v, separators=(",", ":"), ensure_ascii=False).encode()


def is_tick(d: Mapping[str, Any]) -> bool:
    return d.get("kind") == TICK


def burst_sizes(rows: Iterable[Mapping[str, Any]]) -> list[int]:
    """For rows sorted by (ts, patient_id, ...): the size of each row's (patient, second) burst."""
    rows = list(rows)
    out = [0] * len(rows)
    i = 0
    n = len(rows)
    while i < n:
        j = i
        k = (rows[i]["ts"], rows[i]["patient_id"])
        while j < n and (rows[j]["ts"], rows[j]["patient_id"]) == k:
            j += 1
        for x in range(i, j):
            out[x] = j - i
        i = j
    return out


def group_bursts(events: Iterable[Mapping[str, Any]]) -> list[tuple[int, list[dict]]]:
    """One patient's events (any order) -> ``[(ts, burst), ...]`` in time order.

    Inside a burst events are ordered by ``event_id`` (the order of the event
    files and of the offline replay). Exact duplicates (same ``event_id``) are
    kept once.
    """
    seen: set[str] = set()
    by_ts: dict[int, list[dict]] = {}
    for e in events:
        eid = str(e["event_id"])
        if eid in seen:
            continue
        seen.add(eid)
        by_ts.setdefault(int(e["ts"]), []).append(dict(e))
    return [(ts, sorted(by_ts[ts], key=lambda e: str(e["event_id"]))) for ts in sorted(by_ts)]


def burst_complete(ts: int, burst: list[Mapping[str, Any]], later_event: bool, watermark_s: float | None) -> bool:
    """Is this buffered burst complete (safe to process)?

    * its announced size (``burst_n``) has been reached, or
    * a later event of the same patient arrived (same partition, so in order), or
    * the watermark passed its second (any event of that second would now be late).
    """
    if later_event:
        return True
    ns = [e.get("burst_n") for e in burst if e.get("burst_n") is not None]
    if ns and len(burst) >= max(int(n) for n in ns):
        return True
    return watermark_s is not None and watermark_s > ts
