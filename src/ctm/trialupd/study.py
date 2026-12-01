"""ClinicalTrials.gov API v2 study JSON -> flat trial record -> ``trial-updates`` message.

The record has the columns of ``data/processed/trials`` (jobs/01) that scope and
matching need, computed the same way (ages in years with the unit factors of
jobs/01), so a study taken from the daily update files and the same study taken
from the registry snapshot give the same record.

Message (one per study and update; Kafka key = ``nct_id``)::

    {"nct_id": "NCT01234567", "op": "upsert", "ts": "2026-11-25T00:00:00Z",
     "source": "ctgov:2026-11-25", "study": {<record>}}

``op`` is ``upsert`` (the study as it is now; the consumer decides whether it is
in scope) or ``withdraw`` (stop matching the trial). ``ts`` is the registry's
last-update date of the study. A message may instead carry ``trial`` (trial
metadata) and ``criteria`` (rule-format records, already converted); the
consumer then uses those criteria as they are.
"""

from __future__ import annotations

import json
import re
from typing import Any, Iterable, Iterator, Mapping

AGE_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]+)\s*$")
UNIT_TO_YEARS = {"year": 1.0, "month": 1 / 12, "week": 7 / 365.25, "day": 1 / 365.25,
                 "hour": 1 / 8766.0, "minute": 1 / 525960.0}
"""Same as jobs/01_ingest_trials.py."""

RECORD_FIELDS = ("nct_id", "brief_title", "overall_status", "study_type", "conditions", "condition_mesh_terms",
                 "sex", "min_age_raw", "max_age_raw", "min_age_years", "max_age_years", "eligibility_text",
                 "last_update_post_date")


def age_years(raw: str | None) -> float | None:
    """``"18 Years"`` -> 18.0, ``"6 Months"`` -> 0.5; anything else -> None (as jobs/01)."""
    if raw is None:
        return None
    m = AGE_RE.match(str(raw))
    if not m:
        return None
    unit = m.group(2).lower()
    if unit.endswith("s"):
        unit = unit[:-1]
    k = UNIT_TO_YEARS.get(unit)
    return None if k is None else float(m.group(1)) * k


def _get(d: Mapping[str, Any] | None, *path: str):
    for p in path:
        if not isinstance(d, Mapping):
            return None
        d = d.get(p)
    return d


def study_record(study: Mapping[str, Any]) -> dict:
    """The flat record of one API v2 study."""
    p = study.get("protocolSection") or {}
    el = p.get("eligibilityModule") or {}
    meshes = _get(study, "derivedSection", "conditionBrowseModule", "meshes") or []
    return {
        "nct_id": _get(p, "identificationModule", "nctId"),
        "brief_title": _get(p, "identificationModule", "briefTitle"),
        "overall_status": _get(p, "statusModule", "overallStatus"),
        "study_type": _get(p, "designModule", "studyType"),
        "conditions": list(_get(p, "conditionsModule", "conditions") or []),
        "condition_mesh_terms": [m.get("term") for m in meshes if isinstance(m, Mapping) and m.get("term")],
        "sex": el.get("sex"),
        "min_age_raw": el.get("minimumAge"),
        "max_age_raw": el.get("maximumAge"),
        "min_age_years": age_years(el.get("minimumAge")),
        "max_age_years": age_years(el.get("maximumAge")),
        "eligibility_text": el.get("eligibilityCriteria"),
        "last_update_post_date": _get(p, "statusModule", "lastUpdatePostDateStruct", "date"),
    }


def update_message(record: Mapping[str, Any], source: str, op: str = "upsert") -> dict:
    """The ``trial-updates`` message of one study record."""
    if op not in ("upsert", "withdraw"):
        raise ValueError(f"bad op {op!r}")
    day = record.get("last_update_post_date") or source.rsplit(":", 1)[-1]
    return {"nct_id": record["nct_id"], "op": op, "ts": f"{str(day)[:10]}T00:00:00Z", "source": source,
            "study": {k: record.get(k) for k in RECORD_FIELDS}}


def read_update_day(path, source: str | None = None) -> Iterator[dict]:
    """Messages of one fetched day file (``data/raw/ctgov_updates/<day>.jsonl``), streamed line by line."""
    from pathlib import Path

    path = Path(path)
    src = source or f"ctgov:{path.name.split('.')[0]}"
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                yield update_message(study_record(json.loads(line)), src)


def encode(msg: Mapping[str, Any]) -> bytes:
    return json.dumps(msg, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def decode(value: bytes | str) -> dict:
    return json.loads(value)


def produce(bootstrap: str, topic: str, messages: Iterable[Mapping[str, Any]], log=print) -> int:
    """Write messages to Kafka (key = nct_id, so one trial's updates stay in order). Returns the count."""
    from confluent_kafka import Producer

    p = Producer({"bootstrap.servers": bootstrap, "linger.ms": 50, "compression.type": "lz4",
                  "enable.idempotence": True})
    n = 0
    for m in messages:
        while True:
            try:
                p.produce(topic, key=str(m["nct_id"]).encode(), value=encode(m))
                break
            except BufferError:
                p.poll(0.5)
        n += 1
        if n % 1000 == 0:
            p.poll(0)
    left = p.flush(60)
    if left:
        raise RuntimeError(f"{left} messages not delivered to {topic}")
    log(f"[produce] {n} messages -> {topic}")
    return n
