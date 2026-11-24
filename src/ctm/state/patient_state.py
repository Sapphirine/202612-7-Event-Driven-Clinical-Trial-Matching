"""Per-patient state built from a patient record and a stream of events.

What is stored (all times are epoch seconds, see :mod:`ctm.state.timeutil`):

==========  =====================================================  ===========================
store       content                                                fed by
==========  =====================================================  ===========================
``bounds``  key -> sorted ``(ts, event_id, +1|-1)`` boundaries       condition_onset/_resolved,
                                                                    medication_start/_stop
``obs``     key -> sorted ``(ts, event_id, value_num, value_text,   observation
            unit)``
``points``  key -> sorted ``(ts, event_id)``                        procedure, encounter
``death``   ``(ts, event_id)`` or None                              death
``labels``  key -> display text (last seen)                         every event
==========  =====================================================  ===========================

Periods (when a condition was active, when a drug was taken) are derived from
the boundaries on demand and cached; see :meth:`PatientState.periods`.

Guarantees
----------
* **Order does not matter.** The stored content is a pure function of the
  *set* of distinct events applied, so any arrival order (late, early,
  shuffled, any window size) gives the same state. A late event only means
  results computed before it arrived were based on less information.
* **Duplicates are ignored.** Re-applying an ``event_id`` already stored is a
  no-op (:meth:`apply` returns False). Two different ``event_id`` values with
  identical content are two records.
* **Same-timestamp bursts.** Boundaries at the same instant are combined
  before pairing, so "stop the old prescription, start the renewal" at one
  timestamp is one continuous period, while "start and stop" at one timestamp
  with nothing running is a zero-length period (counts for ``ever``, never
  for ``current``).
* **Unmatched stops.** A stop / resolve with nothing running means the patient
  had it before the record began: it becomes a period with unknown start that
  ends at the stop time. Extra starts while already running nest (the period
  ends when all of them have stopped).
* Death is known only from a ``death`` event; the record's ``death_date`` is
  kept for display but does not by itself make the patient dead.
"""

from __future__ import annotations

import json
from bisect import insort
from datetime import date
from itertools import groupby
from typing import Any, Mapping

from ctm.rules.keys import EVENT_KINDS, FAMILY_BY_KIND, event_key

from .timeutil import parse_date, to_epoch

UNKNOWN_START = -(1 << 62)
"""Start of a period whose beginning predates the record."""
OPEN_END = 1 << 62
"""End of a period that has not stopped."""

STATE_FORMAT_VERSION = 1

# A period: (start, end, start_event_id, end_event_id); start may be UNKNOWN_START,
# end may be OPEN_END, the event ids are None in those cases.
Period = tuple[int, int, str | None, str | None]

_RECORD_FIELDS = ("patient_id", "birth_date", "death_date", "sex", "race", "ethnicity", "cohort")


def _compute_periods(bounds: list[tuple[int, str, int]]) -> list[Period]:
    """Pair start (+1) / stop (-1) boundaries of one code into periods.

    Boundaries at the same timestamp are combined first (see module docs), so
    the result depends only on the multiset of boundaries.
    """
    periods: list[Period] = []
    count = 0
    start_ts, start_eid = 0, None
    for ts, group in groupby(bounds, key=lambda b: b[0]):
        group = list(group)
        starts = [b[1] for b in group if b[2] > 0]
        stops = [b[1] for b in group if b[2] < 0]
        if count == 0:
            pairs = min(len(starts), len(stops))
            if len(stops) > len(starts):
                periods.append((UNKNOWN_START, ts, None, min(stops)))
            elif pairs:
                periods.append((ts, ts, min(starts), min(stops)))
            if len(starts) > len(stops):
                count = len(starts) - len(stops)
                start_ts, start_eid = ts, min(starts)
        else:
            count += len(starts) - len(stops)
            if count <= 0:
                periods.append((start_ts, ts, start_eid, min(stops)))
                count = 0
    if count > 0:
        periods.append((start_ts, OPEN_END, start_eid, None))
    periods.sort()
    return periods


def merge_periods(periods: list[Period]) -> list[Period]:
    """Union of periods; touching or overlapping periods become one."""
    if len(periods) <= 1:
        return list(periods)
    ps = sorted(periods, key=lambda p: (p[0], p[1], p[2] or "", p[3] or ""))
    out = [ps[0]]
    for p in ps[1:]:
        cur = out[-1]
        if p[0] <= cur[1]:
            if p[1] > cur[1]:
                out[-1] = (cur[0], p[1], cur[2], p[3])
        else:
            out.append(p)
    return out


class PatientState:
    """Everything the evaluator needs to know about one patient.

    Build with ``PatientState(patient_record)`` and feed events with
    :meth:`apply`. Serialise with :meth:`to_dict` / :meth:`from_dict`
    (or the ``*_json`` variants).
    """

    __slots__ = (
        "patient_id", "birth_date", "sex", "record",
        "death", "bounds", "obs", "points", "labels",
        "_seen", "_period_cache",
    )

    def __init__(self, patient: Mapping[str, Any]):
        if not patient.get("patient_id"):
            raise ValueError("patient record needs a patient_id")
        self.patient_id: str = str(patient["patient_id"])
        self.birth_date: date | None = parse_date(patient.get("birth_date"))
        sex = patient.get("sex")
        self.sex: str | None = sex.upper() if isinstance(sex, str) and sex.upper() in ("M", "F") else None
        rec = {k: patient.get(k) for k in _RECORD_FIELDS if patient.get(k) is not None}
        for k in ("birth_date", "death_date"):
            if k in rec:
                rec[k] = str(parse_date(rec[k]))
        self.record: dict[str, Any] = rec
        self.death: tuple[int, str] | None = None
        self.bounds: dict[str, list[tuple[int, str, int]]] = {}
        self.obs: dict[str, list[tuple[int, str, float | None, str | None, str | None]]] = {}
        self.points: dict[str, list[tuple[int, str]]] = {}
        self.labels: dict[str, str] = {}
        self._seen: set[str] = set()
        self._period_cache: dict[str, list[Period]] = {}

    # -- updates -------------------------------------------------------------

    def apply(self, event: Mapping[str, Any]) -> bool:
        """Apply one event. Return True if the state changed, False for a duplicate.

        Raises ``ValueError`` for an event that is malformed or belongs to
        another patient.
        """
        eid = event.get("event_id")
        if not eid:
            raise ValueError("event needs an event_id")
        eid = str(eid)
        if eid in self._seen:
            return False
        if str(event.get("patient_id")) != self.patient_id:
            raise ValueError(f"event {eid} is for patient {event.get('patient_id')!r}, not {self.patient_id!r}")
        kind = event.get("kind")
        if kind not in EVENT_KINDS:
            raise ValueError(f"event {eid}: unknown kind {kind!r}")
        ts = to_epoch(event["ts"])

        if kind == "death":
            # Keep the earliest death if several arrive (order independent).
            if self.death is None or (ts, eid) < self.death:
                self.death = (ts, eid)
            self._seen.add(eid)
            return True

        key = event_key(event)
        family = FAMILY_BY_KIND[kind]
        if family in ("cond", "med"):
            delta = 1 if kind in ("condition_onset", "medication_start") else -1
            insort(self.bounds.setdefault(key, []), (ts, eid, delta))
            self._period_cache.pop(key, None)
        elif family == "lab":
            num = event.get("value_num")
            num = float(num) if num is not None else None
            text = event.get("value_text")
            unit = event.get("unit")
            insort(self.obs.setdefault(key, []), (ts, eid, num, text if text is not None else None, unit or None))
        else:
            insort(self.points.setdefault(key, []), (ts, eid))
        display = event.get("display")
        if display:
            self.labels[key] = str(display)
        self._seen.add(eid)
        return True

    # -- queries -------------------------------------------------------------

    @property
    def death_ts(self) -> int | None:
        return self.death[0] if self.death is not None else None

    def periods(self, key: str) -> list[Period]:
        """Periods of one ``cond:`` / ``med:`` key, sorted by start (cached)."""
        cached = self._period_cache.get(key)
        if cached is None:
            b = self.bounds.get(key)
            cached = _compute_periods(b) if b else []
            self._period_cache[key] = cached
        return cached

    def has_event(self, event_id: str) -> bool:
        return event_id in self._seen

    @property
    def n_events(self) -> int:
        return len(self._seen)

    # -- serialisation -------------------------------------------------------

    def to_dict(self) -> dict[str, Any]:
        """Compact JSON-able form (lists instead of objects for the facts)."""
        return {
            "v": STATE_FORMAT_VERSION,
            "patient": dict(self.record),
            "death": list(self.death) if self.death else None,
            "bounds": {k: [list(b) for b in v] for k, v in self.bounds.items()},
            "obs": {k: [list(o) for o in v] for k, v in self.obs.items()},
            "points": {k: [list(p) for p in v] for k, v in self.points.items()},
            "labels": dict(self.labels),
        }

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "PatientState":
        if d.get("v") != STATE_FORMAT_VERSION:
            raise ValueError(f"unsupported state format version {d.get('v')!r}")
        st = cls(d["patient"])
        if d.get("death"):
            st.death = (int(d["death"][0]), str(d["death"][1]))
            st._seen.add(st.death[1])
        for k, v in d.get("bounds", {}).items():
            st.bounds[k] = sorted((int(ts), str(e), int(delta)) for ts, e, delta in v)
        for k, v in d.get("obs", {}).items():
            st.obs[k] = sorted(
                (int(ts), str(e), None if n is None else float(n), t, u) for ts, e, n, t, u in v
            )
        for k, v in d.get("points", {}).items():
            st.points[k] = sorted((int(ts), str(e)) for ts, e in v)
        st.labels = dict(d.get("labels", {}))
        for store in (st.bounds, st.obs, st.points):
            for facts in store.values():
                st._seen.update(f[1] for f in facts)
        return st

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), separators=(",", ":"), ensure_ascii=False)

    @classmethod
    def from_json(cls, s: str) -> "PatientState":
        return cls.from_dict(json.loads(s))

    def content_equal(self, other: "PatientState") -> bool:
        """True if both states hold the same facts (used by tests)."""
        return self.to_dict() == other.to_dict()

    def __repr__(self) -> str:
        return f"PatientState({self.patient_id!r}, events={len(self._seen)}, dead={self.death is not None})"
