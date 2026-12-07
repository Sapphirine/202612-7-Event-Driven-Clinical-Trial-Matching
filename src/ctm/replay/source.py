"""Reading patients and events for the local replay.

Layout (written by ``jobs/04_build_patient_events.py``, see docs/setup/03_synthea.md)::

    data/processed/patients/*.parquet                    one row per patient
    data/processed/events/phase=<history|replay>/ym=YYYY-MM/part-*.parquet

Inside each file rows are sorted by ``ts, patient_id, event_id`` and months do
not overlap, so reading the month directories in name order gives the global
time order. Nothing here keeps more than one month file in memory.

Events come out as plain dicts in the contract shape with ``ts`` converted to
integer epoch seconds (what :mod:`ctm.state` uses internally).
"""

from __future__ import annotations

import random
from collections import defaultdict
from pathlib import Path
from typing import TYPE_CHECKING, Iterable, Iterator

if TYPE_CHECKING:  # pyarrow is imported where it is used, so the rest of ctm.replay loads without it
    import pyarrow as pa

EVENT_COLUMNS = ["event_id", "patient_id", "ts", "kind", "system", "code", "display",
                 "value_num", "value_text", "unit", "encounter_id"]


def load_patients(patients_dir: str | Path) -> list[dict]:
    """All patient records, sorted by ``patient_id`` (dates stay ``datetime.date``)."""
    import pyarrow.parquet as pq

    t = pq.read_table(str(patients_dir))
    rows = t.to_pylist()
    rows.sort(key=lambda r: r["patient_id"])
    return rows


def sample_patients(patients: list[dict], n: int | None, seed: int = 6893) -> list[dict]:
    """A fixed-seed sample of ``n`` patients, stratified (proportionally) by ``cohort``.

    ``n`` None or >= len(patients) returns everyone. Result is sorted by patient_id.
    """
    if n is None or n >= len(patients):
        return sorted(patients, key=lambda r: r["patient_id"])
    by: dict[str, list[dict]] = defaultdict(list)
    for p in sorted(patients, key=lambda r: r["patient_id"]):
        by[p.get("cohort") or "unknown"].append(p)
    total = len(patients)
    cohorts = sorted(by)
    quota = {c: int(round(n * len(by[c]) / total)) for c in cohorts}
    # fix rounding so the quotas add up to n
    diff = n - sum(quota.values())
    for c in sorted(cohorts, key=lambda c: -len(by[c])):
        if diff == 0:
            break
        step = 1 if diff > 0 else -1
        quota[c] += step
        diff -= step
    rng = random.Random(seed)
    out = []
    for c in cohorts:
        out.extend(rng.sample(by[c], min(quota[c], len(by[c]))))
    out.sort(key=lambda r: r["patient_id"])
    return out


def month_files(events_dir: str | Path, phase: str) -> list[tuple[str, list[Path]]]:
    """``[(ym, [files...]), ...]`` for one phase, in month order."""
    root = Path(events_dir) / f"phase={phase}"
    if not root.is_dir():
        return []
    out = []
    for d in sorted(p for p in root.iterdir() if p.is_dir() and p.name.startswith("ym=")):
        files = sorted(d.glob("*.parquet"))
        if files:
            out.append((d.name[3:], files))
    return out


def _to_rows(t: pa.Table) -> list[dict]:
    import pyarrow as pa
    import pyarrow.compute as pc

    ts = pc.divide(t["ts"].cast(pa.int64()), pa.scalar(1_000_000, pa.int64()))
    t = t.set_column(t.schema.get_field_index("ts"), "ts", ts)
    return t.to_pylist()


def read_month(files: Iterable[Path], patient_ids: pa.Array | None) -> list[dict]:
    """Rows of one month directory (optionally only some patients), in file order."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    rows: list[dict] = []
    for f in files:
        t = pq.read_table(str(f), columns=EVENT_COLUMNS)
        if patient_ids is not None:
            t = t.filter(pc.is_in(t["patient_id"], value_set=patient_ids))
        if t.num_rows:
            rows.extend(_to_rows(t))
    return rows


def iter_events(events_dir: str | Path, phase: str, patient_ids: Iterable[str] | None = None,
                months: tuple[str | None, str | None] = (None, None)) -> Iterator[tuple[str, list[dict]]]:
    """Yield ``(ym, rows)`` per month in time order; rows sorted by ``ts, patient_id, event_id``.

    ``months=(first, last)`` limits the months (inclusive, ``"YYYY-MM"``).
    """
    import pyarrow as pa

    ids = None if patient_ids is None else pa.array(sorted(set(patient_ids)), pa.string())
    lo, hi = months
    for ym, files in month_files(events_dir, phase):
        if (lo and ym < lo) or (hi and ym > hi):
            continue
        yield ym, read_month(files, ids)


def iter_bursts(rows: list[dict]) -> Iterator[tuple[int, str, list[dict]]]:
    """Group sorted rows into bursts ``(ts, patient_id, events)``: same patient, same second."""
    cur_key = None
    cur: list[dict] = []
    for r in rows:
        k = (r["ts"], r["patient_id"])
        if k != cur_key:
            if cur:
                yield cur_key[0], cur_key[1], cur
            cur_key, cur = k, []
        cur.append(r)
    if cur:
        yield cur_key[0], cur_key[1], cur


def write_events_dataset(root: str | Path, patients: list[dict], events: list[dict],
                         cutoff: str = "2016-11-01T00:00:00Z") -> None:
    """Write patients and events in the producer's layout (for tests and small experiments).

    ``events`` use ISO or epoch ``ts``; they are sorted and split into
    ``phase=history`` (before ``cutoff``) and ``phase=replay`` month files.
    """
    from datetime import datetime, timezone

    import pyarrow as pa
    import pyarrow.parquet as pq

    from ctm.state import to_epoch

    root = Path(root)
    (root / "patients").mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(sorted(patients, key=lambda r: r["patient_id"])),
                   str(root / "patients" / "part-00000.parquet"))
    cut = to_epoch(cutoff)
    rows = []
    for e in events:
        r = {k: e.get(k) for k in EVENT_COLUMNS}
        r["ts"] = to_epoch(e["ts"])
        rows.append(r)
    rows.sort(key=lambda r: (r["ts"], r["patient_id"], r["event_id"]))
    groups: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for r in rows:
        dt = datetime.fromtimestamp(r["ts"], tz=timezone.utc)
        phase = "history" if r["ts"] < cut else "replay"
        groups[(phase, f"{dt.year:04d}-{dt.month:02d}")].append(r)
    schema = pa.schema([("event_id", pa.string()), ("patient_id", pa.string()),
                        ("ts", pa.timestamp("us", tz="UTC")), ("kind", pa.string()),
                        ("system", pa.string()), ("code", pa.string()), ("display", pa.string()),
                        ("value_num", pa.float64()), ("value_text", pa.string()), ("unit", pa.string()),
                        ("encounter_id", pa.string())])
    for (phase, ym), rs in groups.items():
        d = root / "events" / f"phase={phase}" / f"ym={ym}"
        d.mkdir(parents=True, exist_ok=True)
        cols = {k: [r[k] for r in rs] for k in EVENT_COLUMNS}
        cols["ts"] = [datetime.fromtimestamp(r["ts"], tz=timezone.utc) for r in rs]
        pq.write_table(pa.Table.from_pydict(cols, schema=schema), str(d / "part-00000.parquet"))
