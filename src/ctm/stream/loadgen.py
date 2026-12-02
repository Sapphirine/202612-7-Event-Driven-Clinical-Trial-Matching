"""Load-test populations for the throughput experiment (Experiment 5): cloned patients.

LOAD TEST DATA ONLY. A cloned population repeats every patient of the main
population ``copies`` times under new ids; its events are the same events with
the same timestamps. It exists only to put more patients (more state, more keys
per micro-batch) through the stream. It is never used for any matching result.

Ids: copy 0 keeps the original ids; copy ``k >= 1`` prefixes ``x<k>-`` to the
``patient_id`` and to every ``event_id``. A prefix (not a suffix) keeps the
order of one patient's events under the ``(ts, event_id)`` sort that the stream
and the offline replay use.

Layout written (same as ``data/processed/events``, so every reader works on it)::

    <out>/events/phase=<phase>/ym=<YYYY-MM>/part-00000.parquet   (one file per month, sorted by ts, patient_id, event_id)
    <out>/patients/part-00000.parquet
    <out>/patients_x<k>.txt                                      (ids of the first k copies, k = 1, 2, 4, ...)
    <out>/LOAD_TEST_ONLY.json                                    (what this is, counts, sizes)

Months are processed one at a time (read, clone, sort, write), so memory is
bounded by the largest month times ``copies``, never by the population.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

LABEL = ("LOAD TEST DATA ONLY: cloned copies of the main population's patients and events under new ids, "
         "for the throughput experiment. Never used for any matching result.")
SORT_KEYS = [("ts", "ascending"), ("patient_id", "ascending"), ("event_id", "ascending")]


def clone_prefix(k: int) -> str:
    return "" if k == 0 else f"x{k}-"


def clone_id(pid: str, k: int) -> str:
    return clone_prefix(k) + pid


def _prefixed(col: pa.ChunkedArray | pa.Array, prefix: str):
    if not prefix:
        return col
    return pc.binary_join_element_wise(pa.scalar(prefix, pa.string()), col.cast(pa.string()), "")


def clone_table(t: pa.Table, copies: int, columns: tuple[str, ...] = ("patient_id", "event_id"),
                sort: bool = True) -> pa.Table:
    """``copies`` copies of ``t`` (copy 0 unchanged), id columns prefixed; sorted by ts/patient/event if asked."""
    if copies < 1:
        raise ValueError("copies must be >= 1")
    parts = []
    for k in range(copies):
        c = t
        for name in columns:
            if name in c.column_names:
                i = c.schema.get_field_index(name)
                field = c.schema.field(i)
                c = c.set_column(i, field, _prefixed(c.column(i), clone_prefix(k)).cast(field.type))
        parts.append(c)
    out = pa.concat_tables(parts)
    if sort:
        out = out.sort_by(SORT_KEYS)
    return out


def month_dirs(events_dir: Path, phase: str) -> list[Path]:
    root = Path(events_dir) / f"phase={phase}"
    return sorted(p for p in root.iterdir() if p.is_dir() and p.name.startswith("ym=")) if root.is_dir() else []


def build_clones(events_dir: str | Path, patients_dir: str | Path, out: str | Path, copies: int,
                 replay_last_month: str | None = None, subsets: tuple[int, ...] = (1, 2, 4),
                 log=print) -> dict:
    """Write the cloned population (see the module docstring). ``replay_last_month``: last replay month kept
    (``YYYY-MM``, inclusive; None = all); the whole history phase is always kept (the initial state needs it)."""
    t0 = time.time()
    out = Path(out)
    (out / "patients").mkdir(parents=True, exist_ok=True)
    pats = pq.read_table(str(patients_dir))
    cp = clone_table(pats, copies, columns=("patient_id",), sort=False).sort_by([("patient_id", "ascending")])
    pq.write_table(cp, str(out / "patients" / "part-00000.parquet"))
    ids = pats.column("patient_id").to_pylist()
    for k in subsets:
        if k <= copies:
            (out / f"patients_x{k}.txt").write_text(
                "\n".join(clone_id(p, j) for j in range(k) for p in ids) + "\n", encoding="utf-8")
    counts = {"history": 0, "replay": 0}
    months = {"history": 0, "replay": 0}
    biggest = 0
    for phase in ("history", "replay"):
        for d in month_dirs(Path(events_dir), phase):
            ym = d.name[3:]
            if phase == "replay" and replay_last_month and ym > replay_last_month:
                break
            files = sorted(d.glob("*.parquet"))
            if not files:
                continue
            t = pa.concat_tables([pq.read_table(str(f)) for f in files])
            c = clone_table(t, copies)
            biggest = max(biggest, c.num_rows)
            od = out / "events" / f"phase={phase}" / f"ym={ym}"
            od.mkdir(parents=True, exist_ok=True)
            pq.write_table(c, str(od / "part-00000.parquet"))
            counts[phase] += c.num_rows
            months[phase] += 1
        log(f"[clones] {phase}: {months[phase]} months, {counts[phase]:,} rows")
    size = sum(f.stat().st_size for f in out.rglob("*.parquet"))
    info = {"label": LABEL, "copies": copies, "patients_original": len(ids), "patients": len(ids) * copies,
            "subsets": {f"x{k}": len(ids) * k for k in subsets if k <= copies},
            "rows": counts, "months": months, "replay_last_month": replay_last_month,
            "largest_month_rows": biggest, "parquet_bytes": size, "wall_s": round(time.time() - t0, 1),
            "id_rule": "copy 0 keeps the original ids; copy k >= 1 prefixes 'x<k>-' to patient_id and event_id"}
    (out / "LOAD_TEST_ONLY.json").write_text(json.dumps(info, indent=1), encoding="utf-8")
    return info


__all__ = ["LABEL", "build_clones", "clone_id", "clone_prefix", "clone_table"]
