"""Load patient events from the event Parquet into PostgreSQL for the patient page.

    .venv\\Scripts\\python scripts\\web_load_events.py                     # patients of schema web_dev
    .venv\\Scripts\\python scripts\\web_load_events.py --patients-from stream_demo
    .venv\\Scripts\\python scripts\\web_load_events.py --all               # all 22,901 patients (26.6M rows)

Why a table: the Parquet files are partitioned by month and sorted by time, so one patient's
events are spread over all 241 month files; reading them per request scans ~1.4 GB. A table
indexed on (patient_id, ts) answers one patient in milliseconds.

Writes only ``<dst>.events`` (dst must start with ``web_``): built under a temporary name,
indexed, then swapped in, so the running API keeps working while it loads.
"""

from __future__ import annotations

import argparse
import io
import sys
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from ctm.api.settings import DATA, check_schema, load_env, pg_dsn
from ctm.replay.source import EVENT_COLUMNS, month_files

DDL = """CREATE TABLE {t} (
    event_id     text,
    patient_id   text NOT NULL,
    ts           timestamptz NOT NULL,
    kind         text,
    system       text,
    code         text,
    display      text,
    value_num    double precision,
    value_text   text,
    unit         text,
    encounter_id text,
    phase        text
)"""


def load(conn, dst: str, patient_ids: list[str] | None, events_dir: Path, log=print) -> dict:
    check_schema(dst)
    if not dst.startswith("web_"):
        raise SystemExit(f"destination schema must start with 'web_' (got {dst!r})")
    ids = None if patient_ids is None else pa.array(sorted(set(patient_ids)), pa.string())
    tmp = f"{dst}.events_load"
    conn.execute(f"CREATE SCHEMA IF NOT EXISTS {dst}")
    conn.execute(f"DROP TABLE IF EXISTS {tmp}")
    conn.execute(DDL.format(t=tmp))
    total, t0 = 0, time.perf_counter()
    cols = EVENT_COLUMNS
    for phase in ("history", "replay"):
        for ym, files in month_files(events_dir, phase):
            for f in files:
                t = pq.read_table(str(f), columns=cols)
                if ids is not None:
                    t = t.filter(pc.is_in(t["patient_id"], value_set=ids))
                if not t.num_rows:
                    continue
                t = t.append_column("phase", pa.array([phase] * t.num_rows, pa.string()))
                t = t.set_column(t.schema.get_field_index("ts"), "ts",
                                 pc.strftime(t["ts"], format="%Y-%m-%dT%H:%M:%SZ"))
                buf = io.BytesIO()
                pacsv.write_csv(t, buf, pacsv.WriteOptions(include_header=False))
                with conn.cursor().copy(f"COPY {tmp} FROM STDIN (FORMAT csv)") as cp:
                    cp.write(buf.getvalue())
                total += t.num_rows
            if ym.endswith("-12") or ym.endswith("-06"):
                log(f"  {phase} {ym}: {total:,} rows, {time.perf_counter() - t0:.0f} s")
    log(f"  indexing {total:,} rows ...")
    conn.execute(f"CREATE INDEX ON {tmp} (patient_id, ts)")
    conn.execute(f"CREATE INDEX ON {tmp} (event_id)")
    with conn.transaction():
        conn.execute(f"DROP TABLE IF EXISTS {dst}.events")
        conn.execute(f"ALTER TABLE {tmp} RENAME TO events")
    conn.execute(f"ANALYZE {dst}.events")
    return {"rows": total, "seconds": round(time.perf_counter() - t0, 1)}


def main(argv=None) -> int:
    import psycopg

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dst", default="web_dev", help="schema that gets the events table")
    ap.add_argument("--patients-from", default=None,
                    help="schema whose `patients` table lists the patients to load (default: --dst)")
    ap.add_argument("--all", action="store_true", help="load every patient")
    ap.add_argument("--events-dir", default=str(DATA / "events"))
    a = ap.parse_args(argv)
    load_env()
    with psycopg.connect(pg_dsn(), autocommit=True) as conn:
        ids = None
        if not a.all:
            src = check_schema(a.patients_from or a.dst)
            ids = [r[0] for r in conn.execute(f"SELECT patient_id FROM {src}.patients").fetchall()]
            print(f"[web_load_events] {len(ids):,} patients from {src}.patients")
        info = load(conn, a.dst, ids, Path(a.events_dir))
    print(f"[web_load_events] {a.dst}.events: {info['rows']:,} rows in {info['seconds']} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
