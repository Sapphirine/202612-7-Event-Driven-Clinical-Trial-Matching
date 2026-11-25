"""Copy the streaming result tables into a private schema for web development.

    .venv\\Scripts\\python scripts\\web_snapshot.py                       # stream -> web_dev
    .venv\\Scripts\\python scripts\\web_snapshot.py --src stream_demo --dst web_demo

Every table of the source schema is copied with ``CREATE TABLE ... AS TABLE`` inside one
REPEATABLE READ transaction (a consistent snapshot even while the stream is writing), then
the indexes the web API uses are added. Columns or tables the stream adds later are copied
too. The destination must start with ``web_`` (this script never writes anywhere else);
tables in it with the same names are replaced, the ``events`` table is left alone.
"""

from __future__ import annotations

import argparse
import sys
import time

from ctm.api.settings import check_schema, load_env, pg_dsn

# Indexes the API relies on (the stream's own schema has the first ones as well).
INDEXES = [
    ("pair_status", "pair_status_pk", "UNIQUE (patient_id, nct_id)"),
    ("pair_status", "pair_status_trial", "(nct_id, status)"),
    ("status_changes", "status_changes_pk", "(batch_id, patient_id, src, seq)"),
    ("status_changes", "status_changes_patient", "(patient_id, ts)"),
    ("status_changes", "status_changes_trial", "(nct_id, ts)"),
    ("status_changes", "status_changes_ts", "(ts)"),
    ("judge_requests", "judge_requests_pk", "(batch_id, patient_id, src, seq)"),
    ("judge_requests", "judge_requests_pair", "(patient_id, nct_id)"),
    ("judge_requests", "judge_requests_criterion", "(criterion_id)"),
    ("judge_requests", "judge_requests_pc", "(patient_id, criterion_id)"),
    ("judge_answers", "judge_answers_patient", "(patient_id, criterion_id)"),
    ("judge_answers", "judge_answers_batch", "(batch_id)"),
    ("batch_metrics", "batch_metrics_pk", "UNIQUE (batch_id)"),
    ("criteria", "criteria_pk", "UNIQUE (criterion_id)"),
    ("criteria", "criteria_nct", "(nct_id)"),
    ("trials", "trials_pk", "UNIQUE (nct_id)"),
    ("patients", "patients_pk", "UNIQUE (patient_id)"),
]


def snapshot(conn, src: str, dst: str) -> dict:
    check_schema(src)
    check_schema(dst)
    if not dst.startswith("web_"):
        raise SystemExit(f"destination schema must start with 'web_' (got {dst!r})")
    out = {}
    with conn.transaction():
        cur = conn.cursor()
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = %s "
                    "AND table_type = 'BASE TABLE' ORDER BY 1", (src,))
        tables = [r[0] for r in cur.fetchall()]
        if not tables:
            raise SystemExit(f"schema {src!r} has no tables")
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {dst}")
        for t in tables:
            if t == "events":
                continue
            cur.execute(f'DROP TABLE IF EXISTS {dst}."{t}"')
            cur.execute(f'CREATE TABLE {dst}."{t}" AS TABLE {src}."{t}"')
            cur.execute(f'SELECT count(*) FROM {dst}."{t}"')
            out[t] = cur.fetchone()[0]
        for t, name, cols in INDEXES:
            if t in out:
                uniq = cols.startswith("UNIQUE")
                cols = cols.replace("UNIQUE ", "")
                cur.execute(f"CREATE {'UNIQUE ' if uniq else ''}INDEX IF NOT EXISTS {name} ON {dst}.{t} {cols}")
        note = f"snapshot of schema {src} taken {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}"
        cur.execute(f"COMMENT ON SCHEMA {dst} IS '{note}'")
    for t in out:
        conn.execute(f'ANALYZE {dst}."{t}"')
    return out


def main(argv=None) -> int:
    import psycopg

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--src", default="stream")
    ap.add_argument("--dst", default="web_dev")
    a = ap.parse_args(argv)
    load_env()
    t0 = time.perf_counter()
    with psycopg.connect(pg_dsn(), autocommit=True) as conn:
        counts = snapshot(conn, a.src, a.dst)
    for t, n in counts.items():
        print(f"  {a.dst}.{t}: {n:,} rows")
    print(f"[web_snapshot] {a.src} -> {a.dst} in {time.perf_counter() - t0:.1f} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
