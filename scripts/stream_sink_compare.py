"""Compare the stored results of two stream runs table by table (e.g. the parallel sink against the driver sink).

    .venv\\Scripts\\python scripts\\stream_sink_compare.py --a stream_p1000 --b stream_p1000d

For every table: row count and an MD5 over all rows (ordered by the key) of every column except the ones that
are allowed to differ between two runs: write times (``updated_at``, ``created_at``, ...). ``pair_status`` and
``judge_latest`` also get one MD5 per column, so a difference points at the column. Prints JSON; exit 1 if
anything differs.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

TABLES = {  # table -> key order
    "pair_status": "patient_id, nct_id",
    "judge_latest": "patient_id, criterion_id",
    "status_changes": "batch_id, patient_id, src, seq",
    "judge_requests": "batch_id, patient_id, src, seq",
    "judge_answers": "batch_id, patient_id, src, seq",
    "judge_tasks": "criterion_id, facts_hash",
}
SKIP = {"updated_at", "created_at", "merged_at", "answered_at", "claimed_at", "sent_at"}
PER_COLUMN = ("pair_status", "judge_latest")


def columns(conn, schema: str, table: str) -> list[str]:
    rows = conn.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = %s "
                        "AND table_name = %s ORDER BY ordinal_position", (schema, table)).fetchall()
    return [r[0] for r in rows if r[0] not in SKIP]


def digest(conn, schema: str, table: str, cols: list[str], order: str) -> tuple[int, str]:
    expr = "(" + ", ".join(cols) + ")"
    r = conn.execute(f"SELECT count(*), md5(coalesce(string_agg(md5({expr}::text), '' ORDER BY {order}), '')) "
                     f"FROM {schema}.{table}").fetchone()
    return int(r[0]), r[1]


def main(argv=None) -> int:
    import psycopg

    from ctm.stream.config import pg_dsn

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--a", required=True)
    ap.add_argument("--b", required=True)
    ap.add_argument("--tables", nargs="*", default=list(TABLES))
    a = ap.parse_args(argv)
    out: dict = {"a": a.a, "b": a.b, "tables": {}}
    same = True
    with psycopg.connect(pg_dsn()) as conn:
        for t in a.tables:
            ca, cb = columns(conn, a.a, t), columns(conn, a.b, t)
            if ca != cb:
                out["tables"][t] = {"identical": False, "columns_a": ca, "columns_b": cb}
                same = False
                continue
            na, ha = digest(conn, a.a, t, ca, TABLES[t])
            nb, hb = digest(conn, a.b, t, cb, TABLES[t])
            rec = {"rows": [na, nb], "identical": na == nb and ha == hb, "md5": ha, "columns": len(ca)}
            if t in PER_COLUMN:
                diff = [c for c in ca if digest(conn, a.a, t, [c, *TABLES[t].split(", ")], TABLES[t])
                        != digest(conn, a.b, t, [c, *TABLES[t].split(", ")], TABLES[t])]
                rec["columns_different"] = diff
            out["tables"][t] = rec
            same &= rec["identical"]
    out["identical"] = same
    print(json.dumps(out, indent=1))
    return 0 if same else 1


if __name__ == "__main__":
    raise SystemExit(main())
