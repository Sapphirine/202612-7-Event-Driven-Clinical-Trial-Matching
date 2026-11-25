"""Create (or reset) the streaming tables in PostgreSQL.

    python -m ctm.store.apply                    # create schema "stream" and its tables (idempotent)
    python -m ctm.store.apply --schema stream_perf
    python -m ctm.store.apply --reset            # drop the schema with everything in it, then create

Connection: ``PG_HOST`` / ``PG_PORT`` / ``POSTGRES_*`` (defaults: 127.0.0.1:5434 on the host,
postgres:5432 in a container).
"""

from __future__ import annotations

import argparse
import re
from pathlib import Path

SCHEMA_FILE = Path(__file__).with_name("schema.sql")
SCHEMA_VERSION = 1
_NAME = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


def check_name(schema: str) -> str:
    if not _NAME.match(schema):
        raise ValueError(f"bad schema name {schema!r}")
    return schema


def statements(sql: str) -> list[str]:
    """Split the schema file into statements (no semicolons inside statements in this file)."""
    lines = [ln for ln in sql.splitlines() if not ln.strip().startswith("--")]
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip()]


def apply(conn, schema: str = "stream", reset: bool = False) -> int:
    """Create the schema and tables; returns the number of statements run."""
    check_name(schema)
    with conn.cursor() as cur:
        if reset:
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        cur.execute(f"SET search_path TO {schema}")
        stmts = statements(SCHEMA_FILE.read_text(encoding="utf-8-sig"))
        for s in stmts:
            cur.execute(s)
        cur.execute("INSERT INTO schema_version (version) VALUES (%s) ON CONFLICT DO NOTHING", (SCHEMA_VERSION,))
    conn.commit()
    return len(stmts)


def main(argv=None) -> int:
    import psycopg

    from ctm.stream.config import pg_dsn

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--schema", default="stream")
    ap.add_argument("--reset", action="store_true", help="drop the schema first (deletes all its data)")
    a = ap.parse_args(argv)
    with psycopg.connect(pg_dsn()) as conn:
        n = apply(conn, a.schema, a.reset)
    print(f"[store] schema {a.schema}: {n} statements applied{' (after reset)' if a.reset else ''}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
