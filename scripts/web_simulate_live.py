"""Re-play a finished run into a scratch schema, batch by batch, to test the live dashboard
without Spark or Kafka (a UI test tool, not part of the pipeline).

    .venv\\Scripts\\python scripts\\web_simulate_live.py                    # web_dev -> web_live, 1.5 s per batch
    .venv\\Scripts\\python jobs\\12_serve.py --schema web_live --port 8894   # in another window

For every micro-batch of the source run, in order, it appends that batch's ``status_changes``,
``judge_requests`` and ``batch_metrics`` rows (wall-clock times set to now) and moves
``pair_status`` forward from the change rows. Limitation: intermediate ``pair_status`` rows only
carry status and items left (no criteria lists); after the last batch the final source rows are
copied, so the end state equals the source. Writes only the destination schema (``web_*``).
"""

from __future__ import annotations

import argparse
import sys
import time

from ctm.api.settings import check_schema, load_env, pg_dsn

TABLES = ("trials", "criteria", "patients", "pair_status", "status_changes", "judge_requests", "batch_metrics")


def main(argv=None) -> int:
    import psycopg

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--src", default="web_dev")
    ap.add_argument("--dst", required=True, help="a scratch web_* schema (dropped and rebuilt); not run so far")
    ap.add_argument("--seconds-per-batch", type=float, default=1.5)
    ap.add_argument("--max-batches", type=int, default=0, help="stop after N batches (0 = all)")
    a = ap.parse_args(argv)
    src, dst = check_schema(a.src), check_schema(a.dst)
    if not dst.startswith("web_") or dst == src:
        raise SystemExit("destination must be a web_* schema different from the source")
    load_env()
    with psycopg.connect(pg_dsn(), autocommit=True) as c:
        c.execute(f"DROP SCHEMA IF EXISTS {dst} CASCADE")
        c.execute(f"CREATE SCHEMA {dst}")
        for t in TABLES:
            c.execute(f"CREATE TABLE {dst}.{t} (LIKE {src}.{t} INCLUDING DEFAULTS)")
        for t in ("trials", "criteria", "patients"):
            c.execute(f"INSERT INTO {dst}.{t} SELECT * FROM {src}.{t}")
        c.execute(f"CREATE UNIQUE INDEX ON {dst}.pair_status (patient_id, nct_id)")
        c.execute(f"CREATE INDEX ON {dst}.status_changes (batch_id, patient_id, src, seq)")
        c.execute(f"CREATE INDEX ON {dst}.status_changes (patient_id, ts)")
        c.execute(f"CREATE INDEX ON {dst}.status_changes (nct_id, ts)")
        c.execute(f"CREATE INDEX ON {dst}.judge_requests (patient_id, ts)")
        batches = [r[0] for r in c.execute(f"SELECT batch_id FROM {src}.batch_metrics ORDER BY batch_id")]
        if a.max_batches:
            batches = batches[: a.max_batches]
        print(f"[simulate] {src} -> {dst}: {len(batches)} batches, {a.seconds_per_batch} s each", flush=True)
        for b in batches:
            t0 = time.perf_counter()
            with c.transaction():
                c.execute(f"INSERT INTO {dst}.status_changes SELECT * FROM {src}.status_changes WHERE batch_id = %s", (b,))
                c.execute(f"INSERT INTO {dst}.judge_requests SELECT * FROM {src}.judge_requests WHERE batch_id = %s", (b,))
                c.execute(
                    f"INSERT INTO {dst}.pair_status (patient_id, nct_id, cohort, status, blocking, pending, failed, "
                    f"tracked, deceased, breakdown, failed_criteria, pending_criteria, sim_ts, last_change_ts, batch_id) "
                    f"SELECT DISTINCT ON (patient_id, nct_id) patient_id, nct_id, cohort, to_status, to_blocking, "
                    f"CASE WHEN to_status = 'ineligible' THEN 0 ELSE to_blocking END, "
                    f"CASE WHEN to_status = 'ineligible' THEN 1 ELSE 0 END, true, false, '{{}}'::jsonb, "
                    f"'[]'::jsonb, '[]'::jsonb, ts, ts, batch_id FROM {src}.status_changes WHERE batch_id = %s "
                    f"ORDER BY patient_id, nct_id, ts DESC, seq DESC "
                    f"ON CONFLICT (patient_id, nct_id) DO UPDATE SET status = EXCLUDED.status, "
                    f"blocking = EXCLUDED.blocking, pending = EXCLUDED.pending, failed = EXCLUDED.failed, "
                    f"sim_ts = EXCLUDED.sim_ts, last_change_ts = EXCLUDED.last_change_ts, batch_id = EXCLUDED.batch_id",
                    (b,))
                span = c.execute(f"SELECT committed_at - started_at FROM {src}.batch_metrics WHERE batch_id = %s",
                                 (b,)).fetchone()[0]
                c.execute(f"INSERT INTO {dst}.batch_metrics SELECT * FROM {src}.batch_metrics WHERE batch_id = %s", (b,))
                c.execute(f"UPDATE {dst}.batch_metrics SET committed_at = now(), "
                          f"started_at = now() - coalesce(%s, interval '1 second') WHERE batch_id = %s", (span, b))
            print(f"  batch {b}", flush=True)
            time.sleep(max(0.0, a.seconds_per_batch - (time.perf_counter() - t0)))
        with c.transaction():
            c.execute(f"DELETE FROM {dst}.pair_status")
            c.execute(f"INSERT INTO {dst}.pair_status SELECT * FROM {src}.pair_status")
    print("[simulate] done; final pair_status copied from the source", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
