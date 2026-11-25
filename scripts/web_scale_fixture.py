"""Fill schema web_dev with a 22,901-patient-sized fixture to time the API at full scale.

    .venv\\Scripts\\python scripts\\web_scale_fixture.py          # replaces the stream tables in web_dev
    .venv\\Scripts\\python scripts\\web_bench.py                  # time it
    .venv\\Scripts\\python scripts\\web_snapshot.py               # put the 1,000-patient snapshot back

Built from the offline replay of all patients (``replay/R4_pilot_v2_now_untrack_cascade/
status_changes.parquet``, 687,859 changes; the stream reproduces it exactly):

* ``status_changes``: the real rows; micro-batches = 38-simulated-day slices (like 200k-event batches);
* ``pair_status``: the final state of each pair; the criteria lists are copied from a
  1,000-patient row of the same trial and status (realistic JSON sizes, not real content);
* ``judge_requests``: the 1,000-patient rows repeated 23 times over other patients (~3.65M rows);
* ``batch_metrics``: one synthetic row per slice; ``patients``: all 22,901.

Run it right after ``web_snapshot.py`` (it reads the 1,000-patient tables as templates).
The ``events`` table is left alone. Only schema web_dev is written.
"""

from __future__ import annotations

import io
import sys
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from ctm.api.settings import DATA, load_env, pg_dsn

S = "web_dev"
SLICE_S = 38 * 86400
START = 1477958400  # 2016-11-01T00:00:00Z


def copy_table(conn, table: str, t: pa.Table) -> None:
    buf = io.BytesIO()
    pacsv.write_csv(t, buf, pacsv.WriteOptions(include_header=False))
    cols = ", ".join(t.column_names)
    with conn.cursor().copy(f"COPY {S}.{table} ({cols}) FROM STDIN (FORMAT csv)") as cp:
        cp.write(buf.getvalue())


def main() -> int:
    import psycopg

    load_env()
    t0 = time.perf_counter()
    sc = pq.read_table(str(DATA / "replay/R4_pilot_v2_now_untrack_cascade/status_changes.parquet"))
    ts = sc["ts"].to_numpy()
    init = pc.equal(sc["trigger"], "initial_load").to_numpy(zero_copy_only=False)
    batch = [(-1 if i else int((x - START) // SLICE_S)) for x, i in zip(ts, init)]
    seq = list(range(sc.num_rows))
    out = pa.table({
        "batch_id": pa.array(batch, pa.int64()), "patient_id": sc["patient_id"],
        "src": pa.array(["b" if i else "i" for i in init]), "seq": pa.array(seq, pa.int32()),
        "cohort": sc["cohort"], "nct_id": sc["nct_id"], "ts": sc["ts_iso"],
        "from_status": sc["from_status"], "to_status": sc["to_status"], "from_blocking": sc["from_blocking"],
        "to_blocking": sc["to_blocking"], "to_confirm": sc["to_confirm"], "trigger": sc["trigger"],
        "criteria": sc["criteria"], "event_id": sc["event_id"], "event_kind": sc["event_kind"],
        "event_code": sc["event_code"]})
    pts = pq.read_table(str(DATA / "patients"), columns=["patient_id", "cohort", "sex", "birth_date", "death_date"])

    with psycopg.connect(pg_dsn(), autocommit=True) as c:
        tpl = c.execute(f"SELECT count(*) FROM {S}.patients").fetchone()[0]
        if tpl > 5000:
            raise SystemExit("web_dev already holds a large fixture; run scripts/web_snapshot.py first")
        with c.transaction():
            c.execute(f"CREATE TABLE {S}.tpl_pairs AS SELECT DISTINCT ON (nct_id, status) nct_id, status, breakdown, "
                      f"failed_criteria, pending_criteria FROM {S}.pair_status ORDER BY nct_id, status, pending DESC")
            c.execute(f"CREATE TABLE {S}.tpl_judge AS TABLE {S}.judge_requests")
            c.execute(f"CREATE TABLE {S}.tpl_patients AS SELECT patient_id, row_number() OVER (ORDER BY patient_id) - 1 "
                      f"AS i FROM {S}.patients")
            c.execute(f"TRUNCATE {S}.status_changes, {S}.pair_status, {S}.judge_requests, {S}.batch_metrics, {S}.patients")
        copy_table(c, "patients", pts)
        copy_table(c, "status_changes", out)
        print(f"  status_changes {out.num_rows:,}  ({time.perf_counter() - t0:.0f} s)", flush=True)
        c.execute(
            f"INSERT INTO {S}.pair_status (patient_id, nct_id, cohort, status, blocking, failed, pending, to_confirm, "
            f"opaque_pending, deceased, tracked, breakdown, failed_criteria, pending_criteria, sim_ts, last_change_ts, "
            f"batch_id, updated_at) "
            f"SELECT l.patient_id, l.nct_id, l.cohort, l.to_status, l.to_blocking, "
            f"CASE WHEN l.to_status = 'ineligible' THEN 1 ELSE 0 END, "
            f"CASE WHEN l.to_status = 'ineligible' THEN l.to_blocking - 1 ELSE l.to_blocking END, l.to_confirm, 0, "
            f"p.death_date IS NOT NULL AND l.to_status = 'ineligible' AND l.trigger = 'event' AND l.event_kind = 'death', "
            f"true, coalesce(t.breakdown, '{{}}'), coalesce(t.failed_criteria, '[]'), coalesce(t.pending_criteria, '[]'), "
            f"l.ts, l.ts, l.batch_id, now() "
            f"FROM (SELECT DISTINCT ON (patient_id, nct_id) * FROM {S}.status_changes "
            f"ORDER BY patient_id, nct_id, ts DESC, seq DESC) l "
            f"LEFT JOIN {S}.patients p USING (patient_id) "
            f"LEFT JOIN {S}.tpl_pairs t ON t.nct_id = l.nct_id AND t.status = l.to_status")
        n_pairs = c.execute(f"SELECT count(*) FROM {S}.pair_status").fetchone()[0]
        print(f"  pair_status {n_pairs:,}  ({time.perf_counter() - t0:.0f} s)", flush=True)
        c.execute(
            f"INSERT INTO {S}.judge_requests (batch_id, patient_id, src, seq, nct_id, criterion_id, ts, trigger, facts_hash) "
            f"SELECT j.batch_id, f.patient_id, j.src, j.seq, j.nct_id, j.criterion_id, j.ts, j.trigger, j.facts_hash "
            f"FROM {S}.tpl_judge j JOIN {S}.tpl_patients tp ON tp.patient_id = j.patient_id "
            f"CROSS JOIN generate_series(0, 22) k "
            f"JOIN (SELECT patient_id, row_number() OVER (ORDER BY patient_id) - 1 AS i FROM {S}.patients) f "
            f"ON f.i = (tp.i * 23 + k) % 22901")
        n_j = c.execute(f"SELECT count(*) FROM {S}.judge_requests").fetchone()[0]
        print(f"  judge_requests {n_j:,}  ({time.perf_counter() - t0:.0f} s)", flush=True)
        c.execute(
            f"INSERT INTO {S}.batch_metrics (batch_id, query_name, started_at, committed_at, input_rows, events_applied, "
            f"judge_requests, status_changes, sim_ts_max, batch_ms, latency_p50_ms, latency_p95_ms, latency_max_ms) "
            f"SELECT b, 'scale_fixture', now() - (100 - b) * interval '7 seconds', "
            f"now() - (100 - b) * interval '7 seconds' + interval '6600 ms', CASE WHEN b < 0 THEN NULL ELSE 200000 END, "
            f"CASE WHEN b < 0 THEN 0 ELSE 199900 END, 38000, n, mx, 6600, 1800, 2900, 3900 "
            f"FROM (SELECT batch_id b, count(*) n, max(ts) mx FROM {S}.status_changes GROUP BY 1) x")
        c.execute(f"DROP TABLE {S}.tpl_pairs, {S}.tpl_judge, {S}.tpl_patients")
        for t in ("status_changes", "pair_status", "judge_requests", "batch_metrics", "patients"):
            c.execute(f"ANALYZE {S}.{t}")
    print(f"[web_scale_fixture] done in {time.perf_counter() - t0:.0f} s; restore with scripts/web_snapshot.py")
    return 0


if __name__ == "__main__":
    sys.exit(main())
