"""Compare what the streaming job wrote to PostgreSQL with an offline replay run (jobs/06).

    .venv\\Scripts\\python scripts\\run_capped.py --max-gb 8 -- .venv\\Scripts\\python scripts\\stream_compare.py \\
        --schema stream --reference data\\processed\\replay\\R4_pilot_v2_1000p_stream_ref \\
        --out data\\processed\\stream\\acceptance\\compare.json

Checks (see ``ctm.stream.compare``): the multiset of status changes, the final
status of every pair, the counters (evaluations by status, judge calls, timer
evaluations, engine totals), and the candidate picture of ``pair_status``
against the offline ``eligibility`` numbers. Exit code 0 only if all identical.

Memory: by default the patients are compared in chunks of at most ``--chunk-rows`` rows: for each chunk the offline rows
are read from the Parquet file with a filter on the patient ids (never the whole table), and the stream rows with
``WHERE patient_id = ANY(...)`` (index on ``status_changes(patient_id, ts)``, primary key of ``pair_status``).
Every comparison is per patient, so the summed chunk counts are those of one comparison over all rows. The
process also caps itself (``--max-gb``, default 8 or ``CTM_MAX_GB``): past the cap an allocation fails here
instead of exhausting the machine. ``--in-memory`` is the old path (all rows as Python lists at once); it
refuses inputs above ``--in-memory-max-rows`` rows (offline + stream status changes).
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Mapping

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm import memcap  # noqa: E402
from ctm.stream import compare  # noqa: E402
from ctm.stream.config import pg_dsn  # noqa: E402

CANDIDATE = ("possible", "eligible")
CHANGE_COLS = ("patient_id, nct_id, extract(epoch from ts)::bigint AS ts, from_status, to_status, from_blocking, "
               "to_blocking, to_confirm, trigger, criteria, event_id, event_kind, event_code, batch_id")
PAIR_COLS = "patient_id, nct_id, status, blocking, to_confirm, tracked, breakdown"
OFFLINE_COLS = [*compare.CANON, "to_confirm"]
IN_MEMORY_MAX_ROWS = 2_000_000  # 1.5 million rows took 3.7 GB
CHUNK_ROWS = 600_000
SUBSET_NOTE = ("--patients-file: the engine counters of the stream are summed per batch over all patients of the "
               "schema, so they cannot be restricted to the subset and are not compared")


# ---------------------------------------------------------------------------------------------- stream side
def _changes(cur, schema: str, pids: list[str] | None, only_initial: bool = False) -> list[dict]:
    if pids is not None and not pids:
        return []
    where = []
    params: list = []
    if only_initial:
        where.append("batch_id = -1")
    if pids is not None:
        where.append("patient_id = ANY(%s)")
        params.append(pids)
    cur.execute(f"SELECT {CHANGE_COLS} FROM {schema}.status_changes"
                + (" WHERE " + " AND ".join(where) if where else ""), params)
    rows = cur.fetchall()
    for r in rows:
        if r["criteria"] == "":
            r["criteria"] = None
    return rows


def _pairs(cur, schema: str, pids: list[str] | None) -> list[dict]:
    if pids is not None and not pids:
        return []
    cur.execute(f"SELECT {PAIR_COLS} FROM {schema}.pair_status"
                + (" WHERE patient_id = ANY(%s)" if pids is not None else ""), [pids] if pids is not None else [])
    return cur.fetchall()


def read_stream_rows(cur, schema: str, init_schema: str | None, pids: list[str] | None):
    """Status changes and pair_status rows of ``pids`` (None: all) of one schema (+ the initial-state schema)."""
    changes = _changes(cur, schema, pids)
    pairs = _pairs(cur, schema, pids)
    if init_schema:
        changes += _changes(cur, init_schema, pids, only_initial=True)
        have = {(p["patient_id"], p["nct_id"]) for p in pairs}
        pairs += [p for p in _pairs(cur, init_schema, pids) if (p["patient_id"], p["nct_id"]) not in have]
    return changes, pairs


def read_counters_extra(cur, schema: str, init_schema: str | None) -> tuple[Counter, dict]:
    """Summed per-batch counters (one row per batch: small) and run facts."""
    c: Counter = Counter()
    n_batches = 0
    cur.execute(f"SELECT batch_id, counters FROM {schema}.batch_metrics")
    for r in cur.fetchall():
        c.update(r["counters"] or {})
        n_batches += r["batch_id"] >= 0
    if init_schema:
        cur.execute(f"SELECT counters FROM {init_schema}.batch_metrics WHERE batch_id = -1")
        for r in cur.fetchall():
            c.update(r["counters"] or {})
    cur.execute(f"SELECT count(*) AS n, sum(rows_dropped_by_watermark) AS dropped, sum(late_bursts) AS late, "
                f"sum(duplicates) AS dups FROM {schema}.batch_metrics WHERE batch_id >= 0")
    extra = dict(cur.fetchone())
    cur.execute(f"SELECT count(*) AS n FROM {schema}.judge_requests")
    extra["judge_rows"] = cur.fetchone()["n"]
    extra["batches"] = n_batches
    return c, extra


def read_stream(schema: str, init_schema: str | None = None) -> tuple[list[dict], Counter, list[dict], dict]:
    """Everything of one schema in memory (the old path; only for small schemas)."""
    with _connect() as conn:
        cur = conn.cursor()
        changes, pairs = read_stream_rows(cur, schema, init_schema, None)
        c, extra = read_counters_extra(cur, schema, init_schema)
    return changes, c, pairs, extra


def _connect():
    import psycopg
    from psycopg.rows import dict_row

    return psycopg.connect(pg_dsn(), row_factory=dict_row)


def stream_patient_rows(cur, schema: str, init_schema: str | None) -> Counter:
    """Patient -> rows on the stream side (status changes + pair_status rows; one row per patient: small)."""
    out: Counter = Counter()
    for s in [schema] + ([init_schema] if init_schema else []):
        for t in ("status_changes", "pair_status"):
            cur.execute(f"SELECT patient_id, count(*) AS n FROM {s}.{t} GROUP BY 1")
            for r in cur.fetchall():
                out[r["patient_id"]] += r["n"]
    return out


def plan_chunks(weights: Mapping[str, int], max_rows: int) -> list[list[str]]:
    """Patients (sorted) cut into chunks of at most ``max_rows`` rows; a patient above it is a chunk alone."""
    chunks, cur, n = [], [], 0
    for p in sorted(weights):
        w = weights[p]
        if cur and n + w > max_rows:
            chunks.append(cur)
            cur, n = [], 0
        cur.append(p)
        n += w
    if cur:
        chunks.append(cur)
    return chunks


# --------------------------------------------------------------------------------------------- offline side
def offline_patient_rows(path: Path) -> Counter:
    """Patient -> offline status-change rows, from the patient_id column read batch by batch."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    out: Counter = Counter()
    for b in pq.ParquetFile(str(path)).iter_batches(columns=["patient_id"], batch_size=262_144):
        vc = pc.value_counts(b.column(0))
        out.update(dict(zip(vc.field("values").to_pylist(), vc.field("counts").to_pylist())))
    return out


def offline_rows(path: Path, pids: list[str]) -> list[dict]:
    """Offline status changes of ``pids``: the file is scanned batch by batch, only matching rows are kept."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    want = pa.array(pids, type=pa.string())
    parts = []
    for b in pq.ParquetFile(str(path)).iter_batches(columns=OFFLINE_COLS, batch_size=262_144):
        m = pc.is_in(b.column(0), value_set=want)
        if pc.any(m).as_py():
            parts.append(b.filter(m))
    if not parts:
        return []
    return pa.Table.from_batches(parts).to_pylist()


# ------------------------------------------------------------------------------------------ candidate picture
def candidate_picture(pairs: list[dict]) -> dict:
    """The offline ``eligibility`` view (final_status, candidates_by_items_left, ...) from pair_status."""
    live = [p for p in pairs if p["tracked"]]
    st = Counter(p["status"] for p in live)
    items_left = Counter()
    by_kind = Counter()
    having = Counter()
    one_item = Counter()
    only_human_data = 0
    one_away = Counter()
    to_confirm_sum = 0
    for p in live:
        if p["blocking"] == 1:
            one_away[p["status"]] += 1
        if p["status"] not in CANDIDATE:
            continue
        to_confirm_sum += p["to_confirm"] or 0
        b = p["breakdown"] or {}
        n = sum(b.values())
        items_left["3+" if n >= 3 else str(n)] += 1
        for k, v in b.items():
            by_kind[k] += v
            having[k] += 1
        if n and set(b) <= {"human", "data_missing", "unclear_polarity"}:
            only_human_data += 1
        if n == 1:
            one_item[next(iter(b))] += 1
    return {"final_status": {s: st.get(s, 0) for s in ("eligible", "possible", "ineligible")},
            "one_away_by_status": {s: one_away.get(s, 0) for s in ("possible", "ineligible")},
            "candidates": st.get("eligible", 0) + st.get("possible", 0),
            "candidates_by_items_left": {k: items_left.get(k, 0) for k in ("0", "1", "2", "3+")},
            "candidate_items_by_kind": dict(by_kind), "candidates_having_kind": dict(having),
            "candidates_with_one_item_by_kind": dict(one_item),
            "candidates_waiting_only_for_people_or_data": only_human_data,
            "to_confirm_sum_candidates": to_confirm_sum}


def add_picture(acc: dict, pic: dict) -> dict:
    """Sum two candidate pictures (all values are counts or dicts of counts)."""
    for k, v in pic.items():
        if isinstance(v, dict):
            d = acc.setdefault(k, {})
            for kk, vv in v.items():
                d[kk] = d.get(kk, 0) + vv
        else:
            acc[k] = acc.get(k, 0) + v
    return acc


def picture_diff(mine: dict, off_pic: dict) -> dict:
    pic_diff = {}
    for k, v in mine.items():
        o = off_pic.get(k)
        if isinstance(v, dict) and isinstance(o, dict):
            o = {kk: vv for kk, vv in o.items() if vv}
            v = {kk: vv for kk, vv in v.items() if vv}
        if o != v:
            pic_diff[k] = {"offline": o, "stream": v}
    return pic_diff


class PairTable:
    """pair_status must hold every pair of the change log, with the same final status / blocking."""

    def __init__(self) -> None:
        self.pairs = self.log_pairs = self.missing = self.wrong = 0
        self.examples: list = []

    def add(self, fin: dict, pairs: list[dict]) -> None:
        ps = {(p["patient_id"], p["nct_id"]): (p["status"], p["blocking"]) for p in pairs}
        missing = sorted(set(fin) - set(ps))
        wrong = sorted(k for k in set(fin) & set(ps) if ps[k][0] != fin[k][0]
                       or (ps[k][1] is not None and ps[k][1] != fin[k][1]))
        self.pairs += len(ps)
        self.log_pairs += len(fin)
        self.missing += len(missing)
        self.wrong += len(wrong)
        self.examples += [list(k) for k in (missing + wrong)[:5 - len(self.examples)]]

    def report(self) -> dict:
        return {"pairs": self.pairs, "change_log_pairs": self.log_pairs, "missing": self.missing,
                "status_differs": self.wrong, "examples": self.examples,
                "identical": not self.missing and not self.wrong and self.pairs == self.log_pairs}


# ------------------------------------------------------------------------------------------------------ paths
def compare_in_memory(a, ref: Path, metrics: dict, keep: set | None) -> dict:
    """The old path: every row of both sides at once. Refuses inputs above ``--in-memory-max-rows``."""
    import pyarrow.parquet as pq

    n_off = pq.ParquetFile(str(ref / "status_changes.parquet")).metadata.num_rows
    with _connect() as conn:
        n_st = conn.execute(f"SELECT count(*) AS n FROM {a.schema}.status_changes").fetchone()["n"]
    if n_off + n_st > a.in_memory_max_rows:
        raise SystemExit(f"--in-memory refused: {n_off:,} offline + {n_st:,} stream status changes > "
                         f"{a.in_memory_max_rows:,} rows; use the chunked path (the default)")
    off = pq.read_table(str(ref / "status_changes.parquet"), columns=OFFLINE_COLS).to_pylist()
    changes, counters, pairs, extra = read_stream(a.schema, a.init_schema)
    if keep is not None:
        changes = [r for r in changes if r["patient_id"] in keep]
        pairs = [p for p in pairs if p["patient_id"] in keep]
        counters = None
    rep = compare.compare_all(off, changes, metrics, counters)
    pt = PairTable()
    pt.add(compare.final_pairs(changes), pairs)
    return {"rep": rep, "picture": candidate_picture(pairs), "pair_table": pt.report(), "extra": extra,
            "chunks": 1}


def compare_chunked(a, ref: Path, metrics: dict, keep: set | None) -> dict:
    path = ref / "status_changes.parquet"
    t0 = time.monotonic()
    with _connect() as conn:
        cur = conn.cursor()
        counters, extra = read_counters_extra(cur, a.schema, a.init_schema)
        st_rows = stream_patient_rows(cur, a.schema, a.init_schema)
        if keep is not None:
            counters = None
            st_rows = Counter({p: st_rows.get(p, 0) for p in keep})
        st_ids = set(st_rows)
        off_rows_n = offline_patient_rows(path)
        off_ids = set(off_rows_n)
        weights = {p: off_rows_n.get(p, 0) + st_rows.get(p, 0) for p in off_ids | st_ids}
        chunks = plan_chunks(weights, a.chunk_rows)
        extra["patients_offline"] = len(off_ids)
        extra["patients_stream_side"] = len(st_ids)
        extra["patients_offline_not_on_stream_side"] = len(off_ids - st_ids)
        extra["patients_stream_side_not_offline"] = len(st_ids - off_ids)
        acc = compare.ChunkedCompare()
        pt = PairTable()
        pic: dict = {}
        n_chunks = len(chunks)
        for i, chunk in enumerate(chunks):
            off = offline_rows(path, chunk)
            st_chunk = [p for p in chunk if p in st_ids]
            changes, pairs = read_stream_rows(cur, a.schema, a.init_schema, st_chunk)
            fin = acc.add(off, changes)
            del off, changes
            pt.add(fin, pairs)
            add_picture(pic, candidate_picture(pairs))
            del pairs, fin
            peak = memcap.self_peak_bytes()
            print(f"chunk {i + 1}/{n_chunks}: {len(chunk)} patients, status changes so far offline "
                  f"{acc.n_off:,} / stream {acc.n_st:,}, only offline {acc.only_off}, only stream {acc.only_st}, "
                  f"pairs different {acc.pairs_diff}; {time.monotonic() - t0:.0f} s"
                  + (f", peak {peak / memcap.GB:.2f} GB" if peak else ""), flush=True)
    return {"rep": acc.report(metrics, counters), "picture": pic, "pair_table": pt.report(), "extra": extra,
            "chunks": acc.chunks}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--schema", default="stream")
    ap.add_argument("--reference", required=True, help="offline run directory (status_changes.parquet, metrics.json)")
    ap.add_argument("--out", default=None)
    ap.add_argument("--init-schema", default=None, help="schema holding the initial-state rows, if not --schema")
    ap.add_argument("--patients-file", default=None,
                    help="only these patients (one id per line) on the stream side, for an offline run on that subset; "
                         "the engine counters are summed per batch over all patients, so they are not compared then")
    ap.add_argument("--chunk-rows", type=int, default=CHUNK_ROWS,
                    help="rows per chunk, offline + stream status changes + pair_status rows (chunked path); "
                         "about 2.5 KB of memory per row")
    ap.add_argument("--in-memory", action="store_true", help="old path: all rows at once (small inputs only)")
    ap.add_argument("--in-memory-max-rows", type=int, default=IN_MEMORY_MAX_ROWS)
    ap.add_argument("--max-gb", type=float, default=memcap.env_cap_gb(8.0),
                    help="hard cap on this process's committed memory (default 8, or CTM_MAX_GB)")
    a = ap.parse_args(argv)
    if a.max_gb > 0:
        memcap.cap_self(a.max_gb)
    t0 = time.monotonic()
    ref = Path(a.reference)
    metrics = json.loads((ref / "metrics.json").read_text(encoding="utf-8"))
    keep = None
    if a.patients_file:
        keep = {x.strip() for x in Path(a.patients_file).read_text(encoding="utf-8").splitlines() if x.strip()}
    res = (compare_in_memory if a.in_memory else compare_chunked)(a, ref, metrics, keep)
    rep, extra = res["rep"], res["extra"]
    if keep is not None:
        extra["patients_subset"] = len(keep)
        rep["counters_not_compared"] = SUBSET_NOTE
    mine = res["picture"]
    pic_diff = picture_diff(mine, metrics["eligibility"]["all"])
    rep["candidate_picture"] = {"stream": mine, "different": pic_diff, "identical": not pic_diff}
    rep["pair_status_table"] = res["pair_table"]
    pic_diff = pic_diff or ({} if rep["pair_status_table"]["identical"] else {"pair_status_table": True})
    rep["stream_run"] = extra
    rep["identical"] = rep["identical"] and not pic_diff
    peak = memcap.self_peak_bytes()
    rep["run"] = {"path": "in_memory" if a.in_memory else "chunked", "chunks": res["chunks"],
                  "chunk_rows": None if a.in_memory else a.chunk_rows, "max_gb": a.max_gb,
                  "peak_committed_gb": None if peak is None else round(peak / memcap.GB, 3),
                  "wall_s": round(time.monotonic() - t0, 1)}
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(json.dumps(rep, indent=1, default=str), encoding="utf-8")
    sc, fp = rep["status_changes"], rep["final_pairs"]
    print(f"status changes: offline {sc['offline']:,}, stream {sc['stream']:,}, only offline {sc['only_offline']}, "
          f"only stream {sc['only_stream']}")
    print(f"final pairs: {fp['offline']:,} / {fp['stream']:,}, different {fp['different']}")
    print(f"to_confirm: {json.dumps({k: v for k, v in rep['to_confirm'].items() if k != 'unexplained_examples'})}")
    if "counters" in rep:
        print(f"counters different: {json.dumps(rep['counters']['different'])}")
    else:
        print(f"counters: not compared ({SUBSET_NOTE})")
    print(f"candidate picture different: {json.dumps(pic_diff)}")
    print(f"pair_status table: {json.dumps({k: v for k, v in rep['pair_status_table'].items() if k != 'examples'})}")
    print(f"stream run: {json.dumps(extra, default=str)}")
    print(f"run: {json.dumps(rep['run'])}")
    print(f"IDENTICAL: {rep['identical']}")
    return 0 if rep["identical"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
