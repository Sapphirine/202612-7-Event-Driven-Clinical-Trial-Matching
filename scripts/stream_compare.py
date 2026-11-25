"""Compare what the streaming job wrote to PostgreSQL with an offline replay run (jobs/06).

    .venv\\Scripts\\python scripts\\stream_compare.py --schema stream \\
        --reference data\\processed\\replay\\R4_pilot_v2_1000p_stream_ref --out data\\processed\\stream\\acceptance\\compare.json

Checks (see ``ctm.stream.compare``): the multiset of status changes, the final
status of every pair, the counters (evaluations by status, judge calls, timer
evaluations, engine totals), and the candidate picture of ``pair_status``
against the offline ``eligibility`` numbers. Exit code 0 only if all identical.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.stream import compare  # noqa: E402
from ctm.stream.config import pg_dsn  # noqa: E402

CANDIDATE = ("possible", "eligible")


def read_stream(schema: str, init_schema: str | None = None) -> tuple[list[dict], Counter, list[dict], dict]:
    """Rows of one schema; ``init_schema``: the initial-state rows (batch -1) were written to another schema."""
    changes, c, pairs, extra = _read_one(schema)
    if init_schema:
        ch0, c0, p0, _ = _read_one(init_schema, only_initial=True)
        changes += ch0
        c.update(c0)
        have = {(p["patient_id"], p["nct_id"]) for p in pairs}
        pairs += [p for p in p0 if (p["patient_id"], p["nct_id"]) not in have]
    return changes, c, pairs, extra


def _read_one(schema: str, only_initial: bool = False):
    import psycopg
    from psycopg.rows import dict_row

    where = " WHERE batch_id = -1" if only_initial else ""
    with psycopg.connect(pg_dsn(), row_factory=dict_row) as conn:
        cur = conn.cursor()
        cur.execute(f"SET search_path TO {schema}")
        cur.execute("SELECT patient_id, nct_id, extract(epoch from ts)::bigint AS ts, from_status, to_status, "
                    "from_blocking, to_blocking, to_confirm, trigger, criteria, event_id, event_kind, event_code, "
                    "batch_id FROM status_changes" + where)
        changes = cur.fetchall()
        for r in changes:
            if r["criteria"] == "":
                r["criteria"] = None
        cur.execute("SELECT batch_id, counters FROM batch_metrics" + where)
        c = Counter()
        n_batches = 0
        for r in cur.fetchall():
            c.update(r["counters"] or {})
            n_batches += r["batch_id"] >= 0
        cur.execute("SELECT * FROM pair_status")
        pairs = cur.fetchall()
        cur.execute("SELECT count(*) AS n, sum(rows_dropped_by_watermark) AS dropped, sum(late_bursts) AS late, "
                    "sum(duplicates) AS dups FROM batch_metrics WHERE batch_id >= 0")
        extra = dict(cur.fetchone())
        cur.execute("SELECT count(*) AS n FROM judge_requests")
        extra["judge_rows"] = cur.fetchone()["n"]
        extra["batches"] = n_batches
    return changes, c, pairs, extra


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


def main(argv=None) -> int:
    import pyarrow.parquet as pq

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--schema", default="stream")
    ap.add_argument("--reference", required=True, help="offline run directory (status_changes.parquet, metrics.json)")
    ap.add_argument("--out", default=None)
    ap.add_argument("--init-schema", default=None, help="schema holding the initial-state rows, if not --schema")
    a = ap.parse_args(argv)
    ref = Path(a.reference)
    off_rows = pq.read_table(str(ref / "status_changes.parquet")).to_pylist()
    metrics = json.loads((ref / "metrics.json").read_text(encoding="utf-8"))
    changes, counters, pairs, extra = read_stream(a.schema, a.init_schema)
    rep = compare.compare_all(off_rows, changes, metrics, counters)
    off_pic = metrics["eligibility"]["all"]
    mine = candidate_picture(pairs)
    pic_diff = {}
    for k, v in mine.items():
        o = off_pic.get(k)
        if isinstance(v, dict) and isinstance(o, dict):
            o = {kk: vv for kk, vv in o.items() if vv}
            v = {kk: vv for kk, vv in v.items() if vv}
        if o != v:
            pic_diff[k] = {"offline": o, "stream": v}
    rep["candidate_picture"] = {"stream": mine, "different": pic_diff, "identical": not pic_diff}
    # pair_status must hold every pair of the change log, with the same final status / blocking
    fin = compare.final_pairs(changes)
    ps = {(p["patient_id"], p["nct_id"]): (p["status"], p["blocking"]) for p in pairs}
    missing = sorted(set(fin) - set(ps))
    wrong = sorted(k for k in set(fin) & set(ps) if ps[k][0] != fin[k][0]
                   or (ps[k][1] is not None and ps[k][1] != fin[k][1]))
    rep["pair_status_table"] = {"pairs": len(ps), "change_log_pairs": len(fin), "missing": len(missing),
                                "status_differs": len(wrong), "examples": [list(k) for k in (missing + wrong)[:5]],
                                "identical": not missing and not wrong and len(ps) == len(fin)}
    pic_diff = pic_diff or ({} if rep["pair_status_table"]["identical"] else {"pair_status_table": True})
    rep["stream_run"] = extra
    rep["identical"] = rep["identical"] and not pic_diff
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
    print(f"candidate picture different: {json.dumps(pic_diff)}")
    print(f"pair_status table: {json.dumps({k: v for k, v in rep['pair_status_table'].items() if k != 'examples'})}")
    print(f"stream run: {json.dumps(extra, default=str)}")
    print(f"IDENTICAL: {rep['identical']}")
    return 0 if rep["identical"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
