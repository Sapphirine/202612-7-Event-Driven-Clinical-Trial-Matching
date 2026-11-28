"""Read-only report of the paid sample drain on stream_judge_1000: money, batches, results on the stream.

    .venv\\Scripts\\python scripts\\stream_sample_report.py --out data\\processed\\stream\\full_rules\\sample_report.json

Money comes from the judge spend ledger and the adapter's batch files (``data/processed/judge``); results from the
stream's tables. "Before" = the end of the replay (the candidate pairs and buckets of the drain-free twin run
``stream_full_1000r.judge_drain_pairs`` are the same state); the smoke test's 380 tasks are part of this run.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

LEDGER = REPO / "data/processed/judge/spend_ledger.jsonl"
BATCHES = REPO / "data/processed/judge/batches"


def money(run: str) -> dict:
    states = []
    for p in sorted(BATCHES.glob("msgbatch_*.json")):
        st = json.loads(p.read_text(encoding="utf-8"))
        if st.get("run") == run:
            states.append(st)
    ids = {st["batch_id"] for st in states}
    total = 0.0
    mine = []
    with LEDGER.open(encoding="utf-8") as fh:  # line by line: the ledger keeps growing
        for line in fh:
            if line.strip():
                r = json.loads(line)
                total += r.get("usd", 0)
                if r.get("batch_id") in ids:
                    mine.append(r)
    tok = Counter()
    for r in mine:
        for k, v in (r.get("usage") or {}).items():
            if isinstance(v, (int, float)):
                tok[k] += v
    n = len(mine)
    failed = Counter(v for st in states for v in st.get("failed", {}).values())
    booked = Counter((r["batch_id"], r.get("custom_id")) for r in mine)
    return {"ledger_total_now": round(total, 6),
            "batches": len(states), "batch_requests": sum(len(st["requests"]) for st in states),
            "batch_answers": sum(len(st.get("answers", {})) for st in states),
            "failed_results": dict(failed), "ledger_rows": n, "ledger_rows_booked_twice": sum(1 for v in booked.values() if v > 1),
            "usd": round(sum(r.get("usd", 0) for r in mine), 6),
            "mean_usd_per_paid": round(sum(r.get("usd", 0) for r in mine) / n, 8) if n else None,
            "mean_tokens_per_paid": {k: round(v / n, 1) for k, v in tok.items()} if n else None,
            "stop_reasons": dict(Counter(r.get("stop_reason") for r in mine)),
            "per_batch": [{"batch_id": st["batch_id"], "chunk_id": st.get("chunk_id"), "requests": len(st["requests"]),
                           "answers": len(st.get("answers", {})), "failed": len(st.get("failed", {})),
                           "created": st.get("created"), "collected": st.get("collected")} for st in states]}


def stream(schema: str, twin: str) -> dict:
    import psycopg

    from ctm.stream.config import pg_dsn

    S = schema
    with psycopg.connect(pg_dsn()) as c:
        q = lambda sql: c.execute(sql).fetchall()  # noqa: E731
        out = {}
        out["tasks_by_status_tier"] = [list(r) for r in q(
            f"select status, coalesce(tier,'-'), count(*) from {S}.judge_tasks group by 1,2 order by 1,2")]
        out["verdicts_by_kind"] = [list(r) for r in q(
            f"select coalesce(criterion_kind,'?'), verdict, count(*) from {S}.judge_tasks where status='answered' "
            f"group by 1,2 order by 1,2")]
        out["verdicts_by_kind_paid_only"] = [list(r) for r in q(
            f"select coalesce(criterion_kind,'?'), verdict, count(*) from {S}.judge_tasks where status='answered' "
            f"and tier='cloud' group by 1,2 order by 1,2")]
        out["answer_outcomes"] = dict(q(f"select outcome, count(*) from {S}.judge_answers group by 1"))
        out["deliveries"] = q(f"select count(*) from {S}.judge_deliveries")[0][0]
        out["chunks"] = [list(r) for r in q(f"select chunk_id, status, n_tasks, n_answers, n_delivered, created_at, "
                                            f"answered_at, delivered_at from {S}.judge_chunks order by 1")]

        def split(where_schema):
            rows = q(f"""SELECT CASE WHEN status = 'ineligible' THEN 'ruled_out' WHEN blocking >= 3 THEN '3+'
                         ELSE blocking::text END, count(*) FROM {where_schema}.pair_status WHERE tracked GROUP BY 1""")
            return dict(rows)
        out["split_after"] = split(S)
        out["split_before_twin_end_of_replay"] = {"note": f"{twin} before its drain = same replay state"}
        # pairs ruled out by a text answer (first change to ineligible with trigger answer)
        out["pairs_ruled_out_by_answer"] = q(
            f"select count(distinct (patient_id, nct_id)) from {S}.status_changes where trigger = 'answer' "
            f"and from_status <> 'ineligible' and to_status = 'ineligible'")[0][0]
        out["pairs_made_eligible_by_answer"] = q(
            f"select count(distinct (patient_id, nct_id)) from {S}.status_changes where trigger = 'answer' "
            f"and to_status = 'eligible' and from_status <> 'eligible'")[0][0]
        # pending items on candidates after, by kind (summed in PostgreSQL: millions of rows for all patients)
        out["pending_items_on_candidates_by_kind"] = {k: int(n) for k, n in q(
            f"select b.key, sum(b.value::bigint) from {S}.pair_status p cross join lateral jsonb_each_text(p.breakdown) b "
            f"where p.tracked and p.status <> 'ineligible' group by 1 order by 2 desc")}
        # pending text items: why still pending (counted in PostgreSQL, same categories as before)
        out["pending_text_items_why"] = {k: int(n) for k, n in q(f"""
          select case when l.facts_hash is null then 'no request recorded'
                      when t.status is null then 'never selected (no task)'
                      when t.status = 'answered' then 'answered ' || coalesce(t.verdict, 'None')
                      else 'task ' || t.status || ' (view ' || coalesce(t.view_status, 'None') || ')' end, count(*)
          from {S}.pair_status p cross join lateral jsonb_array_elements(p.pending_criteria) x
          left join {S}.judge_latest l on l.patient_id = p.patient_id and l.criterion_id = x->>0
          left join {S}.judge_tasks t on t.criterion_id = l.criterion_id and t.facts_hash = l.facts_hash
          where p.tracked and p.status <> 'ineligible' and x->>1 = 'text' group by 1 order by 2 desc""")}
        if twin and twin != "none":
            out["twin_candidates_before"] = q(f"select count(*) from {twin}.judge_drain_pairs")[0][0]
        else:
            out.pop("split_before_twin_end_of_replay")
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--schema", default="stream_judge_1000")
    ap.add_argument("--run", default="stream_judge_1000", help="CTM_JUDGE_RUN of the batches")
    ap.add_argument("--twin", default="stream_full_1000r", help="drain-free twin schema ('none': no twin)")
    ap.add_argument("--out", default=str(REPO / "data/processed/stream/full_rules/sample_report.json"))
    a = ap.parse_args(argv)
    rep = {"money": money(a.run), "stream": stream(a.schema, a.twin)}
    Path(a.out).write_text(json.dumps(rep, indent=1, default=str), encoding="utf-8")
    m = dict(rep["money"])
    m.pop("per_batch")
    print(json.dumps({"money": m, "stream": {k: v for k, v in rep["stream"].items() if k != "chunks"}}, indent=1,
                     default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
