"""No-cost estimate of a judging drain on a stream schema (after `jobs/11 --dry-run --fetch-views`).

    .venv\\Scripts\\python scripts\\stream_judge_estimate.py --schema stream_full_all --max-to-confirm 1 2 3 \\
        --usd-per-request 0.000107 --out data\\processed\\stream\\full_rules\\fullall_estimate.json

For each selection (pairs with at most N pending items of all kinds, the drain's own ``BatchDrain.select``):
distinct tasks, tasks with facts (paid unless already answered), tasks already in the judge answer cache, and
the paid estimate. The cache is looked up read-only (SQLite ``mode=ro``) with the adapter's own key: the
criterion text hash of ``JudgeRequest.cache_key_text``, the facts hash, the batch path's prompt version and its
service key (``ctm.judge.batch_judge.BatchJudge.service_key`` for the configuration ``CTM_JUDGE_CLOUD=1``, no
escalation). Nothing is sent to a judge; no model is called.

Expected rule-outs: cached answers count with their stored verdict; the paid ones with the sample's rates
(inclusion not met 36.7 %, exclusion met 15.9 %); criteria whose polarity is unknown never rule out.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from collections import Counter
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))


def adapter_key_parts():
    """(prompt version, service key, cache path) of the batch path as the sample run used it."""
    env = {"CTM_JUDGE_CLOUD": "1", "CTM_JUDGE_MAX_USD": "1"}   # only to build the configuration object
    from ctm.judge.bridge_adapter import AdapterConfig, batch_config
    from ctm.judge.batch_judge import BatchJudge

    cfg = batch_config(AdapterConfig.from_env({**{k: v for k, v in os.environ.items() if not k.startswith("CTM_JUDGE_")},
                                               **env}))
    bj = BatchJudge(cfg)
    return cfg.prompt_version, bj.service_key, cfg.cache_path


def main(argv=None) -> int:
    import psycopg

    from ctm.judge.batch_judge import request_from_dict
    from ctm.store import sink
    from ctm.stream.config import pg_dsn
    from ctm.stream.drain import BatchDrain

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--schema", required=True)
    ap.add_argument("--max-to-confirm", type=int, nargs="+", default=[2])
    ap.add_argument("--usd-per-request", type=float, default=0.000107)
    ap.add_argument("--rule-out-rates", type=float, nargs=2, default=(0.367, 0.159),
                    metavar=("INCLUSION_NOT_MET", "EXCLUSION_MET"))
    ap.add_argument("--recheck-usd", type=float, default=0.00136, help="Sonnet re-check price per request")
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    pv, service, cache_path = adapter_key_parts()
    cdb = sqlite3.connect(f"file:{Path(cache_path).as_posix()}?mode=ro", uri=True)
    conn = sink.connect(pg_dsn(), a.schema)
    texts = dict(conn.execute("select criterion_id, text from criteria").fetchall())
    out = {"schema": a.schema, "prompt_version": pv, "service_key": service, "usd_per_request": a.usd_per_request,
           "selections": {}}
    inc_rate, exc_rate = a.rule_out_rates
    for n in a.max_to_confirm:
        rows = BatchDrain(conn, None, "x", lambda r: [], max_to_confirm=n).select()
        tasks: dict = {}
        for r in rows:
            tasks.setdefault((r[1], r[3]), r)
        c = Counter()
        cached_verdicts = Counter()
        paid_by_kind = Counter()
        for (cid, h), r in tasks.items():
            nf, vs, kind = r[9], r[10], r[5]
            if vs is not None and vs != "current":
                c["view_not_current"] += 1
                continue
            if nf is None:
                c["fact_count_unknown"] += 1
                continue
            if nf == 0:
                c["zero_facts"] += 1
                continue
            c["with_facts"] += 1
            req = request_from_dict({"request_id": r[4], "patient_id": r[0], "trial_id": r[2], "criterion_id": cid,
                                     "criterion_text": texts.get(cid) or "", "criterion_kind": kind, "ts": r[6],
                                     "facts_hash": h, "facts": {}})
            hit = cdb.execute("select verdict from answers_v2 where text_hash=? and facts_hash=? and prompt_version=? "
                              "and service=?", (req.cache_key_text, h, pv, service)).fetchone()
            if hit:
                c["cached"] += 1
                cached_verdicts[(kind, hit[0])] += 1
            else:
                c["paid"] += 1
                paid_by_kind[kind] += 1
        ro_cached = sum(v for (k, verdict), v in cached_verdicts.items()
                        if (k == "inclusion" and verdict == "not_met") or (k == "exclusion" and verdict == "met"))
        ro_paid = paid_by_kind["inclusion"] * inc_rate + paid_by_kind["exclusion"] * exc_rate
        out["selections"][f"max_to_confirm_{n}"] = {
            "selected_requests": len(rows), "pairs": len({(r[0], r[2]) for r in rows}), "tasks": len(tasks),
            **{k: c.get(k, 0) for k in ("with_facts", "zero_facts", "cached", "paid", "view_not_current",
                                        "fact_count_unknown")},
            "paid_by_kind": dict(paid_by_kind),
            "est_usd": round(c.get("paid", 0) * a.usd_per_request, 4),
            "expected_rule_outs": {"from_cache_actual": ro_cached, "paid_expected": round(ro_paid, 1),
                                   "total": round(ro_cached + ro_paid, 1),
                                   "recheck_usd_paid_only": round(ro_paid * a.recheck_usd, 4),
                                   "recheck_usd_all": round((ro_cached + ro_paid) * a.recheck_usd, 4)},
            "cached_verdicts": {f"{k}:{v}": n_ for (k, v), n_ in cached_verdicts.items()}}
    Path(a.out).write_text(json.dumps(out, indent=1), encoding="utf-8")
    print(json.dumps(out, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
