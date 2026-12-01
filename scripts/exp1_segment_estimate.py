"""Experiment 1, short segment with real judge calls: count what each arm would ask and what it would cost.

Nothing is sent to any model. Input: a counting replay of the segment run with
``jobs/06_local_replay.py --judge none --request-log basic`` (and ``--cascade``), which writes

* ``_requests/requests-*.parquet``: our (per burst) judge requests, one row per (patient, criterion,
  facts hash), including the initial evaluation and admitted pairs (trigger ``init``);
* ``_requests/baseline-requests-*.parquet``: the requests of the counted baselines B1 / B2 / B3 with
  cascade and dependency cache at their samples. Their initial and admission requests are ours.

For every arm the script counts requests and judge tasks (the answer-cache key: criterion text hash +
facts hash; one task answers every request with the same key), drops tasks without facts (answered
without a model call by the no-facts shortcut) and tasks already in the answer cache (looked up
read-only), and prices the rest with the per-request prices recorded in the spend ledger (streamed).

    .venv\\Scripts\\python scripts\\exp1_segment_estimate.py --run data\\processed\\replay\\exp1_estimate\\seg_100p_3m \\
        --out data\\processed\\replay\\exp1_estimate\\seg_100p_3m.json

Prices: ``expected`` = mean price per paid request of the patient-judging runs (ledger purpose
``judge:bridge``); ``pessimistic`` = the highest mean of any single batch of those runs. The counts
come from a replay with no answers, so no text answer ever rules a pair out: with real answers the
cascade would skip more requests, so the counts are an upper bound for each arm.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.judge.contract import text_hash  # noqa: E402
from ctm.replay.rulesets import load_criteria  # noqa: E402

ARMS = ("ours", "B1", "B2", "B3")
PAID_ARMS = ("ours", "B2", "B3")
"""The arms a paid run would execute (B1, re-check per event, is reported for reference only)."""
SERVICE = "batch;cloud=claude-haiku-5-5/thinking=adaptive/effort=low/max_tokens=2000;recheck=-;shortcut=1"
PROMPT_VERSION = "judge-v2"
LEDGER_PURPOSE = "judge:bridge"


def text_hashes(rules: Path) -> dict[str, str]:
    """criterion id -> hash of its text, for text criteria."""
    crits, _ = load_criteria(rules)
    return {c.criterion_id: text_hash(c.text) for c in crits if c.status == "text"}


def _iter_rows(paths, columns):
    import pyarrow.parquet as pq

    for p in paths:
        f = pq.ParquetFile(str(p))
        for b in f.iter_batches(batch_size=65536, columns=columns):
            yield from zip(*(b.column(c).to_pylist() for c in columns))


def arm_requests(req_dir: Path, th: dict[str, str]) -> dict[str, dict]:
    """Per arm: request count, no-facts requests and the set of judge tasks (text hash, facts hash)."""
    arms = {a: {"requests": 0, "no_facts": 0, "tasks": set(), "patients": set()} for a in ARMS}
    common = {"requests": 0, "no_facts": 0, "tasks": set()}

    def add(d, pid, cid, h, n):
        d["requests"] += 1
        if "patients" in d:
            d["patients"].add(pid)
        if not n:
            d["no_facts"] += 1
        else:
            d["tasks"].add((th[cid], h))

    for pid, cid, h, trig, n in _iter_rows(sorted(req_dir.glob("requests-*.parquet")),
                                           ["patient_id", "criterion_id", "facts_hash", "trigger", "n_facts"]):
        add(arms["ours"], pid, cid, h, n)
        if trig == "init":
            add(common, pid, cid, h, n)
    for S, pid, cid, h, n in _iter_rows(sorted(req_dir.glob("baseline-requests-*.parquet")),
                                        ["strategy", "patient_id", "criterion_id", "facts_hash", "n_facts"]):
        add(arms[S], pid, cid, h, n)
    for S in ("B1", "B2", "B3"):
        arms[S]["requests"] += common["requests"]
        arms[S]["no_facts"] += common["no_facts"]
        arms[S]["tasks"] |= common["tasks"]
    arms["_common_init"] = common
    return arms


def cached(tasks: set, cache: Path, service: str = SERVICE, prompt_version: str = PROMPT_VERSION) -> set:
    """The tasks that already have an answer in the cache (read-only point lookups)."""
    if not tasks or not cache.is_file():
        return set()
    db = sqlite3.connect(f"file:{cache.as_posix()}?mode=ro", uri=True)
    try:
        q = ("SELECT 1 FROM answers_v2 WHERE text_hash=? AND facts_hash=? AND prompt_version=? AND service=? "
             "AND verdict IS NOT NULL")
        return {k for k in tasks if db.execute(q, (k[0], k[1], prompt_version, service)).fetchone()}
    finally:
        db.close()


def ledger_prices(ledger: Path, purpose: str = LEDGER_PURPOSE, min_batch: int = 100) -> dict:
    """Mean price per paid request and the highest per-batch mean, streamed from the spend ledger."""
    n, tot = 0, 0.0
    by_batch: dict[str, list] = defaultdict(lambda: [0, 0.0])
    with ledger.open(encoding="utf-8") as f:
        for line in f:
            if f'"{purpose}"' not in line:
                continue
            r = json.loads(line)
            if r.get("purpose") != purpose or r.get("usd") is None:
                continue
            n += 1
            tot += r["usd"]
            b = by_batch[r.get("batch_id") or "-"]
            b[0] += 1
            b[1] += r["usd"]
    means = [s / c for c, s in by_batch.values() if c >= min_batch]
    return {"purpose": purpose, "paid_requests": n, "usd_total": round(tot, 6),
            "usd_per_request_mean": tot / n if n else None,
            "batches": len(by_batch), "usd_per_request_max_batch_mean": max(means) if means else None,
            "usd_per_request_min_batch_mean": min(means) if means else None}


def estimate(arms: dict, hits: set, prices: dict) -> dict:
    exp_p = prices["usd_per_request_mean"]
    pes_p = prices["usd_per_request_max_batch_mean"]
    out = {}
    union: set = set()
    c = arms["_common_init"]
    for a in ARMS:
        d = arms[a]
        if a in PAID_ARMS:
            union |= d["tasks"]
        paid = len(d["tasks"] - hits)
        out[a] = {"requests": d["requests"], "replay_requests": d["requests"] - c["requests"],
                  "no_facts_requests": d["no_facts"], "tasks": len(d["tasks"]),
                  "cache_hits": len(d["tasks"] & hits), "paid": paid,
                  "paid_beyond_common": len(d["tasks"] - c["tasks"] - hits),
                  "usd_expected": round(paid * exp_p, 4), "usd_pessimistic": round(paid * pes_p, 4)}
    out["common_initial_and_admission"] = {"requests": c["requests"], "tasks": len(c["tasks"]),
                                           "paid": len(c["tasks"] - hits)}
    paid_u = len(union - hits)
    out["paid_arms_shared_cache"] = {"tasks": len(union), "cache_hits": len(union & hits), "paid": paid_u,
                                    "usd_expected": round(paid_u * exp_p, 4),
                                    "usd_pessimistic": round(paid_u * pes_p, 4)}
    paid_sep = sum(out[a]["paid"] for a in PAID_ARMS)
    out["arms_run_separately"] = {"paid": paid_sep, "usd_pessimistic": round(paid_sep * pes_p, 4)}
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run", required=True, help="replay output directory with _requests/")
    ap.add_argument("--rules", default=str(REPO / "data/processed/rules/full_a/criteria_rules.jsonl"))
    ap.add_argument("--cache", default=str(REPO / "data/processed/judge/cache.sqlite"))
    ap.add_argument("--ledger", default=str(REPO / "data/processed/judge/spend_ledger.jsonl"))
    ap.add_argument("--service", default=SERVICE)
    ap.add_argument("--prompt-version", default=PROMPT_VERSION)
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)

    run = Path(a.run)
    arms = arm_requests(run / "_requests", text_hashes(Path(a.rules)))
    union = set().union(*(arms[x]["tasks"] for x in ARMS))
    hits = cached(union, Path(a.cache), a.service, a.prompt_version)
    prices = ledger_prices(Path(a.ledger))
    met = json.loads((run / "metrics.json").read_text(encoding="utf-8"))
    cfg = met["config"]
    rep = {"run": run.name, "segment": {"patients": cfg.get("patients"), "months": cfg.get("replay_months"),
                                        "replay_events": met["throughput"]["replay_events"],
                                        "patients_with_requests": len(arms["ours"]["patients"]),
                                        "tracked_pairs_end": met["gate"]["all"]["tracked_pairs_end"]},
           "cache": {"service": a.service, "prompt_version": a.prompt_version},
           "prices": prices, "arms": estimate(arms, hits, prices)}
    # cross-check with the counting replay: baseline requests = counted replay calls (cascade + dependency
    # cache) + the common initial / admission calls
    st = met["strategies"]["all"]
    common = st["initial_and_admission"]["llm_calls_cascade"]
    rep["check_against_counted"] = {
        "common_initial_and_admission": {"counted": common, "logged": arms["_common_init"]["requests"]},
        **{S: {"counted": st[S]["llm_calls"]["cascade"]["dep_cache"] + common, "logged": arms[S]["requests"]}
           for S in ("B1", "B2", "B3")},
        "ours_burst_judge_calls_in_replay": st["ours_burst"]["llm_calls"]}
    rep["check_against_counted"]["identical"] = all(
        v["counted"] == v["logged"] for k, v in rep["check_against_counted"].items() if isinstance(v, dict))
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(rep, indent=1), encoding="utf-8")
    print(json.dumps(rep["arms"], indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
