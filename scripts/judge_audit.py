"""Audit delivered judge answers: re-ask a random sample with Sonnet 5.5 (Batch API) and report agreement.

    python scripts/judge_audit.py --input answers.jsonl --n 200 --seed 6893 --max-usd 30

Input: JSONL, one delivered answer per line, carrying the judge request it answered (``criterion_id,
criterion_text, criterion_kind, facts_hash, facts``; ``request_id`` etc. optional) and the delivered
``verdict`` (``model`` / ``tier`` optional, used for the split). An export of the judge tasks / answers
tables in that shape is enough; this script never reads or writes the database and never changes a
stored answer. Answers with tier ``rule`` (no model call) are left out of the sample.

Spend: the same guard as the bridge path (``--max-usd`` = limit on the judge ledger TOTAL; estimate per
request = measured Sonnet batch cost x 1.5; requests that do not fit are not sent). Batches are kept in
data/processed/judge/batches/audit/ so an interrupted audit resumes without paying twice.
Output: data/processed/judge/audit/<name>.json (and the per-row comparison as .jsonl).
"""
from __future__ import annotations

import argparse
import json
import math
import random
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ctm.judge.batch_judge import SONNET, BatchJudge, BatchJudgeConfig, rule_out  # noqa: E402

J = ROOT / "data" / "processed" / "judge"


def wilson(k: int, n: int, z: float = 1.96) -> list[float] | None:
    if n == 0:
        return None
    p = k / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return [round(c - h, 4), round(c + h, 4)]


def agreement(rows: list[dict]) -> dict:
    n = len(rows)
    k = sum(r["delivered"] == r["sonnet"] for r in rows)
    return {"n": n, "agree": k, "agree_rate": round(k / n, 4) if n else None, "ci95": wilson(k, n)}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", required=True)
    ap.add_argument("--n", type=int, default=200)
    ap.add_argument("--seed", type=int, default=6893)
    ap.add_argument("--max-usd", type=float, required=True, help="limit on the judge ledger TOTAL")
    ap.add_argument("--allow-over-cap", action="store_true")
    ap.add_argument("--name", default=None)
    ap.add_argument("--max-wait-s", type=float, default=3600)
    a = ap.parse_args()
    if a.max_usd > 35.0 and not a.allow_over_cap:
        raise SystemExit("--max-usd above the project cap for the judge ledger ($35.00); add --allow-over-cap if intended")
    rows = [json.loads(x) for x in Path(a.input).read_text(encoding="utf-8").splitlines() if x.strip()]
    rows = [r for r in rows if r.get("tier") != "rule" and r.get("verdict") in ("met", "not_met", "unknown")
            and r.get("criterion_text") and r.get("facts") is not None]
    sample = random.Random(a.seed).sample(rows, min(a.n, len(rows)))
    reqs = []
    for i, r in enumerate(sample):
        reqs.append({**{k: r.get(k) for k in ("patient_id", "trial_id", "criterion_id", "criterion_text",
                                              "criterion_kind", "ts", "facts_hash", "facts")},
                     "request_id": f"audit{i:06d}"})
    cfg = BatchJudgeConfig(max_usd=a.max_usd, ledger=J / "spend_ledger.jsonl", batch_dir=J / "batches" / "audit",
                           cache_path=None, model=SONNET, thinking="off", effort="low", max_tokens=300,
                           shortcut=False, purpose="judge:audit", max_wait_s=a.max_wait_s)
    bj = BatchJudge(cfg)
    ans = {x["request_id"]: x for x in bj(reqs)}
    comp = []
    for i, r in enumerate(sample):
        x = ans.get(f"audit{i:06d}")
        if x is None:
            continue
        comp.append({"criterion_id": r["criterion_id"], "facts_hash": r["facts_hash"], "kind": r["criterion_kind"],
                     "delivered": r["verdict"], "delivered_model": r.get("model"), "delivered_tier": r.get("tier"),
                     "sonnet": x["verdict"], "sonnet_evidence": x["evidence"],
                     "delivered_rule_out": rule_out(r["criterion_kind"], r["verdict"]),
                     "sonnet_rule_out": rule_out(r["criterion_kind"], x["verdict"])})
    by_v = defaultdict(list)
    by_m = defaultdict(list)
    for c in comp:
        by_v[c["delivered"]].append(c)
        by_m[c["delivered_model"] or "?"].append(c)
    ro = [c for c in comp if c["delivered_rule_out"]]
    rep = {"input": a.input, "seed": a.seed, "n_requested": len(sample), "n_answered": len(comp),
           "not_answered": len(sample) - len(comp), "overall": agreement(comp),
           "by_delivered_verdict": {v: agreement(rs) for v, rs in sorted(by_v.items())},
           "by_delivered_model": {m: agreement(rs) for m, rs in sorted(by_m.items())},
           "delivered_rule_outs_confirmed": {"n": len(ro), "confirmed": sum(c["sonnet_rule_out"] for c in ro),
                                             "ci95": wilson(sum(c["sonnet_rule_out"] for c in ro), len(ro))},
           "pairs_delivered_sonnet": dict(Counter(f"{c['delivered']}|{c['sonnet']}" for c in comp)),
           "judge_stats": bj.stats}
    name = a.name or Path(a.input).stem
    out = J / "audit"
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{name}.json").write_text(json.dumps(rep, indent=1), encoding="utf-8")
    with (out / f"{name}.jsonl").open("w", encoding="utf-8") as f:
        for c in comp:
            f.write(json.dumps(c, ensure_ascii=False) + "\n")
    print(json.dumps(rep, indent=1))


if __name__ == "__main__":
    main()
