"""Structured-facts check: both tiers on ~200 real R4 judge requests (synthetic patients' fact views).

    python scripts/judge_structured.py run --n 200 --max-usd 8      # local + cloud (batch)
    python scripts/judge_structured.py report                        # agreement, review sheet
    python scripts/judge_structured.py --prompt-version judge-v2 cloud --model claude-haiku-5-5 --max-usd 2.9
        # another cloud model on exactly the requests of answers{_pv}.jsonl -> answers{_pv}_haiku.jsonl

Inputs: data/processed/judge/r4/sample_requests.jsonl (written by jobs/10_judge_requests.py).
Outputs: data/processed/judge/structured/{answers.jsonl, report.json, review.md}
"""
from __future__ import annotations

import argparse
import json
import random
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ctm.judge.service import read_requests  # noqa: E402

SRC = ROOT / "data/processed/judge/r4/sample_requests.jsonl"
OUT = ROOT / "data/processed/judge/structured"
LEDGER = ROOT / "data/processed/judge/spend_ledger.jsonl"
PV = "judge-v1"


def _sfx() -> str:
    return "" if PV == "judge-v1" else "_" + PV


def cmd_run(args) -> None:
    from ctm.convert.llm import SpendGuard
    from ctm.judge.clients import CloudClient, LocalClient

    OUT.mkdir(parents=True, exist_ok=True)
    reqs = read_requests(SRC)
    rng = random.Random(6893)
    # one request per (criterion, facts_hash) so the sample is not dominated by repeats
    seen, uniq = set(), []
    for r in reqs:
        k = (r.criterion_id, r.facts_hash)
        if k not in seen:
            seen.add(k)
            uniq.append(r)
    rng.shuffle(uniq)
    reqs = uniq[: args.n]
    loc = LocalClient(prompt_version=PV).ask_many(reqs, concurrency=4)
    cl = CloudClient(SpendGuard(LEDGER, args.max_usd), purpose="judge:structured", prompt_version=PV)
    cld = cl.ask_batch(reqs) if args.mode == "batch" else cl.ask_many(reqs)
    with (OUT / f"answers{_sfx()}.jsonl").open("w", encoding="utf-8") as f:
        for r, a, b in zip(reqs, loc, cld):
            f.write(json.dumps({"request": r.to_dict(),
                                "local": {"verdict": a.verdict, "confidence": a.confidence,
                                          "p_verdict": a.signal.get("p_verdict"), "evidence": a.evidence,
                                          "latency_ms": a.latency_ms, "tokens_in": a.tokens_in, "tokens_out": a.tokens_out},
                                "cloud": {"verdict": b.verdict, "confidence": b.confidence, "evidence": b.evidence,
                                          "cost_usd": b.cost_usd, "tokens_in": b.tokens_in, "tokens_out": b.tokens_out}},
                               ensure_ascii=False) + "\n")
    print(f"{len(reqs)} done; judge ledger ${cl.guard.total():.4f}")


def cmd_cloud(args) -> None:
    """Another cloud model on exactly the same requests as answers{_pv}.jsonl (batch)."""
    from ctm.convert.llm import SpendGuard
    from ctm.judge.clients import CloudClient
    from ctm.judge.contract import JudgeRequest

    rows = [json.loads(x) for x in (OUT / f"answers{_sfx()}.jsonl").read_text(encoding="utf-8").splitlines() if x.strip()]
    msfx = "_" + args.model.split("-")[1]
    if args.thinking == "adaptive":
        msfx += f"_think-{args.effort}"
    out = OUT / f"answers{_sfx()}{msfx}.jsonl"
    if out.exists():
        print(f"{out} exists; not asking again")
        return
    reqs = [JudgeRequest.from_dict(r["request"]) for r in rows]
    cl = CloudClient(SpendGuard(LEDGER, args.max_usd), purpose="judge:structured" + msfx.replace("_", ":"),
                     prompt_version=PV, model=args.model, thinking=args.thinking, effort=args.effort,
                     max_tokens=args.max_tokens)
    reps = cl.ask_batch(reqs)
    with out.open("w", encoding="utf-8") as f:
        for r, b in zip(reqs, reps):
            f.write(json.dumps({"request_id": r.request_id, "verdict": b.verdict, "confidence": b.confidence,
                                "evidence": b.evidence, "cost_usd": b.cost_usd, "tokens_in": b.tokens_in,
                                "tokens_out": b.tokens_out, "latency_ms": b.latency_ms, "usage": b.signal.get("usage"),
                                "stop_reason": b.signal.get("stop_reason"), "thinking": args.thinking,
                                "effort": args.effort, "max_tokens": args.max_tokens,
                                "model": args.model, "error": b.error}, ensure_ascii=False) + "\n")
    print(f"{len(reqs)} done; judge ledger ${cl.guard.total():.4f}")


def cmd_report(args) -> None:
    from ctm.judge.prompt import user_message
    from ctm.judge.contract import JudgeRequest

    rows = [json.loads(x) for x in (OUT / f"answers{_sfx()}.jsonl").read_text(encoding="utf-8").splitlines() if x.strip()]
    pairs = Counter((r["local"]["verdict"], r["cloud"]["verdict"]) for r in rows)
    agree = sum(v for (a, b), v in pairs.items() if a == b)
    empty = [r for r in rows if r["request"]["facts"].get("n_facts", 0) == 0]
    rep = {"n": len(rows), "agree": agree, "agree_pct": round(100 * agree / len(rows), 1),
           "pairs_local_cloud": {f"{a}|{b}": v for (a, b), v in sorted(pairs.items(), key=str)},
           "local_verdicts": dict(Counter(r["local"]["verdict"] for r in rows)),
           "cloud_verdicts": dict(Counter(r["cloud"]["verdict"] for r in rows)),
           "empty_view": {"n": len(empty), "local": dict(Counter(r["local"]["verdict"] for r in empty)),
                          "cloud": dict(Counter(r["cloud"]["verdict"] for r in empty))},
           "cloud_cost_per_judgement": round(sum(r["cloud"]["cost_usd"] for r in rows) / len(rows), 6),
           "tokens": {"local_in": round(sum(r["local"]["tokens_in"] for r in rows) / len(rows), 1),
                      "cloud_in": round(sum(r["cloud"]["tokens_in"] for r in rows) / len(rows), 1)}}
    (OUT / f"report{_sfx()}.json").write_text(json.dumps(rep, indent=1), encoding="utf-8")
    print(json.dumps(rep, indent=1))
    # review sheet: 25 disagreements + 15 agreements (random, fixed seed)
    rng = random.Random(7)
    dis = [r for r in rows if r["local"]["verdict"] != r["cloud"]["verdict"]]
    agr = [r for r in rows if r["local"]["verdict"] == r["cloud"]["verdict"]]
    pick = rng.sample(dis, min(25, len(dis))) + rng.sample(agr, min(15, len(agr)))
    with (OUT / f"review{_sfx()}.md").open("w", encoding="utf-8") as f:
        for i, r in enumerate(pick, 1):
            req = JudgeRequest.from_dict(r["request"])
            from ctm.judge.prompt import SYSTEMS  # noqa: F401  (the review shows the user message only)
            f.write(f"## {i}. {req.criterion_id} ({req.criterion_kind})\n\n```\n{user_message(req)}\n```\n\n")
            f.write(f"- local: {r['local']['verdict']} ({r['local']['confidence']}) {r['local']['evidence']}\n")
            f.write(f"- cloud: {r['cloud']['verdict']} ({r['cloud']['confidence']}) {r['cloud']['evidence']}\n\n")


def cmd_empty(args) -> None:
    """Every criterion that ever got an empty-view request, asked once with an empty view (both tiers)."""
    import csv

    from ctm.convert.llm import SpendGuard
    from ctm.judge.clients import CloudClient, LocalClient
    from ctm.judge.contract import JudgeRequest

    crit = {json.loads(x)["criterion_id"]: json.loads(x) for x in
            (ROOT / "data/processed/rules/pilot_v2/criteria_rules.jsonl").read_text(encoding="utf-8").splitlines()}
    rows = [r for r in csv.DictReader((ROOT / "data/processed/judge/r4/per_criterion.csv").open(encoding="utf-8"))
            if int(r["empty_view_requests"]) > 0]
    reqs = []
    for i, r in enumerate(rows):
        c = crit[r["criterion_id"]]
        view = {"as_of": "2021-06-01T00:00:00Z", "patient": {"sex": "F" if i % 2 else "M", "age_years": 58},
                "deceased_at": None, "patterns": c.get("text_depends_on", []), "n_facts": 0, "items": []}
        reqs.append(JudgeRequest(f"empty-{i}", "synthetic", c["nct_id"], c["criterion_id"], c["text"],
                                 c["polarity"] if c["polarity"] in ("inclusion", "exclusion") else "inclusion",
                                 0, "empty", view))
    loc = LocalClient(prompt_version=PV).ask_many(reqs, concurrency=4)
    cl = CloudClient(SpendGuard(LEDGER, args.max_usd), purpose="judge:empty", prompt_version=PV)
    cld = cl.ask_batch(reqs)
    out = []
    for r, a, b, row in zip(reqs, loc, cld, rows):
        out.append({"criterion_id": r.criterion_id, "kind": r.criterion_kind, "text": r.criterion_text,
                    "empty_requests": int(row["empty_view_requests"]), "local": a.verdict, "cloud": b.verdict,
                    "cloud_evidence": b.evidence})
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / f"empty_views{_sfx()}.json").write_text(json.dumps(out, indent=1, ensure_ascii=False), encoding="utf-8")
    for kind in ("inclusion", "exclusion"):
        sub = [o for o in out if o["kind"] == kind]
        w = sum(o["empty_requests"] for o in sub)
        print(kind, len(sub), "criteria;", w, "requests; local", dict(Counter(o["local"] for o in sub)),
              "cloud", dict(Counter(o["cloud"] for o in sub)),
              "cloud weighted", dict(Counter({v: sum(o["empty_requests"] for o in sub if o["cloud"] == v)
                                              for v in ("met", "not_met", "unknown")})))
    print(f"judge ledger ${cl.guard.total():.4f}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--prompt-version", default="judge-v1")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("run")
    p.add_argument("--n", type=int, default=200)
    p.add_argument("--max-usd", type=float, required=True)
    p.add_argument("--mode", choices=("batch", "ordinary"), default="batch")
    sub.add_parser("report")
    p = sub.add_parser("cloud")
    p.add_argument("--model", default="claude-haiku-5-5", choices=("claude-sonnet-5-5", "claude-haiku-5-5"))
    p.add_argument("--max-usd", type=float, required=True)
    p.add_argument("--thinking", choices=("off", "adaptive"), default="off")
    p.add_argument("--effort", default="low")
    p.add_argument("--max-tokens", type=int, default=300)
    p = sub.add_parser("empty")
    p.add_argument("--max-usd", type=float, required=True)
    args = ap.parse_args()
    global PV
    PV = args.prompt_version
    {"run": cmd_run, "report": cmd_report, "empty": cmd_empty, "cloud": cmd_cloud}[args.cmd](args)


if __name__ == "__main__":
    main()
