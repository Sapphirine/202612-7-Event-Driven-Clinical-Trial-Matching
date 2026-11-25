"""Judge accuracy on TrialGPT's 1,015 criterion-level expert annotations (free-text patient notes).

    python scripts/judge_trialgpt.py prepare
    python scripts/judge_trialgpt.py local   [--concurrency 4] [--samples 0]   # Ollama qwen3, resumable
    python scripts/judge_trialgpt.py cloud   --max-usd 8 [--mode batch]        # Sonnet 5.5, resumable
    python scripts/judge_trialgpt.py cloud   --max-usd 2.9 --model claude-haiku-5-5 [--split test]
                                             # Haiku 5.5 -> cloud{_pv}_haiku.jsonl (analysis: scripts/judge_haiku.py)
    python scripts/judge_trialgpt.py analyze                                    # dev: choose policy; test: report

One annotation (id 883) has an empty criterion text and is dropped too (1,005 rows are scored).
Label mapping (expert_eligibility -> verdict of the criterion text):
  inclusion: included -> met, not included -> not_met, not enough information -> unknown,
             not applicable -> dropped (9 rows; the criterion does not apply to the patient)
  exclusion: excluded -> met, not excluded -> not_met, not enough information -> unknown,
             not applicable -> not_met (the exclusion does not apply, so the patient is not excluded)
Split: by patient (seed 6893), 40% of patients dev, 60% test.
Outputs: data/processed/judge/trialgpt/{requests.jsonl, local.jsonl, local_samples.jsonl, cloud.jsonl, report.json}
"""
from __future__ import annotations

import argparse
import json
import random
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ctm.judge.contract import JudgeRequest  # noqa: E402

OUT = ROOT / "data" / "processed" / "judge" / "trialgpt"
SRC = ROOT / "data" / "raw" / "eval" / "trialgpt_criterion_annotations" / "train-00000-of-00001.parquet"
LEDGER = ROOT / "data" / "processed" / "judge" / "spend_ledger.jsonl"
SEED = 6893

MAP = {
    ("inclusion", "included"): "met", ("inclusion", "not included"): "not_met",
    ("inclusion", "not enough information"): "unknown", ("inclusion", "not applicable"): None,
    ("exclusion", "excluded"): "met", ("exclusion", "not excluded"): "not_met",
    ("exclusion", "not enough information"): "unknown", ("exclusion", "not applicable"): "not_met",
}


PV = "judge-v1"


def _sfx() -> str:
    return "" if PV == "judge-v1" else "_" + PV


def _rj(p: Path) -> list[dict]:
    return [json.loads(x) for x in p.read_text(encoding="utf-8").splitlines() if x.strip()] if p.exists() else []


def cmd_prepare(args) -> None:
    import hashlib

    import pandas as pd

    OUT.mkdir(parents=True, exist_ok=True)
    d = pd.read_parquet(SRC)
    pats = sorted(d.patient_id.unique())
    rng = random.Random(SEED)
    rng.shuffle(pats)
    n_dev = round(0.4 * len(pats))
    dev = set(pats[:n_dev])
    rows = []
    for r in d.itertuples():
        gold = MAP[(r.criterion_type, r.expert_eligibility)]
        if not isinstance(r.criterion_text, str) or not r.criterion_text.strip():
            gold = None  # one annotation has an empty criterion text
        gpt4 = MAP[(r.criterion_type, r.gpt4_eligibility)] if (r.criterion_type, r.gpt4_eligibility) in MAP else None
        note_hash = hashlib.sha1(r.note.encode()).hexdigest()
        rows.append({"request_id": f"tg{r.annotation_id:04d}", "patient_id": r.patient_id, "trial_id": r.trial_id,
                     "criterion_id": f"{r.trial_id}:{r.criterion_type[:3]}:{r.annotation_id}",
                     "criterion_text": r.criterion_text if isinstance(r.criterion_text, str) else "", "criterion_kind": r.criterion_type, "ts": 0,
                     "facts_hash": note_hash, "facts": {"note": r.note},
                     "gold": gold, "expert_label": r.expert_eligibility, "gpt4": gpt4,
                     "split": "dev" if r.patient_id in dev else "test"})
    with (OUT / "requests.jsonl").open("w", encoding="utf-8") as f:
        for x in rows:
            f.write(json.dumps(x, ensure_ascii=False) + "\n")
    c = Counter((x["split"], x["gold"]) for x in rows)
    print(f"{len(rows)} rows, {len(dev)} dev patients / {len(pats) - len(dev)} test; {dict(c)}")


def _reqs() -> list[dict]:
    return _rj(OUT / "requests.jsonl")


def cmd_local(args) -> None:
    from ctm.judge.clients import LocalClient

    rows = [r for r in _reqs() if (r["gold"] is not None or args.all) and (not args.split or r["split"] == args.split)]
    out = OUT / (f"local_samples{_sfx()}.jsonl" if args.samples else f"local{_sfx()}.jsonl")
    done = {(x["request_id"], x.get("sample", 0)) for x in _rj(out)}
    cl = LocalClient(prompt_version=PV)
    jobs = []
    for r in rows:
        if args.samples:
            for k in range(args.samples):
                if (r["request_id"], k) not in done:
                    jobs.append((r, k))
        elif (r["request_id"], 0) not in done:
            jobs.append((r, 0))
    print(f"{len(jobs)} local calls to do")
    from concurrent.futures import ThreadPoolExecutor

    def one(job):
        r, k = job
        req = JudgeRequest.from_dict(r)
        rep = cl.ask(req, temperature=0.7 if args.samples else 0.0, seed=1000 + k if args.samples else None)
        return {"request_id": r["request_id"], "sample": k, "verdict": rep.verdict, "confidence": rep.confidence,
                "p_verdict": rep.signal.get("p_verdict"), "verdict_prob": rep.signal.get("verdict_prob"),
                "evidence": rep.evidence, "latency_ms": rep.latency_ms, "tokens_in": rep.tokens_in,
                "tokens_out": rep.tokens_out, "error": rep.error}

    with out.open("a", encoding="utf-8") as f, ThreadPoolExecutor(max_workers=args.concurrency) as ex:
        for i, rec in enumerate(ex.map(one, jobs), 1):
            f.write(json.dumps(rec) + "\n")
            if i % 100 == 0:
                f.flush()
                print(f"  {i}/{len(jobs)}", flush=True)


def cmd_cloud(args) -> None:
    from ctm.convert.llm import SpendGuard
    from ctm.judge.clients import CloudClient

    rows = [r for r in _reqs() if r["gold"] is not None and (not args.split or r["split"] == args.split)]
    msfx = "" if args.model == "claude-sonnet-5-5" else "_" + args.model.split("-")[1]
    if args.thinking == "adaptive":
        msfx += f"_think-{args.effort}"
    out = OUT / f"cloud{_sfx()}{msfx}.jsonl"
    done = {x["request_id"] for x in _rj(out)}
    rows = [r for r in rows if r["request_id"] not in done]
    if args.limit:
        rows = rows[: args.limit]
    guard = SpendGuard(LEDGER, args.max_usd)
    cl = CloudClient(guard, purpose="judge:trialgpt" + msfx.replace("_", ":"), prompt_version=PV, model=args.model,
                     thinking=args.thinking, effort=args.effort, max_tokens=args.max_tokens)
    reqs = [JudgeRequest.from_dict(r) for r in rows]
    print(f"{len(reqs)} cloud calls ({args.mode}); judge ledger ${guard.total():.4f}")
    reps = cl.ask_batch(reqs) if args.mode == "batch" else cl.ask_many(reqs, concurrency=args.concurrency)
    with out.open("a", encoding="utf-8") as f:
        for r, rep in zip(rows, reps):
            f.write(json.dumps({"request_id": r["request_id"], "verdict": rep.verdict, "confidence": rep.confidence,
                                "evidence": rep.evidence, "latency_ms": rep.latency_ms, "tokens_in": rep.tokens_in,
                                "tokens_out": rep.tokens_out, "cost_usd": rep.cost_usd, "mode": args.mode,
                                "model": args.model, "usage": rep.signal.get("usage"),
                                "thinking": args.thinking, "effort": args.effort, "max_tokens": args.max_tokens,
                                "stop_reason": rep.signal.get("stop_reason"), "raw": rep.raw if rep.error else None,
                                "error": rep.error}) + "\n")
    print(f"done; judge ledger ${guard.total():.4f}")


# ------------------------------------------------------------------------------------------- analysis

V = ("met", "not_met", "unknown")


def metrics(pairs: list[tuple[str, str, str]]) -> dict:
    """pairs: (gold, pred, kind)."""
    n = len(pairs)
    acc = sum(g == p for g, p, _ in pairs) / n if n else None
    per = {}
    for v in V:
        tp = sum(1 for g, p, _ in pairs if g == v and p == v)
        pp = sum(1 for _, p, _ in pairs if p == v)
        gp = sum(1 for g, _, _ in pairs if g == v)
        per[v] = {"precision": round(tp / pp, 3) if pp else None, "recall": round(tp / gp, 3) if gp else None,
                  "n_gold": gp, "n_pred": pp}
    # wrongly ruling out: the answer fails the criterion for the trial while the experts did not:
    #   inclusion predicted not_met (gold met/unknown), exclusion predicted met (gold not_met/unknown)
    rule_out = [(g, p, k) for g, p, k in pairs if (k == "inclusion" and p == "not_met") or (k == "exclusion" and p == "met")]
    wrong_out = [x for x in rule_out if not ((x[2] == "inclusion" and x[0] == "not_met") or (x[2] == "exclusion" and x[0] == "met"))]
    # wrongly satisfied: answer says the criterion is satisfied for the trial (inclusion met / exclusion not_met)
    sat = [(g, p, k) for g, p, k in pairs if (k == "inclusion" and p == "met") or (k == "exclusion" and p == "not_met")]
    wrong_sat = [x for x in sat if not ((x[2] == "inclusion" and x[0] == "met") or (x[2] == "exclusion" and x[0] == "not_met"))]
    return {"n": n, "accuracy": round(acc, 4) if acc is not None else None, "per_class": per,
            "wrong_rule_out": len(wrong_out), "wrong_rule_out_rate": round(len(wrong_out) / n, 4) if n else None,
            "rule_out_precision": round(1 - len(wrong_out) / len(rule_out), 3) if rule_out else None,
            "wrong_satisfied": len(wrong_sat), "wrong_satisfied_rate": round(len(wrong_sat) / n, 4) if n else None,
            "satisfied_precision": round(1 - len(wrong_sat) / len(sat), 3) if sat else None,
            "confusion": {f"{g}->{p}": c for (g, p), c in sorted(Counter((g, p) for g, p, _ in pairs).items())}}


def tiered(rows, loc, cld, signal: str, thr: float, esc_verdicts=()) -> tuple[list, float]:
    pairs, n_esc = [], 0
    for r in rows:
        lo = loc.get(r["request_id"])
        cl = cld.get(r["request_id"])
        if lo is None or cl is None:
            continue
        if lo["verdict"] is None:
            trust = False
        elif lo["verdict"] in esc_verdicts:
            trust = False
        elif "rule_out" in esc_verdicts and ((r["criterion_kind"] == "exclusion" and lo["verdict"] == "met")
                                            or (r["criterion_kind"] == "inclusion" and lo["verdict"] == "not_met")):
            trust = False
        else:
            s = lo.get(signal) if signal != "agree" else lo.get("agree")
            if s is None:
                s = lo["confidence"]
            trust = s >= thr
        if trust:
            pairs.append((r["gold"], lo["verdict"], r["criterion_kind"]))
        else:
            n_esc += 1
            pairs.append((r["gold"], cl["verdict"] or "unknown", r["criterion_kind"]))
    return pairs, n_esc / max(1, len(pairs))


def cmd_analyze(args) -> None:
    rows = [r for r in _reqs() if r["gold"] is not None]
    loc = {x["request_id"]: x for x in _rj(OUT / f"local{_sfx()}.jsonl")}
    cld = {x["request_id"]: x for x in _rj(OUT / f"cloud{_sfx()}.jsonl")}
    samples = defaultdict(list)
    for x in _rj(OUT / f"local_samples{_sfx()}.jsonl"):
        samples[x["request_id"]].append(x["verdict"])
    for rid, lo in loc.items():  # agreement of the greedy answer with k sampled answers
        s = samples.get(rid)
        if s:
            lo["agree"] = sum(v == lo["verdict"] for v in s) / len(s)
    rep: dict = {"mapping": {f"{k[0]}|{k[1]}": v for k, v in MAP.items()}}
    for split in ("dev", "test"):
        rs = [r for r in rows if r["split"] == split]
        rep[split] = {"n": len(rs), "gold": dict(Counter(r["gold"] for r in rs)),
                      "local": metrics([(r["gold"], (loc[r["request_id"]]["verdict"] or "unknown"), r["criterion_kind"])
                                        for r in rs if r["request_id"] in loc]),
                      "cloud": metrics([(r["gold"], (cld[r["request_id"]]["verdict"] or "unknown"), r["criterion_kind"])
                                        for r in rs if r["request_id"] in cld]),
                      "gpt4_trialgpt": metrics([(r["gold"], r["gpt4"] or "unknown", r["criterion_kind"]) for r in rs])}
    # policy search on dev
    dev = [r for r in rows if r["split"] == "dev"]
    cands = []
    for signal in ("p_verdict", "confidence", "agree"):
        for thr in (0.5, 0.6, 0.7, 0.8, 0.85, 0.9, 0.95, 0.97, 0.99, 1.0):
            for ev in ((), ("met",), ("not_met",), ("rule_out",)):
                pairs, er = tiered(dev, loc, cld, signal, thr, ev)
                if not pairs:
                    continue
                m = metrics(pairs)
                cands.append({"signal": signal, "threshold": thr, "escalate_verdicts": list(ev), "escalation": round(er, 3),
                              "accuracy": m["accuracy"], "wrong_rule_out_rate": m["wrong_rule_out_rate"],
                              "wrong_satisfied_rate": m["wrong_satisfied_rate"]})
    rep["dev_policy_search"] = sorted(cands, key=lambda c: (-c["accuracy"], c["escalation"]))
    cloud_dev = rep["dev"]["cloud"]["accuracy"] or 0
    # chosen: cheapest policy (lowest escalation) whose dev accuracy is within 1 point of the cloud alone
    ok = [c for c in cands if c["accuracy"] >= cloud_dev - 0.01]
    chosen = min(ok, key=lambda c: (c["escalation"], -c["accuracy"])) if ok else max(cands, key=lambda c: c["accuracy"])
    rep["chosen_policy"] = chosen
    test = [r for r in rows if r["split"] == "test"]
    pairs, er = tiered(test, loc, cld, chosen["signal"], chosen["threshold"], tuple(chosen["escalate_verdicts"]))
    rep["test"]["tiered"] = {**metrics(pairs), "escalation_rate": round(er, 4)}
    # second selection rule (added after the first run; uses dev only): also keep wrongly ruling out
    # at most 0.5 points above the cloud's dev rate, accuracy at most 1.5 points below the cloud
    wro = rep["dev"]["cloud"]["wrong_rule_out_rate"] or 0
    ok2 = [c for c in cands if c["accuracy"] >= cloud_dev - 0.015 and c["wrong_rule_out_rate"] <= wro + 0.005
           and c["signal"] != "agree"]
    chosen2 = min(ok2, key=lambda c: (c["escalation"], -c["accuracy"])) if ok2 else chosen
    rep["chosen_policy_2"] = chosen2
    pairs3, er3 = tiered(test, loc, cld, chosen2["signal"], chosen2["threshold"], tuple(chosen2["escalate_verdicts"]))
    rep["test"]["tiered_2"] = {**metrics(pairs3), "escalation_rate": round(er3, 4)}
    print("chosen2", chosen2, "test", rep["test"]["tiered_2"]["accuracy"], rep["test"]["tiered_2"]["escalation_rate"],
          rep["test"]["tiered_2"]["wrong_rule_out_rate"], rep["test"]["tiered_2"]["wrong_satisfied_rate"])
    # also a fixed, simple policy for comparison (p_verdict >= 0.9)
    pairs2, er2 = tiered(test, loc, cld, "p_verdict", 0.9)
    rep["test"]["tiered_p0.9"] = {**metrics(pairs2), "escalation_rate": round(er2, 4)}
    # cost and latency
    def stats(xs):
        xs = sorted(xs)
        return {"mean": round(sum(xs) / len(xs), 1), "p50": round(xs[len(xs) // 2], 1),
                "p95": round(xs[int(0.95 * len(xs))], 1)} if xs else None
    rep["latency_ms"] = {"local": stats([x["latency_ms"] for x in loc.values()]),
                         "cloud": stats([x["latency_ms"] for x in cld.values() if x.get("mode") != "batch"])}
    rep["tokens"] = {"local_in_mean": round(sum(x["tokens_in"] for x in loc.values()) / max(1, len(loc)), 1),
                     "local_out_mean": round(sum(x["tokens_out"] for x in loc.values()) / max(1, len(loc)), 1),
                     "cloud_in_mean": round(sum(x["tokens_in"] for x in cld.values()) / max(1, len(cld)), 1),
                     "cloud_out_mean": round(sum(x["tokens_out"] for x in cld.values()) / max(1, len(cld)), 1)}
    cost = defaultdict(list)
    for x in cld.values():
        cost[x.get("mode", "ordinary")].append(x["cost_usd"])
    rep["cloud_cost_per_judgement"] = {m: round(sum(v) / len(v), 6) for m, v in cost.items()}
    rep["prompt_version"] = PV
    (OUT / f"report{_sfx()}.json").write_text(json.dumps(rep, indent=1), encoding="utf-8")
    for split in ("dev", "test"):
        for t in ("local", "cloud", "gpt4_trialgpt"):
            m = rep[split][t]
            print(split, t, m.get("n"), m.get("accuracy"), m.get("wrong_rule_out_rate"), m.get("wrong_satisfied_rate"))
    print("chosen", chosen)
    t = rep["test"]["tiered"]
    print("test tiered", t["accuracy"], t["escalation_rate"], t["wrong_rule_out_rate"], t["wrong_satisfied_rate"])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--prompt-version", default="judge-v1")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("prepare")
    p = sub.add_parser("local")
    p.add_argument("--concurrency", type=int, default=4)
    p.add_argument("--samples", type=int, default=0, help="k sampled answers at temperature 0.7 (agreement signal)")
    p.add_argument("--all", action="store_true")
    p.add_argument("--split", choices=("dev", "test"), default=None)
    p = sub.add_parser("cloud")
    p.add_argument("--max-usd", type=float, required=True)
    p.add_argument("--mode", choices=("batch", "ordinary"), default="batch")
    p.add_argument("--concurrency", type=int, default=4)
    p.add_argument("--limit", type=int, default=0)
    p.add_argument("--model", default="claude-sonnet-5-5", choices=("claude-sonnet-5-5", "claude-haiku-5-5"))
    p.add_argument("--split", choices=("dev", "test"), default=None)
    p.add_argument("--thinking", choices=("off", "adaptive"), default="off")
    p.add_argument("--effort", default="low")
    p.add_argument("--max-tokens", type=int, default=300)
    sub.add_parser("analyze")
    args = ap.parse_args()
    global PV
    PV = args.prompt_version
    {"prepare": cmd_prepare, "local": cmd_local, "cloud": cmd_cloud, "analyze": cmd_analyze}[args.cmd](args)


if __name__ == "__main__":
    main()
