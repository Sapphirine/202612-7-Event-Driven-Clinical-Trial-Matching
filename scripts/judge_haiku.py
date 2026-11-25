"""Claude Haiku 5.5 as a judging tier, on exactly the rows Sonnet 5.5 was measured on.

    python scripts/judge_trialgpt.py --prompt-version judge-v2 cloud --model claude-haiku-5-5 --max-usd 2.9 --split test
    python scripts/judge_trialgpt.py --prompt-version judge-v2 cloud --model claude-haiku-5-5 --max-usd 2.9 --split dev
    python scripts/judge_structured.py --prompt-version judge-v2 cloud --model claude-haiku-5-5 --max-usd 2.9
    python scripts/judge_haiku.py latency --n 30 --max-usd 2.9     # ordinary calls, sequential (not in the scores)
    python scripts/judge_haiku.py analyze                          # -> data/processed/judge/haiku_report.json

No new model calls in ``analyze``. Inputs (prompt judge-v2):
  trialgpt/requests.jsonl, local_judge-v2.jsonl, cloud_judge-v2.jsonl (Sonnet), cloud_judge-v2_haiku.jsonl
  structured/answers_judge-v2.jsonl (local + Sonnet), answers_judge-v2_haiku.jsonl
"""
from __future__ import annotations

import argparse
import json
import math
import random
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

from judge_trialgpt import metrics  # noqa: E402

J = ROOT / "data" / "processed" / "judge"
TG = J / "trialgpt"
ST = J / "structured"
LEDGER = J / "spend_ledger.jsonl"
PV = "judge-v2"
HAIKU, SONNET = "claude-haiku-5-5", "claude-sonnet-5-5"


def _rj(p: Path) -> list[dict]:
    return [json.loads(x) for x in p.read_text(encoding="utf-8").splitlines() if x.strip()] if p.exists() else []


def wilson(k: int, n: int, z: float = 1.96) -> list[float]:
    if n == 0:
        return [float("nan")] * 2
    p = k / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return [round(c - h, 4), round(c + h, 4)]


def mcnemar_exact(b: int, c: int) -> float:
    """Two-sided exact McNemar p-value (binomial test on the discordant pairs)."""
    n = b + c
    if n == 0:
        return 1.0
    k = min(b, c)
    p = sum(math.comb(n, i) for i in range(k + 1)) / 2 ** n
    return min(1.0, 2 * p)


def rule_out(kind: str, v: str | None) -> bool:
    return (kind == "exclusion" and v == "met") or (kind == "inclusion" and v == "not_met")


# --------------------------------------------------------------------------------------------- latency
def cmd_latency(args) -> None:
    from ctm.convert.llm import SpendGuard
    from ctm.judge.clients import CloudClient
    from ctm.judge.contract import JudgeRequest

    rows = [r for r in _rj(TG / "requests.jsonl") if r["gold"] is not None and r["split"] == args.split]
    rows = random.Random(args.seed).sample(rows, args.n)
    tag = "" if args.thinking == "off" else f"_think-{args.effort}"
    cl = CloudClient(SpendGuard(LEDGER, args.max_usd), purpose="judge:latency:haiku" + tag.replace("_", ":"),
                     prompt_version=PV, model=HAIKU, thinking=args.thinking, effort=args.effort,
                     max_tokens=args.max_tokens)
    out = J / f"haiku_latency{tag}{args.out_suffix}.jsonl"
    with out.open("a", encoding="utf-8") as f:
        for r in rows:  # sequential: one call at a time, the latency of a single request
            rep = cl.ask(JudgeRequest.from_dict(r))
            f.write(json.dumps({"request_id": r["request_id"], "verdict": rep.verdict, "latency_ms": rep.latency_ms,
                                "cost_usd": rep.cost_usd, "usage": rep.signal.get("usage"), "error": rep.error,
                                "stop_reason": rep.signal.get("stop_reason"), "split": args.split}) + "\n")
            f.flush()
            print(r["request_id"], rep.verdict, round(rep.latency_ms), rep.signal.get("usage"), flush=True)
    print(f"judge ledger ${cl.guard.total():.4f}")


# --------------------------------------------------------------------------------------------- analysis
def pct(xs: list[float], q: float) -> float:
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(q * len(xs)))], 1)


def table(pairs) -> dict:
    m = metrics(pairs)
    n = m["n"]
    k_acc = round(m["accuracy"] * n)
    unk = sum(1 for _, p, _ in pairs if p == "unknown")
    return {"n": n, "accuracy": m["accuracy"], "accuracy_ci95": wilson(k_acc, n),
            "wrong_rule_out_rate": m["wrong_rule_out_rate"], "wrong_rule_out_ci95": wilson(m["wrong_rule_out"], n),
            "wrong_satisfied_rate": m["wrong_satisfied_rate"], "wrong_satisfied_ci95": wilson(m["wrong_satisfied"], n),
            "unknown_rate": round(unk / n, 4), "unknown_ci95": wilson(unk, n),
            "rule_out_precision": m["rule_out_precision"], "confusion": m["confusion"]}


def calibration(rows, ans) -> list[dict]:
    bins = [(0, 0.6), (0.6, 0.75), (0.75, 0.85), (0.85, 0.95), (0.95, 1.01)]
    out = []
    for lo, hi in bins:
        sel = [r for r in rows if r["request_id"] in ans and ans[r["request_id"]]["verdict"]
               and lo <= (ans[r["request_id"]]["confidence"] or 0) < hi]
        if sel:
            ok = sum(ans[r["request_id"]]["verdict"] == r["gold"] for r in sel)
            out.append({"confidence": f"[{lo}, {min(hi, 1.0)}]", "n": len(sel), "accuracy": round(ok / len(sel), 3),
                        "mean_confidence": round(sum(ans[r["request_id"]]["confidence"] for r in sel) / len(sel), 3)})
    return out


def policies(rows, loc, son, hai, cost) -> dict:
    """Per-row policy simulation. cost: US$ per request by tier (batch prices, measured)."""
    res = {}

    def run(name, pick):
        pairs, n_esc, usd = [], 0, 0.0
        for r in rows:
            v, esc, c = pick(r)
            pairs.append((r["gold"], v or "unknown", r["criterion_kind"]))
            n_esc += esc
            usd += c
        m = table(pairs)
        m["escalated"] = round(n_esc / len(rows), 4)
        m["usd_per_1000"] = round(1000 * usd / len(rows), 3)
        res[name] = m

    rid = lambda r: r["request_id"]  # noqa: E731
    run("a_haiku_only", lambda r: (hai[rid(r)]["verdict"], 0, cost["haiku"]))

    def b(r):
        h = hai[rid(r)]
        if h["verdict"] is None or rule_out(r["criterion_kind"], h["verdict"]):
            return son[rid(r)]["verdict"], 1, cost["haiku"] + cost["sonnet"]
        return h["verdict"], 0, cost["haiku"]
    run("b_haiku_then_sonnet_on_rule_out", b)
    for thr in (0.7, 0.8, 0.9):
        def c(r, thr=thr):
            h = hai[rid(r)]
            if h["verdict"] is None or (h["confidence"] or 0) < thr:
                return son[rid(r)]["verdict"], 1, cost["haiku"] + cost["sonnet"]
            return h["verdict"], 0, cost["haiku"]
        run(f"c_haiku_then_sonnet_if_confidence_below_{thr}", c)

    def d(r):
        lo = loc[rid(r)]
        if lo["verdict"] is None or rule_out(r["criterion_kind"], lo["verdict"]):
            return hai[rid(r)]["verdict"], 1, cost["haiku"]
        return lo["verdict"], 0, 0.0
    run("d_local_then_haiku_on_rule_out", d)

    def d2(r):
        lo = loc[rid(r)]
        if lo["verdict"] is None or rule_out(r["criterion_kind"], lo["verdict"]):
            return son[rid(r)]["verdict"], 1, cost["sonnet"]
        return lo["verdict"], 0, 0.0
    run("ref_local_then_sonnet_on_rule_out", d2)
    run("ref_sonnet_only", lambda r: (son[rid(r)]["verdict"], 0, cost["sonnet"]))
    run("ref_local_only", lambda r: (loc[rid(r)]["verdict"], 0, 0.0))
    return res


def cmd_analyze(args) -> None:
    rq = [r for r in _rj(TG / "requests.jsonl") if r["gold"] is not None]
    loc = {x["request_id"]: x for x in _rj(TG / f"local_{PV}.jsonl")}
    son = {x["request_id"]: x for x in _rj(TG / f"cloud_{PV}.jsonl")}
    hai = {x["request_id"]: x for x in _rj(TG / f"cloud_{PV}_haiku.jsonl")}
    rep: dict = {"prompt_version": PV, "trialgpt": {}}
    cost = {"haiku": sum(x["cost_usd"] for x in hai.values()) / max(1, len(hai)),
            "sonnet": sum(x["cost_usd"] for x in son.values()) / max(1, len(son))}
    for split in ("test", "dev"):
        rows = [r for r in rq if r["split"] == split and r["request_id"] in hai]
        if not rows:
            continue
        both = Counter()
        for r in rows:
            hk = (hai[r["request_id"]]["verdict"] or "unknown") == r["gold"]
            sk = (son[r["request_id"]]["verdict"] or "unknown") == r["gold"]
            both[("H" if hk else "-") + ("S" if sk else "-")] += 1
        sec = {
            "n": len(rows),
            "haiku": table([(r["gold"], hai[r["request_id"]]["verdict"] or "unknown", r["criterion_kind"]) for r in rows]),
            "sonnet": table([(r["gold"], son[r["request_id"]]["verdict"] or "unknown", r["criterion_kind"]) for r in rows]),
            "local": table([(r["gold"], loc[r["request_id"]]["verdict"] or "unknown", r["criterion_kind"]) for r in rows]),
            "paired": {"both_right": both["HS"], "only_haiku_right": both["H-"], "only_sonnet_right": both["-S"],
                       "both_wrong": both["--"], "mcnemar_exact_p": round(mcnemar_exact(both["H-"], both["-S"]), 4),
                       "same_verdict": sum(1 for r in rows if hai[r["request_id"]]["verdict"] == son[r["request_id"]]["verdict"])},
            "haiku_calibration": calibration(rows, hai),
            "sonnet_calibration": calibration(rows, son),
            "haiku_errors": sum(1 for r in rows if hai[r["request_id"]]["error"]),
            "policies": policies(rows, loc, son, hai, cost),
        }
        rep["trialgpt"][split] = sec
    # thresholds fixed before the run
    t = rep["trialgpt"].get("test")
    if t:
        rep["decision"] = {"rule": "Haiku about as good as Sonnet iff test accuracy >= 0.810 AND wrong rule-outs <= 0.030",
                           "accuracy": t["haiku"]["accuracy"], "wrong_rule_out_rate": t["haiku"]["wrong_rule_out_rate"],
                           "accuracy_met": t["haiku"]["accuracy"] >= 0.810,
                           "wrong_rule_out_met": t["haiku"]["wrong_rule_out_rate"] <= 0.030}
    # structured
    srows = _rj(ST / f"answers_{PV}.jsonl")
    sh = {x["request_id"]: x for x in _rj(ST / f"answers_{PV}_haiku.jsonl")}
    if sh:
        trip = Counter()
        pair = Counter()
        ro = {"sonnet_rule_out": 0, "haiku_rule_out": 0, "both_rule_out": 0, "either_rule_out": 0}
        lro = {"local_rule_out": 0, "haiku_agrees_rule_out": 0, "sonnet_agrees_rule_out": 0}
        for r in srows:
            req = r["request"]
            k = req["criterion_kind"]
            lv, sv, hv = r["local"]["verdict"], r["cloud"]["verdict"], sh[req["request_id"]]["verdict"]
            trip["all_three" if lv == sv == hv else "local=sonnet" if lv == sv else "local=haiku" if lv == hv
                 else "sonnet=haiku" if sv == hv else "all_differ"] += 1
            pair[f"{sv}|{hv}"] += 1
            s_ro, h_ro = rule_out(k, sv), rule_out(k, hv)
            ro["sonnet_rule_out"] += s_ro
            ro["haiku_rule_out"] += h_ro
            ro["both_rule_out"] += s_ro and h_ro
            ro["either_rule_out"] += s_ro or h_ro
            if rule_out(k, lv):
                lro["local_rule_out"] += 1
                lro["haiku_agrees_rule_out"] += h_ro
                lro["sonnet_agrees_rule_out"] += s_ro
        n = len(srows)
        hv_ok = [x for x in sh.values()]
        rep["structured"] = {
            "n": n, "three_way": dict(trip),
            "haiku_sonnet_agree": sum(v for kk, v in pair.items() if kk.split("|")[0] == kk.split("|")[1]),
            "local_sonnet_agree": sum(1 for r in srows if r["local"]["verdict"] == r["cloud"]["verdict"]),
            "local_haiku_agree": sum(1 for r in srows if r["local"]["verdict"] == sh[r["request"]["request_id"]]["verdict"]),
            "sonnet_by_haiku": dict(sorted(pair.items())),
            "rule_out": ro, "on_local_rule_outs": lro,
            "haiku_verdicts": dict(Counter(x["verdict"] for x in hv_ok)),
            "sonnet_verdicts": dict(Counter(r["cloud"]["verdict"] for r in srows)),
            "haiku_usd_per_request_batch": round(sum(x["cost_usd"] for x in hv_ok) / n, 7),
            "sonnet_usd_per_request_batch": round(sum(r["cloud"]["cost_usd"] for r in srows) / n, 7),
        }
    # cost, cache, speed
    led = [json.loads(x) for x in LEDGER.read_text(encoding="utf-8").splitlines() if x.strip()]
    hl = [x for x in led if x.get("model") == HAIKU]
    by = Counter()
    usd = Counter()
    toks = {}
    for x in hl:
        p = x["purpose"]
        by[p] += 1
        usd[p] += x["usd"]
        t = toks.setdefault(p, Counter())
        for kk, v in x["usage"].items():
            t[kk] += v
    rep["haiku_ledger"] = {p: {"calls": by[p], "usd": round(usd[p], 5), "usd_per_call": round(usd[p] / by[p], 7),
                               "tokens": dict(toks[p]),
                               "cache_read_share_of_input": round(toks[p]["cache_read_input_tokens"] / max(
                                   1, toks[p]["cache_read_input_tokens"] + toks[p]["input_tokens"]
                                   + toks[p]["cache_creation_input_tokens"]), 3)} for p in by}
    rep["haiku_total_usd"] = round(sum(usd.values()), 5)
    lat = _rj(J / "haiku_latency.jsonl")
    if lat:
        xs = [x["latency_ms"] for x in lat if not x["error"]]
        rep["haiku_ordinary_latency_ms"] = {"n": len(xs), "p50": pct(xs, 0.5), "p95": pct(xs, 0.95),
                                            "max": round(max(xs), 1)}
    turn = {}
    for name, d in (("trialgpt", hai), ("structured", sh)):
        lat_b = [x["latency_ms"] for x in d.values()] if d else []
        if lat_b:
            turn[name] = {"batch_wall_s_max": round(max(lat_b) / 1000, 1), "batch_wall_s_min": round(min(lat_b) / 1000, 1)}
    rep["haiku_batch_turnaround"] = turn
    rep["cost_per_request_used_in_policies"] = {k: round(v, 7) for k, v in cost.items()}
    (J / "haiku_report.json").write_text(json.dumps(rep, indent=1), encoding="utf-8")
    print(json.dumps(rep, indent=1)[:12000])


def _paired(rows, a, b) -> dict:
    c = Counter()
    for r in rows:
        ak = (a[r["request_id"]]["verdict"] or "unknown") == r["gold"]
        bk = (b[r["request_id"]]["verdict"] or "unknown") == r["gold"]
        c[("A" if ak else "-") + ("B" if bk else "-")] += 1
    return {"both_right": c["AB"], "only_first_right": c["A-"], "only_second_right": c["-B"], "both_wrong": c["--"],
            "mcnemar_exact_p": round(mcnemar_exact(c["A-"], c["-B"]), 4)}


def _usage_stats(d: dict) -> dict:
    xs = list(d.values())
    out = [x["usage"]["output_tokens"] for x in xs if x.get("usage")]
    return {"n": len(xs), "usd_per_request": round(sum(x["cost_usd"] for x in xs) / len(xs), 7),
            "output_tokens_mean": round(sum(out) / len(out), 1), "output_tokens_max": max(out),
            "stop_reasons": dict(Counter(x.get("stop_reason") for x in xs)),
            "unparseable": sum(1 for x in xs if x.get("error")),
            "batch_wall_s": round(max(x["latency_ms"] for x in xs) / 1000, 1)}


def cmd_think(args) -> None:
    """Haiku with adaptive thinking: dev choice (low vs medium), then the chosen one on test (once)."""
    rq = [r for r in _rj(TG / "requests.jsonl") if r["gold"] is not None]
    loc = {x["request_id"]: x for x in _rj(TG / f"local_{PV}.jsonl")}
    son = {x["request_id"]: x for x in _rj(TG / f"cloud_{PV}.jsonl")}
    off = {x["request_id"]: x for x in _rj(TG / f"cloud_{PV}_haiku.jsonl")}
    th = {e: {x["request_id"]: x for x in _rj(TG / f"cloud_{PV}_haiku_think-{e}.jsonl")} for e in ("low", "medium")}
    rep: dict = {"dev": {}, "test": {}}
    dev = [r for r in rq if r["split"] == "dev"]
    tab = lambda d, rows: table([(r["gold"], d[r["request_id"]]["verdict"] or "unknown", r["criterion_kind"])  # noqa: E731
                                 for r in rows])
    rep["dev"]["haiku_off"] = tab(off, dev)
    rep["dev"]["sonnet"] = tab(son, dev)
    cands = []
    for e, d in th.items():
        rows = [r for r in dev if r["request_id"] in d]
        if len(rows) != len(dev):
            continue
        m = tab(d, rows)
        m["usage"] = _usage_stats({k: v for k, v in d.items() if k in {r["request_id"] for r in dev}})
        rep["dev"][f"haiku_think_{e}"] = m
        cands.append((-m["accuracy"], m["wrong_rule_out_rate"], m["usage"]["usd_per_request"], e))
    if cands:
        choice = sorted(cands)[0][3]
        rep["choice"] = {"effort": choice, "rule": "highest dev accuracy; ties: fewer wrong rule-outs, then cost",
                         "candidates": [{"effort": c[3], "dev_accuracy": -c[0], "dev_wrong_rule_out": c[1],
                                         "usd_per_request": c[2]} for c in sorted(cands)]}
        print("CHOICE (dev only):", json.dumps(rep["choice"]))
    test = [r for r in rq if r["split"] == "test"]
    for e, d in th.items():
        rows = [r for r in test if r["request_id"] in d]
        if not rows:
            continue
        hk = f"haiku_think_{e}"
        t = {hk: tab(d, rows), "haiku_off": tab(off, rows), "sonnet": tab(son, rows), "local": tab(loc, rows),
             "paired_vs_sonnet": _paired(rows, d, son), "paired_vs_haiku_off": _paired(rows, d, off),
             "calibration": calibration(rows, d),
             "usage": _usage_stats({k: v for k, v in d.items() if k in {r["request_id"] for r in rows}})}
        moved = Counter()
        for r in rows:
            o, n = off[r["request_id"]]["verdict"] or "unknown", d[r["request_id"]]["verdict"] or "unknown"
            if o == "unknown" and n != "unknown":
                moved[f"off unknown -> {n} ({'right' if n == r['gold'] else 'wrong'})"] += 1
            if o != "unknown" and n == "unknown":
                moved[f"off {o} -> unknown ({'right' if r['gold'] == 'unknown' else 'wrong'})"] += 1
        t["unknown_moves"] = dict(moved)
        cost = {"haiku": t["usage"]["usd_per_request"], "sonnet": sum(x["cost_usd"] for x in son.values()) / len(son)}
        t["policies"] = policies(rows, loc, son, d, cost)
        t["decision"] = {"accuracy": t[hk]["accuracy"], "wrong_rule_out_rate": t[hk]["wrong_rule_out_rate"],
                         "accuracy_met": t[hk]["accuracy"] >= 0.810, "wrong_rule_out_met": t[hk]["wrong_rule_out_rate"] <= 0.030}
        rep["test"][e] = t
    lat = {}
    for p in sorted(J.glob("haiku_latency_think-*.jsonl")):
        xs = [json.loads(x) for x in p.read_text(encoding="utf-8").splitlines() if x.strip()]
        ls = [x["latency_ms"] for x in xs if not x["error"]]
        out = [x["usage"]["output_tokens"] for x in xs]
        lat[p.stem] = {"n": len(xs), "p50": pct(ls, 0.5), "p95": pct(ls, 0.95), "max": round(max(ls), 1),
                       "usd_per_call_ordinary": round(sum(x["cost_usd"] for x in xs) / len(xs), 7),
                       "output_tokens_mean": round(sum(out) / len(out), 1),
                       "stop_reasons": dict(Counter(x.get("stop_reason") for x in xs))}
    rep["ordinary_calls"] = lat
    st = {}
    for p in sorted(ST.glob(f"answers_{PV}_haiku_think-*.jsonl")):
        xs = _rj(p)
        st[p.stem] = {"n": len(xs), "usd_per_request_batch": round(sum(x["cost_usd"] for x in xs) / len(xs), 7),
                      "stop_reasons": dict(Counter(x.get("stop_reason") for x in xs))}
    rep["structured"] = st
    (J / "haiku_think_report.json").write_text(json.dumps(rep, indent=1), encoding="utf-8")
    print(json.dumps(rep, indent=1)[:15000])


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("latency")
    p.add_argument("--n", type=int, default=30)
    p.add_argument("--max-usd", type=float, required=True)
    p.add_argument("--split", choices=("dev", "test"), default="test")
    p.add_argument("--seed", type=int, default=55)
    p.add_argument("--thinking", choices=("off", "adaptive"), default="off")
    p.add_argument("--effort", default="low")
    p.add_argument("--max-tokens", type=int, default=300)
    p.add_argument("--out-suffix", default="", help="e.g. _sample10 for the cost-estimate sample")
    sub.add_parser("analyze")
    sub.add_parser("think")
    a = ap.parse_args()
    {"latency": cmd_latency, "analyze": cmd_analyze, "think": cmd_think}[a.cmd](a)


if __name__ == "__main__":
    main()
