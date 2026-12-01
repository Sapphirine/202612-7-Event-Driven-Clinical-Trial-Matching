"""TREC Clinical Trials 2021 ranking with the note-based judge (Haiku 5.5, judge-v2, Batch API).

    python scripts/trec_rank.py check                                  # data on disk, label consistency
    python scripts/trec_rank.py dry-run [--option all|topics:15:6893|strat:10:6893]   # counts + cost, no API
    python scripts/trec_rank.py run --option topics:15:6893 --max-usd <ledger cap> --i-accept-spend   # PAID
    python scripts/trec_rank.py score --option topics:15:6893         # metrics from the stored answers
    python scripts/trec_rank.py score --option topics:20:6893 --scorings ours,ours_then_linear   # other scorings,
                                                                      # written to their own score file

Data (TrialGPT's prepared TREC 2021 files, see docs/setup/01_data.md):
  data/raw/eval/trialgpt_github/dataset/trec_2021/retrieved_trials.json  - per topic: the note and the trials
      TrialGPT-Retrieval returned, grouped by qrel label 0/1/2, with the 2021 criteria text. This is the
      candidate set TrialGPT ranks; its labels are the official qrels (checked by ``check``).
  data/raw/eval/trec_ct_2021_nist/qrels2021.txt (official qrels, for the check)
Criteria: the 2021 text in retrieved_trials.json, split like TrialGPT (paragraphs separated by a blank
line; header lines and pieces shorter than 5 characters dropped). Not our 2026 registry split: the qrels
were judged against the 2021 versions, and many trials changed or closed since.

One request = one criterion of one trial for one topic note (prompt judge-v2, note given as ``facts.note``).
Identical (criterion text, note, kind) are asked once. Aggregation and metrics: ``ctm.judge.ranking``.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import random
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ctm.judge.contract import JudgeRequest  # noqa: E402
from ctm.judge.prompt import SYSTEMS, user_message  # noqa: E402

RET = ROOT / "data/raw/eval/trialgpt_github/dataset/trec_2021/retrieved_trials.json"
NIST = ROOT / "data/raw/eval/trec_ct_2021_nist/qrels2021.txt"
OUT = ROOT / "data/processed/judge/trec2021"
J = ROOT / "data/processed/judge"
HAIKU = "claude-haiku-5-5"
# Haiku 5.5 rate card (prompts <= 100K tokens), US$ per million tokens; Batch API halves all
PRICE = {"in": 0.10, "out": 0.50, "cr": 0.01, "cw5m": 0.125}
BATCH = 0.5
PREFIX_TOKENS = 766   # cached system prompt (measured: cache_read_input_tokens per call)
DEFAULT_SCORINGS = "trialgpt_linear,ours"   # what ``score`` has always reported


def split_criteria(text: str, kind: str) -> list[str]:
    """TrialGPT's ``parse_criteria`` (trialgpt_matching/TrialGPT.py, checked): split on blank lines, strip, drop
    any piece that contains "inclusion criteria" OR "exclusion criteria" (case-insensitive, in either section),
    then drop pieces shorter than 5 characters; numbering from 0 per section over the kept pieces."""
    out = []
    for c in (text or "").split("\n\n"):
        c = c.strip()
        low = c.lower()
        if "inclusion criteria" in low or "exclusion criteria" in low:
            continue
        if len(c) < 5:
            continue
        out.append(c)
    return out


def load_topics() -> list[dict]:
    return json.loads(RET.read_text(encoding="utf-8"))


def pairs_for(option: str, topics: list[dict]) -> list[tuple[dict, dict, int]]:
    """(topic, trial, label) for an option: all | topics:N:seed | strat:M:seed (M trials per label per topic)."""
    allp = [(t, tr, int(lab)) for t in topics for lab in ("0", "1", "2") for tr in t[lab]]
    if option == "all":
        return allp
    kind, n, seed = option.split(":")
    n, rng = int(n), random.Random(int(seed))
    if kind == "topics":
        keep = set(rng.sample(sorted(t["patient_id"] for t in topics), n))
        return [p for p in allp if p[0]["patient_id"] in keep]
    if kind == "strat":
        out = []
        for t in sorted(topics, key=lambda x: x["patient_id"]):
            for lab in ("0", "1", "2"):
                trs = sorted(t[lab], key=lambda x: x["NCTID"])
                for tr in rng.sample(trs, min(n, len(trs))):
                    out.append((t, tr, int(lab)))
        return out
    raise SystemExit(f"unknown option {option}")


def requests_for(pairs) -> tuple[list[dict], dict]:
    """All criterion requests of the pairs, and the de-duplicated question count."""
    reqs = []
    seen = set()
    for t, tr, _ in pairs:
        note = t["patient"]
        nh = hashlib.sha1(note.encode()).hexdigest()
        for kind, field in (("inclusion", "inclusion_criteria"), ("exclusion", "exclusion_criteria")):
            for i, c in enumerate(split_criteria(tr.get(field, ""), kind)):
                r = {"request_id": f"{t['patient_id']}|{tr['NCTID']}|{kind[:3]}|{i}", "patient_id": t["patient_id"],
                     "trial_id": tr["NCTID"], "criterion_id": f"{tr['NCTID']}:{kind[:3]}:{i}", "criterion_text": c,
                     "criterion_kind": kind, "ts": 0, "facts_hash": nh, "facts": {"note": note}}
                reqs.append(r)
                seen.add((hashlib.sha1(" ".join(c.split()).encode()).hexdigest(), nh, kind))
    return reqs, {"requests": len(reqs), "distinct_questions": len(seen)}


# ------------------------------------------------------------------------------------------- calibration
def calibrate() -> dict:
    """chars of the user message -> uncached input tokens, and output tokens, from the measured TrialGPT
    note run with exactly this configuration (Haiku 5.5, adaptive thinking, effort low, judge-v2)."""
    tg = {json.loads(x)["request_id"]: json.loads(x) for x in
          (J / "trialgpt/requests.jsonl").read_text(encoding="utf-8").splitlines() if x.strip()}
    xs, ys, outs, usd = [], [], [], []
    for f in ("cloud_judge-v2_haiku_think-low.jsonl",):
        for line in (J / "trialgpt" / f).read_text(encoding="utf-8").splitlines():
            r = json.loads(line)
            u = r.get("usage") or {}
            if not u:
                continue
            xs.append(len(user_message(JudgeRequest.from_dict(tg[r["request_id"]]))))
            ys.append(u["input_tokens"])
            outs.append(u["output_tokens"])
            usd.append(r["cost_usd"])
    n = len(xs)
    mx, my = sum(xs) / n, sum(ys) / n
    a = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sum((x - mx) ** 2 for x in xs)
    b = my - a * mx
    resid = [y - (a * x + b) for x, y in zip(xs, ys)]
    outs_sorted = sorted(outs)
    return {"n": n, "tokens_per_char": round(a, 5), "intercept": round(b, 1),
            "fit_max_abs_rel_error": round(max(abs(r) / y for r, y in zip(resid, ys)), 3),
            "chars_mean": round(mx, 1), "input_tokens_mean": round(my, 1),
            "output_mean": round(sum(outs) / n, 1), "output_p90": outs_sorted[int(0.9 * n)],
            "output_max": outs_sorted[-1], "measured_usd_per_request": round(sum(usd) / n, 8),
            "system_prompt_chars": len(SYSTEMS["judge-v2"])}


def estimate(reqs: list[dict], cal: dict) -> dict:
    seen, chars = set(), []
    for r in reqs:
        k = (hashlib.sha1(" ".join(r["criterion_text"].split()).encode()).hexdigest(), r["facts_hash"], r["criterion_kind"])
        if k in seen:
            continue
        seen.add(k)
        chars.append(len(user_message(JudgeRequest.from_dict(r))))
    n = len(chars)
    tin = sum(cal["tokens_per_char"] * c + cal["intercept"] for c in chars)
    tcr = n * PREFIX_TOKENS

    def usd(out_per_req):
        return BATCH * (tin * PRICE["in"] + tcr * PRICE["cr"] + n * out_per_req * PRICE["out"]) / 1e6
    return {"distinct_requests": n, "user_chars_mean": round(sum(chars) / n, 1) if n else 0,
            "input_tokens_est": round(tin), "cache_read_tokens_est": tcr,
            "usd_est_output_mean": round(usd(cal["output_mean"]), 3),
            "usd_est_output_p90": round(usd(cal["output_p90"]), 3),
            "usd_per_request_est": round(usd(cal["output_mean"]) / n, 8) if n else 0}


# ------------------------------------------------------------------------------------------- commands
def cmd_check(args) -> None:
    topics = load_topics()
    nist = defaultdict(dict)
    for line in NIST.read_text(encoding="utf-8").splitlines():
        p = line.split()
        if len(p) == 4:
            nist[f"trec-2021{p[0]}"][p[2]] = int(p[3])
    lab = Counter()
    mism = 0
    for t in topics:
        for g in ("0", "1", "2"):
            for tr in t[g]:
                lab[g] += 1
                if nist[t["patient_id"]].get(tr["NCTID"]) != int(g):
                    mism += 1
    nchars = [len(t["patient"]) for t in topics]
    print(json.dumps({"topics": len(topics), "retrieved_pairs_by_label": dict(lab), "pairs": sum(lab.values()),
                      "label_mismatches_vs_nist": mism, "nist_judged_pairs": sum(len(v) for v in nist.values()),
                      "note_chars_mean": round(statistics.mean(nchars)), "note_chars_max": max(nchars)}, indent=1))


def cmd_dry(args) -> None:
    topics = load_topics()
    cal = calibrate()
    print("calibration (TrialGPT notes, Haiku 5.5 thinking low):", json.dumps(cal))
    rows = []
    for opt in args.option:
        pairs = pairs_for(opt, topics)
        reqs, cnt = requests_for(pairs)
        est = estimate(reqs, cal)
        lab = Counter(p[2] for p in pairs)
        rows.append({"option": opt, "topics": len({p[0]["patient_id"] for p in pairs}), "pairs": len(pairs),
                     "pairs_by_label": dict(sorted(lab.items())), **cnt, **est})
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "dry_run.json").write_text(json.dumps({"calibration": cal, "options": rows}, indent=1), encoding="utf-8")
    for r in rows:
        print(json.dumps(r))


def cmd_run(args) -> None:
    from ctm.judge.batch_judge import BatchJudge, BatchJudgeConfig

    if not args.i_accept_spend:
        raise SystemExit("this sends paid Batch API requests; add --i-accept-spend")
    if args.max_usd > 35.0:
        raise SystemExit("--max-usd above the judge ledger cap ($35.00)")
    topics = load_topics()
    pairs = pairs_for(args.option, topics)
    reqs, cnt = requests_for(pairs)
    cal = calibrate()
    per = estimate(reqs, cal)["usd_per_request_est"]
    cfg = BatchJudgeConfig(max_usd=args.max_usd, ledger=J / "spend_ledger.jsonl", batch_dir=J / "batches" / "trec2021",
                           cache_path=J / "cache.sqlite", model=HAIKU, thinking="adaptive", effort="low",
                           max_tokens=2000, chunk=10_000, shortcut=False, purpose="judge:trec2021",
                           poll_s=60, max_wait_s=args.max_wait_s, est_usd_per_request=per)
    bj = BatchJudge(cfg)
    OUT.mkdir(parents=True, exist_ok=True)
    out = OUT / f"answers_{args.option.replace(':', '_')}.jsonl"
    got = {}
    if out.exists():
        got = {json.loads(x)["request_id"]: json.loads(x) for x in out.read_text(encoding="utf-8").splitlines() if x.strip()}
    todo = [r for r in reqs if r["request_id"] not in got]
    print(f"{cnt}; {len(todo)} requests without an answer; est ${per:.7f}/request (x1.5 in the guard)")
    for ci in range(0, len(todo), args.call_size):
        part = todo[ci:ci + args.call_size]
        ans = bj(part, chunk_id=ci // args.call_size, run=f"trec2021:{args.option}")
        with out.open("a", encoding="utf-8") as f:
            for a in ans:
                f.write(json.dumps({k: a[k] for k in ("request_id", "verdict", "confidence", "tier", "model",
                                                       "cost_usd")}) + "\n")
        print(f"call {ci // args.call_size}: {len(ans)}/{len(part)} answered; {json.dumps(bj.stats)}", flush=True)


def cmd_score(args) -> None:
    from ctm.judge.ranking import SCORINGS, bootstrap_ci, evaluate, per_topic

    names = [s.strip() for s in args.scorings.split(",") if s.strip()]
    unknown = [n for n in names if n not in SCORINGS]
    if unknown:
        raise SystemExit(f"unknown scoring(s) {unknown}; choose from {sorted(SCORINGS)}")
    topics = load_topics()
    pairs = pairs_for(args.option, topics)
    reqs, _ = requests_for(pairs)
    f = OUT / f"answers_{args.option.replace(':', '_')}.jsonl"
    ans = {json.loads(x)["request_id"]: json.loads(x) for x in f.read_text(encoding="utf-8").splitlines() if x.strip()}
    by_pair = defaultdict(list)
    missing = Counter()
    for r in reqs:
        a = ans.get(r["request_id"])
        if a is None:
            missing[(r["patient_id"], r["trial_id"])] += 1
            continue
        by_pair[(r["patient_id"], r["trial_id"])].append((r["criterion_kind"], a["verdict"]))
    qrels = defaultdict(dict)
    for t, tr, lab in pairs:
        qrels[t["patient_id"]][tr["NCTID"]] = lab
    rep = {"option": args.option, "pairs": len(pairs), "pairs_with_missing_answers": len(missing),
           "requests_missing": sum(missing.values())}
    for name in names:
        fn = SCORINGS[name]
        sc = defaultdict(dict)
        for t, tr, _ in pairs:
            k = (t["patient_id"], tr["NCTID"])
            if k in missing and not args.allow_partial:
                continue
            sc[k[0]][k[1]] = fn(by_pair.get(k, []))
        rep[name] = evaluate(sc, qrels)
        rep[name]["ci95_bootstrap_topics"] = bootstrap_ci(per_topic(sc, qrels), n_boot=args.n_boot, seed=args.seed)
    # reference at no cost: random order (every trial tied -> the tie-aware expected value of a random ranking)
    rep["random_order"] = evaluate({t: {x: 0.0 for x in q} for t, q in qrels.items()}, qrels)
    # the default scorings write score_<option>.json; any other selection writes its own file next to it
    tag = "" if names == DEFAULT_SCORINGS.split(",") and not args.allow_partial else \
        "__" + "+".join(names) + ("__partial" if args.allow_partial else "")
    (OUT / f"score_{args.option.replace(':', '_')}{tag}.json").write_text(json.dumps(rep, indent=1), encoding="utf-8")
    print(json.dumps(rep, indent=1))


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check")
    p = sub.add_parser("dry-run")
    p.add_argument("--option", nargs="+", default=["all", "topics:15:6893", "topics:10:6893", "strat:5:6893"])
    p = sub.add_parser("run")
    p.add_argument("--option", required=True)
    p.add_argument("--max-usd", type=float, required=True, help="limit on the judge ledger TOTAL")
    p.add_argument("--i-accept-spend", action="store_true")
    p.add_argument("--call-size", type=int, default=10_000)
    p.add_argument("--max-wait-s", type=float, default=6 * 3600)
    p = sub.add_parser("score")
    p.add_argument("--option", required=True)
    p.add_argument("--allow-partial", action="store_true")
    p.add_argument("--scorings", default=DEFAULT_SCORINGS,
                   help="comma-separated names from ctm.judge.ranking.SCORINGS; a non-default list (or "
                        "--allow-partial) writes score_<option>__<names>.json instead of the default file")
    p.add_argument("--n-boot", type=int, default=2000)
    p.add_argument("--seed", type=int, default=6893)
    a = ap.parse_args()
    {"check": cmd_check, "dry-run": cmd_dry, "run": cmd_run, "score": cmd_score}[a.cmd](a)


if __name__ == "__main__":
    main()
