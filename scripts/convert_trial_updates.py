"""Convert the criteria of trial updates that have no conversion yet, with the converter of the full scope-A
conversion (jobs/05 --v3: prompt conv3-v1, catalogue cat-v3, claude-sonnet-5-5, thinking off, effort low,
10 texts per request, max_tokens 3000, 1-hour prompt cache, Batch API, one repair round).

The output goes to an overlay next to the base conversions, which are not touched:

    data/processed/rules/trial_updates/converted.jsonl      (read by jobs/13 after full_a/converted.jsonl)
    data/processed/rules/trial_updates/batches.json         (submitted batches, for resume)

Every request is booked in data/processed/rules/spend_ledger.jsonl with purpose ``convert3:trial-updates``.
The spend guard's limit is the ledger total at start plus ``--max-usd-delta`` (checked before every submission
with the worst case of the batch). ``--expect-ledger`` / ``--expect-items`` stop the run before any call when
the ledger or the work list is not what was planned.

    .venv\\Scripts\\python.exe scripts\\convert_trial_updates.py --days 2026-11-25 2026-11-30 --max-usd-delta 0.90 ^
        --expect-ledger 24.27829 --expect-items 104 --dry-run
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

RULES = REPO / "data" / "processed" / "rules"
OUT_DIR = RULES / "trial_updates"
LEDGER = RULES / "spend_ledger.jsonl"


def job13():
    spec = importlib.util.spec_from_file_location("job13", REPO / "jobs" / "13_trial_updates.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def ledger_total() -> float:
    t = 0.0
    with LEDGER.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                t += float(json.loads(line).get("usd") or 0)
    return t


def work_items(days: list[str]):
    from ctm.convert.pipeline import WorkItem
    from ctm.trialupd.estimate import latest_messages

    j = job13()
    res = j.resolver()
    last = latest_messages(j.day_files(days))
    items, seen = [], set()
    for nct, m in sorted(last.items()):
        v = res.resolve(m)
        if not v.in_scope:
            continue
        for c in v.unconverted():
            h = c["meta"]["text_hash"]
            if h in seen:
                continue
            seen.add(h)
            items.append(WorkItem(h, c["text"], c["polarity"], nct, v.trial.get("title") or "",
                                  [str(x) for x in (v.trial.get("conditions") or [])],
                                  ["trial_updates"] + list(v.trial.get("diseases") or [])))
    return items


def main(argv=None) -> int:
    from ctm.convert.catalogue import Catalogue
    from ctm.convert.llm import DEFAULT_MODEL, SpendGuard, make_client, worst_case_usd
    from ctm.convert.pipeline import Converter, RunConfig, pack_requests, read_done, user_text_for
    from ctm.convert.prompt_v2 import PROMPT_VERSION_V3, system_prompt_v3

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--days", nargs="+", required=True)
    ap.add_argument("--max-usd-delta", type=float, required=True, help="spend at most this much in this run")
    ap.add_argument("--expect-ledger", type=float, default=None)
    ap.add_argument("--expect-items", type=int, default=None)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)

    total0 = ledger_total()
    items = work_items(a.days)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out = OUT_DIR / "converted.jsonl"
    done = read_done(out)
    todo = [it for it in items if it.text_hash not in done]
    cat = Catalogue.load(RULES / "catalogue_v3.json")
    sys_text = system_prompt_v3(cat.render("v3"))
    st = json.loads((RULES / "catalogue_stats_v3.json").read_text(encoding="utf-8"))
    cfg = RunConfig(model=DEFAULT_MODEL, system_text=sys_text, prefix_tokens=st.get("system_prompt_tokens", 21901),
                    per_request=10, max_tokens=3000, thinking="off", effort="low", ttl="1h", workers=4,
                    purpose="convert3:trial-updates", v2=True, prompt_version=PROMPT_VERSION_V3)
    chunks = pack_requests(todo, cfg.per_request)
    worst = sum(worst_case_usd(cfg.model, cfg.prefix_tokens, len(user_text_for(c)) // 3 + 50, cfg.max_tokens,
                               batch=True, ttl=cfg.ttl) for c in chunks)
    info = {"ledger_total": round(total0, 5), "items": len(items), "already_converted": len(items) - len(todo),
            "requests": len(chunks), "worst_case_batch_usd": round(worst, 4), "limit": round(total0 + a.max_usd_delta, 5)}
    print(json.dumps(info))
    if a.expect_ledger is not None and abs(total0 - a.expect_ledger) > 0.01:
        print(f"ledger total {total0:.5f} is not the expected {a.expect_ledger}; nothing sent", file=sys.stderr)
        return 2
    if a.expect_items is not None and len(items) != a.expect_items:
        print(f"{len(items)} texts to convert, not the expected {a.expect_items}; nothing sent", file=sys.stderr)
        return 2
    if worst > a.max_usd_delta:
        print(f"worst case ${worst:.4f} is above the allowed ${a.max_usd_delta}; nothing sent", file=sys.stderr)
        return 2
    if a.dry_run or not todo:
        return 0
    guard = SpendGuard(LEDGER, total0 + a.max_usd_delta)
    conv = Converter(cat, cfg, guard, out, make_client, log=lambda m: print(time.strftime("%H:%M:%S"), m, flush=True))
    t0 = time.time()
    try:
        conv.run_batch_pipelined(todo, OUT_DIR / "batches.json", poll_s=30, max_requests=400, max_inflight=1)
    finally:
        total1 = ledger_total()
        print(json.dumps({"stats": conv.stats, "ledger_before": round(total0, 5), "ledger_after": round(total1, 5),
                          "delta_usd": round(total1 - total0, 5), "wall_s": round(time.time() - t0, 1)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
