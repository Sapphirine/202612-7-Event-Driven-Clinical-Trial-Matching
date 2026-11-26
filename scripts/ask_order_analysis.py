"""How many paid requests would "ask one criterion per pair per round, stop at the first rule-out" have needed?

Offline, from the answers the sample drain stored (no model calls). Usage::

    .venv\\Scripts\\python scripts\\ask_order_analysis.py --schema stream_judge_1000 \\
        --pairs-from stream_full_1000r.judge_drain_pairs --out data\\processed\\stream\\full_rules\\order_analysis.json

Model of the drain (the same as ``ctm.stream.drain`` round mode):

* The items are the pending text criteria of every candidate pair at the end of the replay: the latest request
  per (patient, criterion) on that pair. Each item is a *task* (criterion, facts hash); several pairs can share a
  task (no recorded facts at all), and one answer serves all of them.
* A pair is ruled out by a text answer when an inclusion criterion is ``not_met`` or an exclusion criterion is
  ``met``. ``unknown`` and the other verdict never rule out; criteria whose polarity is unknown never do.
* Each round, every pair that is still a candidate and still has an item whose answer is not known yet asks one
  such item (first by the order). The tasks asked in a round form one batch; answers are known after the round,
  for every pair that holds the task. A pair stops when one of its known answers rules it out, or when it has no
  unknown item left. Pairs never ruled out need all their items under every order.
* Paid = distinct tasks asked that have at least one recorded fact (tasks without facts are answered by the
  judging service without a model call). Tasks without a stored verdict (failed in the real run) count as asked
  and as not ruling out.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
from collections import defaultdict
from pathlib import Path
from typing import Callable

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.stream.drain import criterion_order  # noqa: E402


def rules_out(kind: str | None, verdict: str | None) -> bool:
    return (kind == "inclusion" and verdict == "not_met") or (kind == "exclusion" and verdict == "met")


class Item:
    __slots__ = ("cid", "task", "kind", "n_facts", "verdict")

    def __init__(self, cid, task, kind, n_facts, verdict):
        self.cid, self.task, self.kind, self.n_facts, self.verdict = cid, task, kind, n_facts, verdict


def simulate(pairs: dict, key: Callable[[Item], tuple], paid_of: Callable[[object], bool]) -> dict:
    """pairs: {pair: [Item, ...]}. Returns asked tasks, paid count, rounds, pairs ruled out."""
    known: set = set()          # tasks whose answer is known (asked)
    asked_paid: set = set()
    alive = {p: sorted(items, key=key) for p, items in pairs.items() if items}
    rounds = 0
    ruled: set = set()
    per_round = []
    while alive:
        # apply what is known; drop pairs that are decided
        ask: set = set()
        nxt = {}
        for p, items in alive.items():
            if any(it.task in known and rules_out(it.kind, it.verdict) for it in items):
                ruled.add(p)
                continue
            todo = [it for it in items if it.task not in known]
            if not todo:
                continue
            nxt[p] = items
            ask.add(todo[0].task)
        alive = nxt
        if not ask:
            break
        rounds += 1
        per_round.append(len(ask))
        known |= ask
        asked_paid |= {t for t in ask if paid_of(t)}
    return {"tasks_asked": len(known), "paid": len(asked_paid), "rounds": rounds, "pairs_ruled_out": len(ruled),
            "asked_per_round": per_round}


def ask_everything(pairs: dict, paid_of) -> dict:
    tasks = {it.task for items in pairs.values() for it in items}
    ruled = sum(1 for items in pairs.values() if any(rules_out(it.kind, it.verdict) for it in items))
    return {"tasks_asked": len(tasks), "paid": sum(1 for t in tasks if paid_of(t)), "rounds": 1, "pairs_ruled_out": ruled}


def oracle(pairs: dict, paid_of) -> dict:
    """Pairs with a ruling-out answer need only one of those tasks; other pairs need all their tasks. Tasks of the
    second group are needed anyway; for the first group a hitting set is chosen greedily (paid tasks counted)."""
    need: set = set()
    ruled_items = {}
    for p, items in pairs.items():
        ro = [it.task for it in items if rules_out(it.kind, it.verdict)]
        if ro:
            ruled_items[p] = set(ro)
        else:
            need |= {it.task for it in items}
    open_pairs = {p: s for p, s in ruled_items.items() if not (s & need)}
    # free tasks (no facts) first, then the task that covers most open pairs
    while open_pairs:
        cnt: dict = defaultdict(int)
        for s in open_pairs.values():
            for t in s:
                cnt[t] += 1
        t = max(cnt, key=lambda x: (not paid_of(x), cnt[x], str(x)))
        need.add(t)
        open_pairs = {p: s for p, s in open_pairs.items() if t not in s}
    return {"tasks_asked": len(need), "paid": sum(1 for t in need if paid_of(t)), "rounds": 1,
            "pairs_ruled_out": len(ruled_items)}


ORDERS: dict[str, Callable[[Item], tuple]] = {
    "given": lambda it: criterion_order(it.cid, it.kind, it.n_facts, "given"),
    "likely-rule-out": lambda it: criterion_order(it.cid, it.kind, it.n_facts, "likely-rule-out"),
    "exclusions-first": lambda it: (0 if it.kind == "exclusion" else 1, *criterion_order(it.cid, it.kind, it.n_facts)),
    "inclusions-first": lambda it: (0 if it.kind == "inclusion" else 1, *criterion_order(it.cid, it.kind, it.n_facts)),
}


def analyse(pairs: dict, paid_of, seeds=(1, 2, 3, 4, 5)) -> dict:
    out = {"pairs": len(pairs), "items": sum(len(v) for v in pairs.values()),
           "ask_everything": ask_everything(pairs, paid_of)}
    for name, key in ORDERS.items():
        out[name] = simulate(pairs, key, paid_of)
    runs = []
    for s in seeds:
        rnd = random.Random(s)
        rank = {}

        def key(it, rank=rank, rnd=rnd):
            k = (it.task, it.cid)
            if k not in rank:
                rank[k] = rnd.random()
            return (rank[k],)
        runs.append(simulate(pairs, key, paid_of))
    out["random"] = {"seeds": list(seeds), "paid_mean": sum(r["paid"] for r in runs) / len(runs),
                     "paid_min": min(r["paid"] for r in runs), "paid_max": max(r["paid"] for r in runs),
                     "rounds_mean": sum(r["rounds"] for r in runs) / len(runs),
                     "tasks_asked_mean": sum(r["tasks_asked"] for r in runs) / len(runs)}
    out["oracle"] = oracle(pairs, paid_of)
    base = out["ask_everything"]["paid"]
    for name in list(ORDERS) + ["oracle"]:
        out[name]["saving_vs_ask_everything"] = round(1 - out[name]["paid"] / base, 4) if base else None
    out["random"]["saving_vs_ask_everything"] = round(1 - out["random"]["paid_mean"] / base, 4) if base else None
    return out


def load(schema: str, pairs_from: str):
    import psycopg

    from ctm.stream.config import pg_dsn

    with psycopg.connect(pg_dsn()) as c:
        rows = c.execute(f"""
          SELECT l.patient_id, l.nct_id, l.criterion_id, l.facts_hash, coalesce(t.criterion_kind, l.criterion_kind),
                 t.n_facts, t.verdict, t.status, t.tier
          FROM {schema}.judge_latest l
          JOIN {pairs_from} d ON d.patient_id = l.patient_id AND d.nct_id = l.nct_id
          LEFT JOIN {schema}.judge_tasks t ON t.criterion_id = l.criterion_id AND t.facts_hash = l.facts_hash
          WHERE l.request_id IS NOT NULL""").fetchall()
    pairs: dict = defaultdict(list)
    facts: dict = {}
    status = defaultdict(int)
    for pid, nct, cid, h, kind, nf, verdict, st, tier in rows:
        task = (cid, h)
        pairs[(pid, nct)].append(Item(cid, task, kind, nf, verdict if st == "answered" else None))
        facts[task] = nf
        status[st or "no task"] += 1
    return dict(pairs), facts, dict(status)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--schema", default="stream_judge_1000")
    ap.add_argument("--pairs-from", default="stream_full_1000r.judge_drain_pairs",
                    help="table with the candidate pairs at the end of the replay (patient_id, nct_id)")
    ap.add_argument("--out", default=str(REPO / "data/processed/stream/full_rules/order_analysis.json"))
    a = ap.parse_args(argv)
    pairs, facts, status = load(a.schema, a.pairs_from)
    paid_of = lambda t: (facts.get(t) or 0) > 0  # noqa: E731  (unknown fact count counts as free: not fetched)
    out = analyse(pairs, paid_of)
    out["task_status_of_items"] = status
    out["unknown_fact_counts"] = sum(1 for v in facts.values() if v is None)
    Path(a.out).write_text(json.dumps(out, indent=1), encoding="utf-8")
    print(json.dumps({k: (v if not isinstance(v, dict) else {kk: vv for kk, vv in v.items() if kk != "asked_per_round"})
                      for k, v in out.items()}, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
