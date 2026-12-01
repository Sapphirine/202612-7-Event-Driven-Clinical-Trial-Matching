"""One micro-batch of ``trial-updates`` messages -> trial versions -> pairs -> database.

This is the driver side of the consumer, without Spark: the evaluation of trial
versions against the patients is a callable (Spark executors in the streaming job,
a plain loop in the tests and the reference).

Per trial in a batch only its last message counts (Kafka key = ``nct_id``, so a
trial's messages are in offset order); earlier ones are logged as ``superseded``.
The trial's previous version is the one this consumer applied before
(``trial_versions``), else the base rule set's version, else none. Outcomes:

``new``           in scope, not in the base rule set, never applied before
``changed``       in scope and the version hash differs from the previous version
``same_as_base``  first time seen, the version equals the base rule set's (evaluated once,
                  stored, no pair changes)
``unchanged``     the version hash equals the version applied before: nothing is written
                  (a replayed or repeated message changes nothing)
``left_scope``    was matched before (applied or in the base), now out of scope or withdrawn:
                  every pair is removed
``out_of_scope``  not in scope and never matched: logged only
``superseded``    a later message of the same trial in the same batch replaces it
``bad_message``   could not be read
"""

from __future__ import annotations

import json
import time
from typing import Any, Callable, Iterable, Mapping

from .match import diff_pairs
from .resolve import Resolver, Version

Evaluate = Callable[[list[dict]], Iterable[dict]]
"""bundles -> pair rows (each with ``nct_id``, ``version`` = the bundle's hash, ``patient_id``, values)."""


def _version_row(v: Version, msg: Mapping[str, Any], n_pairs: int) -> dict:
    c = v.counts
    return {"nct_id": v.nct_id, "version": v.hash if v.in_scope else None, "in_scope": v.in_scope,
            "reason": v.reason, "update_ts": msg.get("ts"), "source": msg.get("source"),
            "title": v.trial.get("title") or (msg.get("study") or {}).get("brief_title"),
            "n_criteria": c["criteria"], "n_base": c["base"], "n_cache": c["cache"],
            "n_unconverted": c["unconverted"], "n_pairs": n_pairs}


def _criteria_rows(v: Version) -> list[dict]:
    return [{"nct_id": v.nct_id, "criterion_id": c["criterion_id"], "version": v.hash, "polarity": c.get("polarity"),
             "status": c.get("status"), "source": v.sources.get(c["criterion_id"]),
             "unconverted": bool((c.get("meta") or {}).get("unconverted")),
             "text_hash": (c.get("meta") or {}).get("text_hash"), "text": c.get("text"), "record": c}
            for c in v.criteria]


def decode_items(rows: Iterable[Mapping[str, Any]]) -> list[dict]:
    """Kafka rows (``value``, ``partition``, ``offset``, ``kafka_ts`` in ms) -> items in log order."""
    out = []
    for r in rows:
        item = {"partition": int(r["partition"]), "offset": int(r["offset"]), "kafka_ts": r.get("kafka_ts")}
        try:
            v = r["value"]
            msg = json.loads(v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else v)
            if not msg.get("nct_id"):
                raise ValueError("no nct_id")
            item["msg"] = msg
        except Exception as e:  # noqa: BLE001 - a bad message is logged, never fatal
            item["msg"] = None
            item["error"] = repr(e)[:200]
        out.append(item)
    out.sort(key=lambda x: (x["partition"], x["offset"]))
    return out


def _kafka_ts(v):
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return v / 1000.0
    return v


class Consumer:
    def __init__(self, resolver: Resolver, evaluate: Evaluate, db, *, as_of: str, log=print):
        """``db``: a ``store.PgStore`` or ``store.MemoryStore``."""
        self.resolver = resolver
        self.evaluate = evaluate
        self.db = db
        self.as_of = as_of
        self.log = log
        self.before_commit = None   # test hook: called after the evaluation, before the database commit

    def process(self, batch_id: int, rows: Iterable[Mapping[str, Any]]) -> dict:
        t_start = time.time()
        if self.db.batch_done(batch_id):
            self.log(f"[trialupd] batch {batch_id}: committed before (re-run after a restart); not written again")
            return {"batch_id": batch_id, "skipped": True}
        items = decode_items(rows)
        t0 = time.perf_counter()
        log_rows: list[dict] = []
        last: dict[str, dict] = {}
        for it in items:
            m = it["msg"]
            base = {"partition": it["partition"], "offset": it["offset"], "kafka_ts": _kafka_ts(it["kafka_ts"])}
            if m is None:
                log_rows.append({**base, "nct_id": "?", "outcome": "bad_message"})
                continue
            nct = str(m["nct_id"])
            if nct in last:
                p = last[nct]
                log_rows.append({**p["log"], "outcome": "superseded"})
            last[nct] = {"msg": m, "log": {**base, "nct_id": nct, "op": m.get("op"), "update_ts": m.get("ts"),
                                           "source": m.get("source")}}
        stored = self.db.stored_versions(last)
        plan: dict[str, dict] = {}
        bundles: list[dict] = []
        for nct, x in last.items():
            m = x["msg"]
            v = self.resolver.resolve(m)
            new_hash = v.hash if v.in_scope else None
            p = {"version": v, "msg": m, "log": x["log"], "before": None, "before_hash": None}
            if nct in stored:
                prev_hash, prev_scope = stored[nct]
                prev_hash = prev_hash if prev_scope else None
                if prev_hash == new_hash:
                    p["outcome"] = "unchanged"
                else:
                    p["outcome"] = "changed" if v.in_scope else "left_scope"
                    p["before"] = "stored" if prev_hash else None
                    p["before_hash"] = prev_hash
            elif self.resolver.in_base(nct):
                b = self.resolver.base_version(nct)
                if v.in_scope and v.hash == b.hash:
                    p["outcome"] = "same_as_base"
                    p["before"] = "after"
                else:
                    p["outcome"] = "changed" if v.in_scope else "left_scope"
                    p["before"] = "base"
                    p["before_hash"] = b.hash
                    bundles.append(b.to_bundle())
            else:
                p["outcome"] = "new" if v.in_scope else "out_of_scope"
            if v.in_scope and p["outcome"] not in ("unchanged",):
                bundles.append(v.to_bundle())
            plan[nct] = p
        resolve_ms = int((time.perf_counter() - t0) * 1000)

        t1 = time.perf_counter()
        evaluated: dict[tuple[str, str], dict[str, dict]] = {(b["nct_id"], b["hash"]): {} for b in bundles}
        if bundles:
            for r in self.evaluate(bundles):
                evaluated[(r["nct_id"], r["version"])][r["patient_id"]] = r
        eval_ms = int((time.perf_counter() - t1) * 1000)

        old_stored = self.db.stored_pairs([n for n, p in plan.items() if p["before"] == "stored"])
        versions, crit_rows, pairs, changes, replaced = [], [], [], [], []
        outcomes: dict[str, int] = {}
        for nct, p in plan.items():
            v: Version = p["version"]
            outcomes[p["outcome"]] = outcomes.get(p["outcome"], 0) + 1
            log_rows.append({**p["log"], "outcome": p["outcome"], "version": v.hash if v.in_scope else None})
            if p["outcome"] in ("unchanged", "out_of_scope"):
                continue
            after = evaluated.get((nct, v.hash), {}) if v.in_scope else {}
            if p["before"] == "stored":
                before = old_stored.get(nct, {})
            elif p["before"] == "base":
                before = evaluated.get((nct, p["before_hash"]), {})
            elif p["before"] == "after":
                before = after
            else:
                before = {}
            changes += diff_pairs(nct, before, after)
            for r in after.values():
                pairs.append({**r, "as_of": self.as_of})
            replaced.append(nct)
            versions.append(_version_row(v, p["msg"], len(after)))
            if v.in_scope:
                crit_rows += _criteria_rows(v)
        metrics = {"batch_id": batch_id, "messages": len(items), "versions_evaluated": len(bundles),
                   "as_of": self.as_of, "started_at": t_start, "resolve_ms": resolve_ms, "eval_ms": eval_ms,
                   "info": {"outcomes": outcomes,
                            "changes": {k: sum(1 for c in changes if c["change"] == k)
                                        for k in ("new", "changed", "removed")},
                            "criteria": {s: sum(p["version"].counts[s] for p in plan.values()
                                                if p["outcome"] not in ("unchanged", "out_of_scope"))
                                         for s in ("criteria", "base", "cache", "unconverted")}}}
        if self.before_commit is not None:
            self.before_commit()
        res = self.db.commit_batch(batch_id, versions=versions, criteria=crit_rows, pairs=pairs,
                                 replaced=replaced, changes=changes, log=log_rows, metrics=metrics)
        out = {**metrics, **res, "trials_applied": len(versions), "pairs_written": len(pairs),
               "pair_changes": len(changes), "total_ms": int((time.time() - t_start) * 1000)}
        out["started_at"] = round(t_start, 3)
        self.log(f"[trialupd] batch {batch_id}: {len(items)} messages, outcomes {outcomes}, "
                 f"{len(bundles)} versions evaluated in {eval_ms} ms, {len(pairs)} pairs, {len(changes)} changes, "
                 f"db {res.get('db_ms')} ms, latency {res.get('latency_ms')}")
        return out
