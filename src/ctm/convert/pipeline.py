"""Conversion runs: work units per distinct text_hash, ordinary calls and the Batch API, repair, resume.

Output: one JSON line per distinct ``text_hash`` appended to ``converted.jsonl`` as
soon as it is final, so a run can stop at any time (spend guard, Ctrl-C, error)
and be resumed: hashes already in the file are skipped. A submitted batch is
remembered in ``batches.json`` and is polled / collected on resume instead of
being submitted again.
"""
from __future__ import annotations

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from .catalogue import Catalogue
from .expand import ExpandResult, expand_item
from .llm import (BudgetExceeded, SpendGuard, message_text, parse_json_object, request_params, usage_dict,
                  cost_usd, worst_case_usd)
from .prompt import PROMPT_VERSION, format_batch, format_repair

USAGE_KEYS = ("input_tokens", "cache_read_input_tokens", "cache_creation_input_tokens", "output_tokens")


@dataclass
class WorkItem:
    text_hash: str
    text: str
    polarity: str
    nct_id: str
    title: str = ""
    conditions: list[str] = field(default_factory=list)
    tags: list[str] = field(default_factory=list)


@dataclass
class RunConfig:
    model: str
    system_text: str
    prefix_tokens: int            # measured size of system_text (for the worst-case guard)
    per_request: int = 10
    max_tokens: int = 8000
    thinking: str = "off"
    effort: str = "low"
    ttl: str = "5m"
    workers: int = 4
    purpose: str = "convert"
    v2: bool = False                 # rule format v1.1 / converter v2
    prompt_version: str = PROMPT_VERSION


def read_done(path: Path) -> dict[str, dict]:
    done = {}
    if Path(path).exists():
        for line in Path(path).read_text(encoding="utf-8").splitlines():
            if line.strip():
                r = json.loads(line)
                done[r["text_hash"]] = r
    return done


def pack_requests(items: list[WorkItem], per_request: int) -> list[list[WorkItem]]:
    """Consecutive items (already ordered by trial) in chunks of <= per_request, keeping a trial's
    criteria together when they fit."""
    out: list[list[WorkItem]] = []
    cur: list[WorkItem] = []
    by_trial: dict[str, list[WorkItem]] = {}
    order: list[str] = []
    for it in items:
        if it.nct_id not in by_trial:
            order.append(it.nct_id)
            by_trial[it.nct_id] = []
        by_trial[it.nct_id].append(it)
    for n in order:
        grp = by_trial[n]
        if len(cur) + len(grp) > per_request and cur:
            out.append(cur)
            cur = []
        while len(grp) > per_request:
            out.append(grp[:per_request])
            grp = grp[per_request:]
        cur.extend(grp)
        if len(cur) >= per_request:
            out.append(cur)
            cur = []
    if cur:
        out.append(cur)
    return out


def user_text_for(chunk: list[WorkItem]) -> str:
    groups: list[dict] = []
    for i, it in enumerate(chunk, 1):
        if not groups or groups[-1]["nct_id"] != it.nct_id:
            groups.append({"nct_id": it.nct_id, "title": it.title, "conditions": it.conditions, "items": []})
        groups[-1]["items"].append({"id": i, "polarity": it.polarity, "text": it.text})
    return format_batch(groups)


def _items_by_id(obj: dict | None) -> dict[int, dict]:
    out: dict[int, dict] = {}
    if not obj:
        return out
    res = obj.get("results")
    if not isinstance(res, list):
        return out
    for r in res:
        if isinstance(r, dict):
            try:
                out[int(r.get("id"))] = r
            except (TypeError, ValueError):
                continue
    return out


def _share(u: dict[str, int], n: int) -> dict[str, float]:
    return {k: u.get(k, 0) / n for k in USAGE_KEYS}


class Converter:
    """Runs conversion for a list of work items and writes ``converted.jsonl``."""

    def __init__(self, cat: Catalogue, cfg: RunConfig, guard: SpendGuard, out_path: Path,
                 client_factory: Callable[[], Any], log: Callable[[str], None] = print):
        self.cat = cat
        self.cfg = cfg
        self.guard = guard
        self.out_path = Path(out_path)
        self.out_path.parent.mkdir(parents=True, exist_ok=True)
        self._client_factory = client_factory
        self._client = None
        self._lock = threading.Lock()
        self.log = log
        self.stats = {"requests": 0, "repair_requests": 0, "written": 0}
        self._defer_repairs: list | None = None
        self._defer_failed: list = []

    @property
    def client(self):
        if self._client is None:
            self._client = self._client_factory()
        return self._client

    # ------------------------------------------------------------ helpers
    def _params(self, user_text: str, ttl: str | None = None) -> dict:
        c = self.cfg
        return request_params(c.model, c.system_text, user_text, c.max_tokens, ttl=ttl or c.ttl,
                              thinking=c.thinking, effort=c.effort)

    def _worst(self, user_text: str, batch: bool, ttl: str | None = None) -> float:
        return worst_case_usd(self.cfg.model, self.cfg.prefix_tokens, len(user_text) // 3 + 50,
                              self.cfg.max_tokens, batch=batch, ttl=ttl or self.cfg.ttl)

    def _call(self, user_text: str, purpose: str, ttl: str | None = None) -> tuple[str, dict[str, int], str | None]:
        worst = self._worst(user_text, batch=False, ttl=ttl)
        self.guard.reserve(worst)
        try:
            t0 = time.perf_counter()
            msg = self.client.messages.create(**self._params(user_text, ttl=ttl))
            dt = time.perf_counter() - t0
        finally:
            self.guard.release(worst)
        u = usage_dict(msg.usage)
        self.guard.record(purpose, self.cfg.model, u, batch=False, latency_s=round(dt, 2),
                          stop_reason=getattr(msg, "stop_reason", None))
        return message_text(msg), u, getattr(msg, "stop_reason", None)

    def _write(self, rec: dict) -> None:
        with self._lock:
            with self.out_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            self.stats["written"] += 1

    def _record(self, it: WorkItem, r: ExpandResult, raw_first: Any, first_errors: list[str], usage: dict,
                usd: float, mode: str, repair_rounds: int, raw_repair: Any = None,
                fallback_errors: list[str] | None = None) -> dict:
        rec = {
            "text_hash": it.text_hash, "text": it.text, "polarity_seen": it.polarity, "nct_id_seen": it.nct_id,
            "tags": it.tags,
            "status": r.status if not fallback_errors else "text",
            "expr": r.expr if (r.status == "rule" and not fallback_errors) else None,
            "text_depends_on": (r.text_depends_on if r.status == "text" else None) if not fallback_errors else ["*"],
            "reason": r.reason if not fallback_errors else f"conversion failed validation after repair: {r.reason}",
            "missing_concepts": r.missing if (r.status == "unobservable" and not fallback_errors) else [],
            "refs": r.refs,
            "model": self.cfg.model, "prompt_version": self.cfg.prompt_version, "catalogue_version": self.cat.version,
            "mode": mode, "usage": {k: round(v, 2) for k, v in usage.items()}, "usd": round(usd, 7),
            "repair_rounds": repair_rounds,
            "valid_first": not first_errors, "first_errors": first_errors[:20],
            "fallback": bool(fallback_errors), "final_errors": (fallback_errors or [])[:20],
            "raw_first": raw_first, "raw_repair": raw_repair,
        }
        if self.cfg.v2:
            rec["format_version"] = "1.1"
            rec["opaque"] = r.opaque if not fallback_errors else []
            rec["warnings"] = r.warnings if not fallback_errors else ["[text_star] fallback"]
            rec["dep_refs"] = r.dep_refs if (r.status == "text" and not fallback_errors) else []
        return rec

    # ------------------------------------------------------------ processing one answered request
    def _process_answer(self, chunk: list[WorkItem], text: str, usage: dict[str, int], mode: str,
                        batch: bool) -> list[tuple[WorkItem, dict]]:
        """Expand each item; write the valid ones; return (item, pending-info) for those needing repair."""
        obj = parse_json_object(text)
        by_id = _items_by_id(obj)
        share = _share(usage, len(chunk))
        usd_share = cost_usd(self.cfg.model, usage, batch=batch) / len(chunk)
        pending = []
        for i, it in enumerate(chunk, 1):
            raw = by_id.get(i)
            if raw is None:
                errs = ["no result item with this id in the answer" + ("" if obj else " (answer was not valid JSON)")]
                r = ExpandResult()
            else:
                r = expand_item(raw, self.cat, v2=self.cfg.v2)
                errs = r.errors
            if not errs:
                self._write(self._record(it, r, raw, [], share, usd_share, mode, 0))
            else:
                pending.append((it, {"raw": raw, "errors": errs, "usage": share, "usd": usd_share, "mode": mode}))
        return pending

    def _repair(self, pending: list[tuple[WorkItem, dict]]) -> None:
        """One repair round with ordinary calls; failures fall back to status text."""
        chunks = [pending[i:i + self.cfg.per_request] for i in range(0, len(pending), self.cfg.per_request)]

        def one(chunk):
            items = [{"id": i, "polarity": it.polarity, "text": it.text,
                      "previous": ({k: v for k, v in info["raw"].items() if k != "id"} if isinstance(info["raw"], dict)
                                   else {"status": None}),
                      "errors": info["errors"]} for i, (it, info) in enumerate(chunk, 1)]
            utext = format_repair(items)
            # repairs are ordinary calls: a 1-hour cache write at the standard price costs 1.6x a 5-minute one
            text, u, _ = self._call(utext, self.cfg.purpose + ":repair", ttl="5m")
            with self._lock:
                self.stats["repair_requests"] += 1
            obj = parse_json_object(text)
            by_id = _items_by_id(obj)
            if set(by_id) != set(range(1, len(chunk) + 1)) and len(by_id) == len(chunk):
                by_id = {i: by_id[k] for i, k in enumerate(sorted(by_id), 1)}  # model echoed old ids: use order
            share = _share(u, len(chunk))
            usd_share = cost_usd(self.cfg.model, u, batch=False) / len(chunk)
            for i, (it, info) in enumerate(chunk, 1):
                raw2 = by_id.get(i)
                r2 = expand_item(raw2, self.cat, v2=self.cfg.v2) if raw2 is not None else ExpandResult()
                errs2 = r2.errors if raw2 is not None else ["no result item in the repair answer"]
                usage = {k: info["usage"][k] + share[k] for k in USAGE_KEYS}
                usd = info["usd"] + usd_share
                if not errs2:
                    self._write(self._record(it, r2, info["raw"], info["errors"], usage, usd, info["mode"], 1,
                                             raw_repair=raw2))
                else:
                    rr = r2 if r2.status else ExpandResult()
                    self._write(self._record(it, rr, info["raw"], info["errors"], usage, usd, info["mode"], 1,
                                             raw_repair=raw2, fallback_errors=errs2))

        self._pool(one, chunks)

    def _pool(self, fn, chunks) -> None:
        if not chunks:
            return
        with ThreadPoolExecutor(max_workers=max(1, self.cfg.workers)) as ex:
            futs = [ex.submit(fn, c) for c in chunks]
            for f in as_completed(futs):
                try:
                    f.result()
                except BudgetExceeded as e:
                    self.log(str(e))
                    for g in futs:
                        g.cancel()
                    raise

    # ------------------------------------------------------------ ordinary calls
    def run_ordinary(self, items: list[WorkItem]) -> None:
        done = read_done(self.out_path)
        todo = [it for it in items if it.text_hash not in done]
        chunks = pack_requests(todo, self.cfg.per_request)
        self.log(f"ordinary: {len(todo)} items to do ({len(items) - len(todo)} already done), "
                 f"{len(chunks)} requests")
        all_pending: list = []
        plock = threading.Lock()

        def one(chunk):
            text, u, stop = self._call(user_text_for(chunk), self.cfg.purpose)
            with self._lock:
                self.stats["requests"] += 1
            pend = self._process_answer(chunk, text, u, "ordinary", batch=False)
            with plock:
                all_pending.extend(pend)
            self.log(f"  request done: {len(chunk)} items, in={u['input_tokens']} cache_r={u['cache_read_input_tokens']} "
                     f"cache_w={u['cache_creation_input_tokens']} out={u['output_tokens']} stop={stop} "
                     f"invalid={len(pend)} ledger=${self.guard.total():.3f}")

        # warm the cache with the first request alone, then run the rest in parallel
        if chunks:
            one(chunks[0])
            self._pool(one, chunks[1:])
        self.log(f"repairing {len(all_pending)} items")
        self._repair(all_pending)

    # ------------------------------------------------------------ Batch API
    def run_batch(self, items: list[WorkItem], state_path: Path, poll_s: float = 30.0,
                  max_wait_s: float = 6 * 3600) -> None:
        state_path = Path(state_path)
        state = json.loads(state_path.read_text(encoding="utf-8")) if state_path.exists() else {"batches": []}
        done = read_done(self.out_path)
        in_flight = {h for b in state["batches"] if not b.get("collected") for hs in b["requests"].values()
                     for h in hs}
        todo = [it for it in items if it.text_hash not in done and it.text_hash not in in_flight]
        by_hash = {it.text_hash: it for it in items}
        if todo:
            chunks = pack_requests(todo, self.cfg.per_request)
            reqs, mapping = [], {}
            worst = 0.0
            for k, ch in enumerate(chunks):
                cid = f"r{k:05d}"
                ut = user_text_for(ch)
                reqs.append({"custom_id": cid, "params": self._params(ut)})
                mapping[cid] = [it.text_hash for it in ch]
                worst += self._worst(ut, batch=True)
            self.guard.reserve(worst)  # held until the batch is collected in this process
            b = self.client.messages.batches.create(requests=reqs)
            state["batches"].append({"id": b.id, "submitted": time.strftime("%Y-%m-%dT%H:%M:%S"),
                                     "requests": mapping, "worst_usd": worst, "collected": False})
            state_path.write_text(json.dumps(state, indent=1), encoding="utf-8")
            self.log(f"batch submitted: {b.id}, {len(reqs)} requests, {len(todo)} items, worst case ${worst:.3f}")
        for binfo in state["batches"]:
            if binfo.get("collected"):
                continue
            self._collect_batch(binfo, by_hash, poll_s, max_wait_s)
            binfo["collected"] = True
            state_path.write_text(json.dumps(state, indent=1), encoding="utf-8")

    def _ledger_batch_ids(self, bid: str) -> set[str]:
        out = set()
        if self.guard.ledger.exists():
            for line in self.guard.ledger.read_text(encoding="utf-8").splitlines():
                if bid in line:
                    r = json.loads(line)
                    if r.get("batch_id") == bid:
                        out.add(r.get("custom_id"))
        return out

    # ------------------------------------------------------------ Batch API, several batches in flight
    def run_batch_pipelined(self, items: list[WorkItem], state_path: Path, poll_s: float = 60.0,
                            max_requests: int = 400, min_requests: int = 25, max_inflight: int = 4) -> None:
        """Submit batches while the spend guard allows, collect them as they end, repeat until done.

        Each batch is sized so that its worst case (every request writes the prompt cache and uses
        every output token) fits under the limit together with the ledger and the batches in flight.
        Resumable: batches in ``state_path`` that were submitted but not collected are polled and
        collected, never resubmitted; items already in the output file are never sent again.
        """
        state_path = Path(state_path)
        state = json.loads(state_path.read_text(encoding="utf-8")) if state_path.exists() else {"batches": []}
        by_hash = {it.text_hash: it for it in items}

        def save():
            tmp = state_path.with_suffix(".tmp")
            tmp.write_text(json.dumps(state, indent=1), encoding="utf-8")
            tmp.replace(state_path)

        self._defer_repairs, self._defer_failed = [], []  # one repair round at the end (one cache write)
        for b in state["batches"]:  # batches of an earlier process: hold their worst case again
            if not b.get("collected"):
                self.guard._reserved += b.get("worst_usd", 0.0)
        per_req_worst = self._worst("x" * 6000, batch=True)
        # A crash loses the in-memory repair queue: items of collected batches that never reached the output
        # file are taken again from those batches' results (free to re-read; the ledger skips custom_ids it
        # already booked), so they are not sent - and paid - a second time.
        done = read_done(self.out_path)
        for binfo in [b for b in state["batches"] if b.get("collected")]:
            hs = [h for hl in binfo["requests"].values() for h in hl if h in by_hash]
            if any(h not in done for h in hs):
                self.log(f"re-reading collected batch {binfo['id']}: {sum(h not in done for h in hs)} items "
                         f"never written (repair round lost)")
                self._collect_batch(binfo, by_hash, poll_s, 60.0, only=set(h for h in hs if h not in done))
        while True:
            inflight = [b for b in state["batches"] if not b.get("collected")]
            done = read_done(self.out_path)
            busy = {h for b in inflight for hs in b["requests"].values() for h in hs}
            # items waiting for the deferred repair round are answered already: never send them again
            busy |= {it.text_hash for it, _ in self._defer_repairs or []}
            busy |= {it.text_hash for it in self._defer_failed}
            todo = [it for it in items if it.text_hash not in done and it.text_hash not in busy]
            if not todo and not inflight:
                pend, failed = self._defer_repairs, self._defer_failed
                self._defer_repairs, self._defer_failed = None, []
                self.log(f"all batches collected; repairing {len(pend)} items, {len(failed)} items of failed requests")
                self._repair(pend)
                if failed:
                    self.run_ordinary(failed)
                break
            submitted = False
            if todo and len(inflight) < max_inflight:
                free = self.guard.limit_usd - self.guard.total() - self.guard._reserved
                n_req = min(max_requests, int(free // per_req_worst))
                if n_req >= min_requests or (n_req >= 1 and len(pack_requests(todo, self.cfg.per_request)) <= n_req):
                    chunks = pack_requests(todo, self.cfg.per_request)[:n_req]
                    reqs, mapping, worst = [], {}, 0.0
                    k0 = sum(len(b["requests"]) for b in state["batches"])
                    for k, ch in enumerate(chunks):
                        cid = f"r{k0 + k:06d}"
                        ut = user_text_for(ch)
                        reqs.append({"custom_id": cid, "params": self._params(ut)})
                        mapping[cid] = [it.text_hash for it in ch]
                        worst += self._worst(ut, batch=True)
                    self.guard.reserve(worst)
                    b = self.client.messages.batches.create(requests=reqs)
                    state["batches"].append({"id": b.id, "submitted": time.strftime("%Y-%m-%dT%H:%M:%S"),
                                             "requests": mapping, "worst_usd": worst, "collected": False})
                    save()
                    submitted = True
                    self.log(f"batch submitted: {b.id}, {len(reqs)} requests, {sum(map(len, chunks))} items, "
                             f"worst ${worst:.2f}; ledger ${self.guard.total():.2f}, reserved ${self.guard._reserved:.2f}")
                elif not inflight:
                    raise BudgetExceeded(f"spend guard: no room for another batch (free ${free:.2f})")
            if submitted:
                continue
            # collect whatever has ended
            ended_any = False
            for binfo in [b for b in state["batches"] if not b.get("collected")]:
                bb = self.client.messages.batches.retrieve(binfo["id"])
                if bb.processing_status != "ended":
                    continue
                self._collect_batch(binfo, by_hash, poll_s, 60.0)
                binfo["collected"] = True
                binfo["collected_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
                save()
                ended_any = True
            if not ended_any:
                counts = []
                for binfo in [b for b in state["batches"] if not b.get("collected")]:
                    bb = self.client.messages.batches.retrieve(binfo["id"])
                    counts.append(f"{binfo['id'][-6:]}:{bb.request_counts.succeeded}/{len(binfo['requests'])}")
                self.log("  waiting: " + ", ".join(counts))
                time.sleep(poll_s)

    def _collect_batch(self, binfo: dict, by_hash: dict[str, WorkItem], poll_s: float, max_wait_s: float,
                       only: set[str] | None = None) -> None:
        bid = binfo["id"]
        t0 = time.perf_counter()
        while True:
            b = self.client.messages.batches.retrieve(bid)
            if b.processing_status == "ended":
                break
            if time.perf_counter() - t0 > max_wait_s:
                raise TimeoutError(f"batch {bid} still {b.processing_status}; rerun later to collect it")
            self.log(f"  batch {bid}: {b.processing_status} {b.request_counts}")
            time.sleep(poll_s)
        binfo["ended_at"] = str(getattr(b, "ended_at", ""))
        binfo["wait_s_this_process"] = round(time.perf_counter() - t0, 1)
        all_pending = []
        failed_items: list[WorkItem] = []
        already = self._ledger_batch_ids(bid)  # a crash mid-collection must not book a result twice
        for res in self.client.messages.batches.results(bid):
            hashes = binfo["requests"].get(res.custom_id, [])
            chunk = [by_hash[h] for h in hashes if h in by_hash]
            if only is not None and not any(it.text_hash in only for it in chunk):
                continue
            if res.result.type != "succeeded":
                self.log(f"  {res.custom_id}: {res.result.type}")
                failed_items.extend(chunk)
                continue
            m = res.result.message
            u = usage_dict(m.usage)
            if res.custom_id not in already:
                self.guard.record(self.cfg.purpose + ":batch", self.cfg.model, u, batch=True, batch_id=bid,
                                  custom_id=res.custom_id, stop_reason=m.stop_reason)
            if chunk:
                all_pending.extend(self._process_answer(chunk, message_text(m), u, "batch", batch=True))
        if only is None:  # a re-read of a collected batch holds no reservation
            self.guard.release(binfo.get("worst_usd", 0.0))
        if self._defer_repairs is not None:
            self._defer_repairs.extend(all_pending)
            self._defer_failed.extend(failed_items)
            self.log(f"batch {bid} collected; {len(all_pending)} items wait for the repair round at the end")
            return
        self.log(f"batch {bid} collected; repairing {len(all_pending)} items; {len(failed_items)} items in "
                 f"failed requests go to ordinary calls")
        self._repair(all_pending)
        if failed_items:
            self.run_ordinary(failed_items)
