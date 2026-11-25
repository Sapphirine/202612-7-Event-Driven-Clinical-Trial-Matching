"""The judge bridge: open judge tasks (PostgreSQL) -> a pluggable judge -> answer messages (Kafka).

The streaming operator never waits for a judge. With ``ProcessorConfig.async_judge`` a text criterion
without an accepted answer is ``unknown`` ("awaiting model") and the operator emits a request; the sink
stores it in ``judge_requests`` and, once per distinct (criterion_id, facts_hash), in ``judge_tasks``
with the fact view. This bridge closes the loop:

1. **judge**: take open tasks (oldest first), build contract requests (``ctm.match.judging``; criterion
   text from ``criteria``, facts from ``judge_tasks.facts_z``), call the judge, store each answer on its
   task (``status = 'answered'``) and commit;
2. **deliver**: for every request of an answered task that has no ``judge_deliveries`` row, produce an
   answer message to the patient-events topic (key = patient_id, no ``ts``), flush the producer, then
   insert the ``judge_deliveries`` rows and commit. New requests for an already answered task (a later
   batch asking about the same (criterion, facts hash)) are found by a cursor over ``judge_requests.batch_id``.

When the judge is slower than the request rate: the backlog stays in ``judge_tasks`` (the bridge takes at
most ``tasks_per_round`` per round, so memory is bounded); before each round, tasks whose requests have all
been superseded by a newer request of the same (patient, criterion) are marked ``superseded`` and never
judged (latest-only); the rest go in priority order (pairs with the fewest items left to confirm first,
from ``pair_status``); ``max_per_hour`` caps tasks handed to the judge. Which tier (local / cloud) answers,
and a cap on cloud calls, is the judging service's business.

Restart safety: a task answered but not delivered is delivered by the start-up sweep
(:meth:`Bridge.recover`); a crash between flush and the deliveries commit sends those answers again
on restart, and the operator drops the second copy (``answers_duplicate``: same criterion, same
facts hash already in the patient's answer book). Nothing is lost: an answer is marked delivered
only after Kafka acknowledged it.

The answer messages carry no event time, so they never move the watermark and Spark never drops
them as late (``ctm.stream.spark_job``); the operator applies them at the patient's clock, in log order.
"""

from __future__ import annotations

import importlib
import json
import time
import zlib
from datetime import datetime, timezone
from typing import Callable

from ctm.match.judging import stub_judge

from .messages import encode_answer

ANSWER_STORE = ("verdict", "confidence", "tier", "model", "evidence", "prompt_version", "latency_ms", "cost_usd",
                "answered_at")


def load_judge(spec: str | None) -> Callable:
    """``module:function`` -> the judge callable (default: the stub)."""
    if not spec or spec == "stub":
        return stub_judge
    mod, _, fn = spec.partition(":")
    return getattr(importlib.import_module(mod), fn or "judge")


def _iso(t: float | None = None) -> str:
    return datetime.fromtimestamp(time.time() if t is None else t, tz=timezone.utc).isoformat(timespec="milliseconds")


class Bridge:
    def __init__(self, conn, producer, topic: str, judge: Callable | None = None, *, tasks_per_round: int = 5000,
                 judge_batch: int = 500, deliver_chunk: int = 20000, crash_after_flush: int | None = None,
                 order: str = "priority", latest_only: bool = True, max_per_hour: int | None = None, log=print):
        self.crash_after_flush = crash_after_flush
        self.order = order
        self.latest_only = latest_only
        self.max_per_hour = max_per_hour
        self._judged_at: list[float] = []   # wall times of judged tasks in the last hour (rate cap)
        self.flushes = 0
        self.conn = conn
        self.producer = producer
        self.topic = topic
        self.judge = judge or stub_judge
        self.tasks_per_round = tasks_per_round
        self.judge_batch = judge_batch
        self.deliver_chunk = deliver_chunk
        self.log = log
        self.cursor: int | None = None      # judge_requests.batch_id handled by the new-request path
        self.stats = {"rounds": 0, "tasks_judged": 0, "tasks_superseded": 0, "answers_without_task": 0, "delivered": 0,
                      "delivered_recovery": 0, "delivered_late_requests": 0, "judge_ms": 0, "produce_ms": 0}

    # -- the loop ---------------------------------------------------------------------------------------

    def recover(self) -> int:
        """Start-up: deliver every answered and undelivered request; set the cursor to the newest batch."""
        m = self._max_batch()
        n = 0
        while True:
            rows = self._query_undelivered("t.status = 'answered'", (), self.deliver_chunk)
            if not rows:
                break
            n += self._deliver(rows)
        self.cursor = m
        self.stats["delivered_recovery"] += n
        return n

    def round(self) -> dict:
        """One pass: requests of new batches whose task is answered, then open tasks. Returns counts."""
        if self.cursor is None:
            self.recover()
        self.stats["rounds"] += 1
        out = {"late_requests": 0, "tasks": 0, "delivered": 0}
        m = self._max_batch()
        if m is not None and (self.cursor is None or m > self.cursor):
            lo = -10 if self.cursor is None else self.cursor
            while True:
                rows = self._query_undelivered("t.status = 'answered' AND r.batch_id > %s AND r.batch_id <= %s",
                                               (lo, m), self.deliver_chunk)
                if not rows:
                    break
                k = self._deliver(rows)
                out["late_requests"] += k
                self.stats["delivered_late_requests"] += k
            self.cursor = m
        if self.latest_only:
            out["superseded"] = self._supersede()
        limit = self.tasks_per_round
        if self.max_per_hour:
            now = time.time()
            self._judged_at = [x for x in self._judged_at if now - x < 3600]
            limit = min(limit, max(0, self.max_per_hour - len(self._judged_at)))
        tasks = self._open_tasks(limit) if limit else []
        if self.max_per_hour:
            self._judged_at += [time.time()] * len(tasks)
        for i in range(0, len(tasks), self.judge_batch):
            chunk = tasks[i:i + self.judge_batch]
            keys = self._judge_and_store(chunk)
            out["tasks"] += len(keys)
            if keys:
                out["delivered"] += self._deliver_tasks(keys)
        return out

    def run(self, *, idle_exit_s: float | None = None, poll_s: float = 0.5, max_rounds: int | None = None,
            stop: Callable[[], bool] | None = None) -> dict:
        """Loop until ``stop()``; with ``idle_exit_s``, also stop after that long without any work."""
        self.recover()
        idle_since = time.time()
        r = 0
        while True:
            o = self.round()
            r += 1
            busy = o["tasks"] or o["late_requests"] or o["delivered"]
            if busy:
                idle_since = time.time()
                self.log(f"[bridge] round {r}: tasks {o['tasks']}, delivered {o['delivered']}, "
                         f"late requests {o['late_requests']}, cursor {self.cursor}")
            if stop is not None and stop():
                break
            if max_rounds is not None and r >= max_rounds:
                break
            if idle_exit_s is not None and time.time() - idle_since > idle_exit_s:
                break
            if not busy:
                time.sleep(poll_s)
        return self.stats

    # -- database ---------------------------------------------------------------------------------------

    def _max_batch(self) -> int | None:
        with self.conn.cursor() as cur:
            cur.execute("SELECT max(batch_id) FROM judge_requests")
            v = cur.fetchone()[0]
        self.conn.commit()
        return None if v is None else int(v)

    def _supersede(self) -> int:
        """Latest-only: an open task none of whose requests is still the newest request of its
        (patient, criterion) can never be accepted (facts only grow: the old hash cannot come back), so it is
        not judged; it is marked ``superseded`` (counted apart from answers that arrive stale)."""
        with self.conn.cursor() as cur:
            cur.execute(
                "UPDATE judge_tasks t SET status = 'superseded', stored_at = now() WHERE t.status = 'open' "
                "AND NOT EXISTS (SELECT 1 FROM judge_requests r "
                "  WHERE r.criterion_id = t.criterion_id AND r.facts_hash = t.facts_hash AND r.request_id IS NOT NULL "
                "  AND NOT EXISTS (SELECT 1 FROM judge_requests r2 WHERE r2.patient_id = r.patient_id "
                "    AND r2.criterion_id = r.criterion_id AND r2.facts_hash <> r.facts_hash "
                "    AND (r2.batch_id, r2.src, r2.seq) > (r.batch_id, r.src, r.seq)))")
            n = cur.rowcount
        self.conn.commit()
        self.stats["tasks_superseded"] = self.stats.get("tasks_superseded", 0) + n
        return n

    def _open_tasks(self, limit: int) -> list[tuple]:
        """Open tasks, bounded; ``order="priority"``: the pair closest to a decision first (fewest items left
        to confirm, from pair_status), then oldest; ``"fifo"``: oldest first."""
        order = ("coalesce(x.to_confirm, 1000000), t.created_at" if self.order == "priority" else "t.created_at")
        with self.conn.cursor() as cur:
            cur.execute(
                "SELECT t.criterion_id, t.facts_hash, t.nct_id, t.criterion_kind, t.facts_z, t.first_ts, c.text, "
                "  x.patient_id || '|' || x.request_id, x.blocking, x.to_confirm "
                "FROM judge_tasks t LEFT JOIN criteria c ON c.criterion_id = t.criterion_id "
                "LEFT JOIN LATERAL (SELECT r.patient_id, r.request_id, p.blocking, p.to_confirm "
                "    FROM judge_requests r LEFT JOIN pair_status p ON p.patient_id = r.patient_id "
                "      AND p.nct_id = r.nct_id "
                "    WHERE r.criterion_id = t.criterion_id AND r.facts_hash = t.facts_hash "
                "    ORDER BY r.batch_id, r.patient_id, r.src, r.seq LIMIT 1) x ON TRUE "
                f"WHERE t.status = 'open' ORDER BY {order}, t.first_batch, t.criterion_id, t.facts_hash "
                "LIMIT %s", (limit,))
            rows = cur.fetchall()
        self.conn.commit()
        return rows

    def _judge_and_store(self, tasks: list[tuple]) -> list[tuple[str, str]]:
        reqs, by_rid = [], {}
        for cid, h, nct, kind, fz, first_ts, text, first, blocking, to_confirm in tasks:
            pid, _, rid = (first or "|").partition("|")
            req = {"request_id": rid or None, "patient_id": pid or None, "trial_id": nct, "criterion_id": cid,
                   "criterion_text": text, "criterion_kind": kind,
                   "ts": int(first_ts.timestamp()) if first_ts is not None else None, "facts_hash": h,
                   "facts": json.loads(zlib.decompress(bytes(fz))) if fz is not None else None,
                   # not in the contract: the pair's items left (priority hint for the service)
                   "pair_blocking": blocking, "pair_to_confirm": to_confirm}
            reqs.append(req)
            by_rid[(cid, h)] = req
        t0 = time.perf_counter()
        answers = self.judge(reqs)
        self.stats["judge_ms"] += int((time.perf_counter() - t0) * 1000)
        stored = []
        now = _iso()
        with self.conn.cursor() as cur:
            for a in answers:
                k = (str(a.get("criterion_id")), str(a.get("facts_hash")))
                if k not in by_rid or a.get("verdict") not in ("met", "not_met", "unknown"):
                    self.stats["answers_without_task"] += 1
                    continue
                vals = [a.get(f) for f in ANSWER_STORE]
                vals[-1] = vals[-1] or now
                cur.execute("UPDATE judge_tasks SET status = 'answered', verdict = %s, confidence = %s, tier = %s, "
                            "model = %s, evidence = %s, prompt_version = %s, latency_ms = %s, cost_usd = %s, "
                            "answered_at = %s, stored_at = now() "
                            "WHERE criterion_id = %s AND facts_hash = %s AND status = 'open'", (*vals, *k))
                if cur.rowcount:
                    stored.append(k)
        self.conn.commit()
        self.stats["tasks_judged"] += len(stored)
        return stored

    def _query_undelivered(self, where: str, params: tuple, limit: int, keys: list[tuple] | None = None
                           ) -> list[tuple]:
        sel = ("SELECT DISTINCT ON (r.request_id) r.request_id, r.patient_id, r.nct_id, r.criterion_id, "
               "r.facts_hash, " + ", ".join("t." + f for f in ANSWER_STORE) + " "
               "FROM judge_requests r JOIN judge_tasks t "
               "  ON t.criterion_id = r.criterion_id AND t.facts_hash = r.facts_hash ")
        if keys is not None:
            sel += "JOIN unnest(%s::text[], %s::text[]) AS k(cid, h) ON k.cid = r.criterion_id AND k.h = r.facts_hash "
            params = ([k[0] for k in keys], [k[1] for k in keys]) + tuple(params)
        sql = (sel + "WHERE r.request_id IS NOT NULL AND " + where +
               " AND NOT EXISTS (SELECT 1 FROM judge_deliveries d WHERE d.request_id = r.request_id) "
               "ORDER BY r.request_id LIMIT %s")
        with self.conn.cursor() as cur:
            cur.execute(sql, (*params, limit))
            rows = cur.fetchall()
        self.conn.commit()
        return rows

    def _deliver_tasks(self, keys: list[tuple[str, str]]) -> int:
        n = 0
        while True:
            rows = self._query_undelivered("TRUE", (), self.deliver_chunk, keys)
            if not rows:
                return n
            n += self._deliver(rows)

    # -- Kafka ------------------------------------------------------------------------------------------

    def _deliver(self, rows: list[tuple]) -> int:
        """Produce one answer message per request row, flush, then record the deliveries."""
        t0 = time.perf_counter()
        # deterministic order: by patient, then request id (the message order is what the operator sees)
        rows = sorted(rows, key=lambda r: (r[1], r[0]))
        for r in rows:
            rid, pid, nct, cid, h = r[:5]
            a = dict(zip(ANSWER_STORE, r[5:]))
            if isinstance(a.get("answered_at"), datetime):
                a["answered_at"] = a["answered_at"].isoformat(timespec="milliseconds")
            msg = {"request_id": rid, "patient_id": pid, "trial_id": nct, "criterion_id": cid, "facts_hash": h, **a}
            key, value = encode_answer(msg)
            self._produce(key, value)
        left = self.producer.flush(60)
        if left:
            raise RuntimeError(f"Kafka flush left {left} answer messages undelivered")
        self.flushes += 1
        if self.crash_after_flush is not None and self.flushes >= self.crash_after_flush:
            # test hook: die after Kafka has the answers and before they are recorded as delivered
            self.log(f"[bridge] crash hook: hard exit after flush {self.flushes} ({len(rows)} answers unrecorded)")
            import os

            os._exit(137)
        with self.conn.cursor() as cur:
            with cur.copy("COPY judge_deliveries (request_id, patient_id, criterion_id, facts_hash) FROM STDIN") as cp:
                for r in rows:
                    cp.write_row((r[0], r[1], r[3], r[4]))
        self.conn.commit()
        self.stats["delivered"] += len(rows)
        self.stats["produce_ms"] += int((time.perf_counter() - t0) * 1000)
        return len(rows)

    def _produce(self, key: bytes, value: bytes) -> None:
        while True:
            try:
                self.producer.produce(self.topic, value=value, key=key)
                return
            except BufferError:
                self.producer.poll(0.5)
