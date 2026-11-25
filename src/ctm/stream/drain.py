"""Batch drain: after the replay reached the end of the window, judge the latest pending requests in chunks.

Meant for a slow, priced judge (a provider's Batch API: minutes per call, a hard budget). Used by
``jobs/11_judge_bridge.py --judge-batch module:function``. Steps:

1. **select** the latest request of every (patient, criterion) (``judge_latest``) whose task is not answered
   yet and whose pair is still tracked and not ruled out (``pair_status``); optional filters: patients,
   ``max_to_confirm`` (pairs with at most N items left, all kinds), ``limit``; order ``priority`` (fewest items
   left first) or ``fifo``.
2. **fact views**: requests of large rule sets carry no fact view (``--no-facts-view``). The drain asks the
   operator for them (``view_request`` messages on the patient's key; the operator answers from the current
   state without changing it). A view comes back only if the request's ``facts_hash`` is still the current
   one; otherwise the task is ``stale`` (an answer would be dropped anyway) and is not sent.
3. **chunks**: tasks go to the judge in chunks. Before a chunk is sent its membership is recorded
   (``judge_tasks.chunk_id``, ``judge_chunks.status = 'sent'``); after the judge returns, the answers are
   stored on the tasks (``answered``), then delivered through the normal answer path (Kafka, same key; the
   engine applies them under the same hash rules) and recorded (``delivered``).
4. **budget**: ``max_requests`` / ``max_usd`` (with ``usd_per_request``) are checked before every chunk,
   counting every chunk ever sent in this schema; the drain stops before the chunk that would cross a limit.

Resume after a crash: chunks ``answered`` are only delivered again (no judge call); chunks ``sent`` (the
crash came while the judge was working) are sent again with the same ``chunk_id`` and the same requests -
a judge function that accepts ``chunk_id`` can use it to pick up the batch it already started instead of
paying twice; one that does not is called again. Answers a chunk did not return stay pending for a later run.
"""

from __future__ import annotations

import inspect
import json
import os
import time
import zlib
from collections import Counter
from datetime import datetime, timezone
from typing import Callable

from .bridge import ANSWER_STORE, _iso
from .messages import encode_answer, encode_view_request


def criterion_order(criterion_id: str, kind: str | None, n_facts: int | None, first: str = "given") -> tuple:
    """Which pending text criterion of a pair to ask first (smaller first).

    ``given``: the order in the trial text - inclusion criteria, then exclusion criteria, each by number.
    ``likely-rule-out``: a static prior, no model and no answers involved. A text criterion rules a pair out
    when an exclusion is met or an inclusion is not met. So: (0) exclusion criteria whose fact view is not
    empty (the patient has records the exclusion talks about), (1) inclusion criteria with an empty view
    (nothing in the record supports what the trial requires), (2) inclusion criteria with facts, (3) exclusion
    criteria with an empty view last (the judging service answers those "not met" without a model, so they
    can never rule a pair out). Ties: ``given``."""
    parts = criterion_id.rsplit(":", 2)
    sec = parts[-2] if len(parts) == 3 else ""
    try:
        num = int(parts[-1])
    except ValueError:
        num = 0
    given = (0 if sec == "inc" else 1, num, criterion_id)
    if first == "given":
        return given
    exc = (kind == "exclusion") or (kind is None and sec == "exc")
    empty = n_facts == 0  # unknown (view not fetched yet) counts as "has facts", which ~99% of tasks have
    cls = (3 if empty else 0) if exc else (1 if empty else 2)
    return (cls, *given)


def _bucket(n) -> str:
    if n is None:
        return "unknown"
    return str(n) if n < 3 else "3+"


class BatchDrain:
    def __init__(self, conn, producer, topic: str, judge_batch: Callable, *, chunk_size: int = 1000,
                 max_requests: int | None = None, max_usd: float | None = None, usd_per_request: float = 0.0,
                 patients: list[str] | None = None, max_to_confirm: int | None = None, limit: int | None = None,
                 order: str = "priority", include_ruled_out: bool = False, view_timeout_s: float = 900,
                 label: str = "", crash_after: tuple[str, int] | None = None, log=print):
        self.conn, self.producer, self.topic, self.judge = conn, producer, topic, judge_batch
        self.chunk_size = chunk_size
        self.max_requests, self.max_usd, self.usd = max_requests, max_usd, float(usd_per_request or 0)
        self.patients, self.max_to_confirm, self.limit = patients, max_to_confirm, limit
        self.order, self.include_ruled_out = order, include_ruled_out
        self.view_timeout_s, self.label, self.crash_after, self.log = view_timeout_s, label, crash_after, log
        try:
            self._takes_chunk = "chunk_id" in inspect.signature(judge_batch).parameters
        except (TypeError, ValueError):
            self._takes_chunk = False
        self.stats = Counter()

    # -- selection --------------------------------------------------------------------------------------

    def _q(self, sql: str, params=()) -> list[tuple]:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall() if cur.description else []
        self.conn.commit()
        return rows

    def select(self) -> list[tuple]:
        """Latest pending requests: (patient, criterion, nct, hash, request_id, kind, ts, items_left, status,
        n_facts, view_status).

        ``items_left`` is ``pair_status.blocking``: on a candidate pair, every pending item of every kind (text,
        rule-unknown, partial rule, human, unobservable, unclear polarity) - the same count as the offline replay's
        "items left" and the web pages. (``pair_status.to_confirm`` counts only human / unobservable items.)
        ``n_facts`` / ``view_status``: known once the task's fact view was fetched, else None."""
        where = ["l.request_id IS NOT NULL", "p.tracked"]
        params: list = []
        if not self.include_ruled_out:
            where.append("p.status <> 'ineligible'")
        if self.max_to_confirm is not None:
            where.append("p.blocking <= %s")
            params.append(self.max_to_confirm)
        if self.patients is not None:
            where.append("l.patient_id = ANY(%s)")
            params.append(self.patients)
        # pending: no task yet, or a task that is still open and not known to be stale
        where.append("(t.criterion_id IS NULL OR (t.status = 'open' AND coalesce(t.view_status, 'current') = 'current'))")
        order = ("p.blocking, l.ts, l.patient_id, l.criterion_id" if self.order == "priority"
                 else "l.ts, l.patient_id, l.criterion_id")
        sql = ("SELECT l.patient_id, l.criterion_id, l.nct_id, l.facts_hash, l.request_id, l.criterion_kind, "
               "extract(epoch FROM l.ts)::bigint, p.blocking, p.status, t.n_facts, t.view_status "
               "FROM judge_latest l JOIN pair_status p ON p.patient_id = l.patient_id AND p.nct_id = l.nct_id "
               "LEFT JOIN judge_tasks t ON t.criterion_id = l.criterion_id AND t.facts_hash = l.facts_hash "
               f"WHERE {' AND '.join(where)} ORDER BY {order}")
        if self.limit:
            sql += " LIMIT %s"
            params.append(self.limit)
        return self._q(sql, tuple(params))

    def dry_run(self, one_per_pair: bool = False, first: str = "given", fetch_views: bool = False) -> dict:
        """What would be sent; nothing is sent to the judge. ``fetch_views`` (needs the stream running) asks the
        operator for the fact views first, so the with-facts / zero-facts split (and the likely-rule-out order) is
        exact; it creates task rows and changes no result."""
        rows = self.select()
        if fetch_views and rows:
            self._ensure_tasks(rows)
            self._fetch_views(rows)
            rows = self.select()
        all_latest = self._q("SELECT count(*) FROM judge_latest")[0][0]
        out = {"latest_requests_total": all_latest, "selected_requests": len(rows),
               "selected_tasks": len({(r[1], r[3]) for r in rows}),
               "by_pair_status": dict(Counter(r[8] for r in rows)),
               "items_left": "pair_status.blocking: every pending item of the pair, all kinds",
               "by_items_left": dict(sorted(Counter(_bucket(r[7]) for r in rows).items())),
               "by_kind": dict(Counter(r[5] for r in rows)),
               "patients": len({r[0] for r in rows}), "pairs": len({(r[0], r[2]) for r in rows})}
        if one_per_pair:
            # round 1 only: one pending criterion per pair, distinct tasks; later rounds depend on the answers
            sel = self.round1(rows, first)
            out["mode"] = f"one_per_pair round 1 (first={first}); later rounds depend on the answers"
            if first == "likely-rule-out" and any(r[9] is None for r in rows):
                out["round1_order_note"] = ("fact counts unknown until views are fetched (--fetch-views): the "
                                            "likely-rule-out choice used here assumes every task has facts; tasks "
                                            "without facts are often shared between pairs, so the real round 1 can "
                                            "differ a lot - use --fetch-views for the exact number")
        else:
            sel = rows
            out["mode"] = "everything at once"
        tasks: dict = {}
        for r in sel:
            k = (r[1], r[3])
            if k not in tasks or (r[7] is not None and (tasks[k][7] is None or r[7] < tasks[k][7])):
                tasks[k] = r
        out["requests_to_send"] = len(tasks)
        out["requests_to_send_by_items_left"] = dict(sorted(Counter(_bucket(r[7]) for r in tasks.values()).items()))
        out["requests_to_send_by_kind"] = dict(Counter(r[5] for r in tasks.values()))
        known = [r for r in tasks.values() if r[9] is not None]
        if len(known) == len(tasks):
            wf = sum(1 for r in known if r[9] > 0)
            out["facts"] = {"with_facts": wf, "zero_facts": len(known) - wf,
                            "with_facts_by_kind": dict(Counter(r[5] for r in known if r[9] > 0)),
                            "zero_facts_by_kind": dict(Counter(r[5] for r in known if r[9] == 0)),
                            "with_facts_by_items_left": dict(sorted(Counter(_bucket(r[7]) for r in known
                                                                            if r[9] > 0).items()))}
            out["paid_requests"] = wf
            out["note"] = "zero-facts requests are answered without a model call by the judging service"
        else:
            out["facts"] = (f"unknown until views are fetched ({len(known)} of {len(tasks)} known; "
                            f"--fetch-views with the stream running makes it exact)")
            out["paid_requests"] = None
        out.update({"usd_per_request": self.usd, "est_usd": round(len(tasks) * self.usd, 4),
                    "est_usd_paid_only": (round(out["paid_requests"] * self.usd, 4)
                                          if out["paid_requests"] is not None else None),
                    "already_sent_requests": self._sent()[0],
                    "filters": {"patients_file": None if self.patients is None else len(self.patients),
                                "max_to_confirm (items left, all kinds)": self.max_to_confirm, "limit": self.limit,
                                "order": self.order, "include_ruled_out": self.include_ruled_out}})
        if self.max_requests is not None or self.max_usd is not None:
            cap = len(tasks)
            if self.max_requests is not None:
                cap = min(cap, max(0, self.max_requests - out["already_sent_requests"]))
            if self.max_usd is not None and self.usd > 0:
                cap = min(cap, int(max(0.0, self.max_usd - self._sent()[1]) / self.usd))
            out["within_budget_tasks"] = cap
        return out

    # -- run --------------------------------------------------------------------------------------------

    @staticmethod
    def round1(rows: list[tuple], first: str) -> list[tuple]:
        """The rows round 1 of the round mode would pick: per pair, the first pending criterion by ``first``
        (rows whose view is known not to be current are left out, as the round mode does)."""
        by_pair: dict[tuple, list] = {}
        for x in rows:
            if x[10] is not None and x[10] != "current":
                continue
            by_pair.setdefault((x[0], x[2]), []).append(x)
        return [min(xs, key=lambda x: criterion_order(x[1], x[5], x[9], first)) for xs in by_pair.values()]

    def _sent(self) -> tuple[int, float]:
        r = self._q("SELECT coalesce(sum(n_tasks), 0), coalesce(sum(est_usd), 0) FROM judge_chunks")[0]
        return int(r[0]), float(r[1])

    def run(self) -> dict:
        self.recover()
        rows = self.select()
        self.stats["selected_requests"] = len(rows)
        if not rows:
            self.log("[drain] nothing pending")
            return dict(self.stats)
        self._ensure_tasks(rows)
        self._fetch_views(rows)
        # the tasks to send, in selection order, only those with a current view
        cur_tasks = {(c, h): (fz, kind, text) for c, h, fz, kind, text in self._q(
            "SELECT t.criterion_id, t.facts_hash, t.facts_z, t.criterion_kind, c.text FROM judge_tasks t "
            "LEFT JOIN criteria c ON c.criterion_id = t.criterion_id "
            "WHERE t.status = 'open' AND t.view_status = 'current' AND t.criterion_id = ANY(%s)",
            (list({r[1] for r in rows}),))}
        order, seen = [], set()
        for r in rows:
            k = (r[1], r[3])
            if k in cur_tasks and k not in seen:
                seen.add(k)
                order.append((k, r))
        self.stats["tasks_to_send"] = len(order)
        for i in range(0, len(order), self.chunk_size):
            part = order[i:i + self.chunk_size]
            if not self._budget_ok(len(part)):
                break
            reqs = [self._request(k, r, *cur_tasks[k]) for k, r in part]
            cid = self._new_chunk([k for k, _ in part], reqs)
            self._judge_chunk(cid, reqs)
        return dict(self.stats)

    # -- rounds: one pending text criterion per pair at a time ---------------------------------------

    def run_rounds(self, rounds: int | None = None, first: str = "given", apply_timeout_s: float = 900) -> dict:
        """Each round sends at most one pending text criterion per candidate pair, delivers the answers, waits
        until the operator applied them, and starts the next round from the new pair statuses. Pending tasks
        of pairs an earlier answer ruled out are marked ``skipped_ruled_out`` and never sent. Stops when no
        candidate pair has a pending text criterion, after ``rounds`` rounds, or at the budget limit."""
        self.recover()
        # the candidate pairs when the round drain first started (kept across restarts)
        if not self._q("SELECT count(*) FROM judge_drain_pairs")[0][0]:
            self._q("INSERT INTO judge_drain_pairs (patient_id, nct_id) SELECT patient_id, nct_id FROM pair_status "
                    "WHERE tracked AND status <> 'ineligible'")
        start = {(p, n) for p, n in self._q("SELECT patient_id, nct_id FROM judge_drain_pairs")}
        per_round = []
        r = 0
        base_label = self.label
        while rounds is None or r < rounds:
            r += 1
            self.label = f"{base_label}:r{r}"
            skipped = self._skip_ruled_out(start)
            rows = self.select()
            if not rows:
                per_round.append({"round": r, "pairs": 0, "requests": 0, "skipped_ruled_out": skipped})
                break
            self._ensure_tasks(rows)
            self._fetch_views(rows)
            info = {(c, h): (fz, kind, text, nf) for c, h, fz, kind, text, nf in self._q(
                "SELECT t.criterion_id, t.facts_hash, t.facts_z, t.criterion_kind, c.text, t.n_facts FROM judge_tasks t "
                "LEFT JOIN criteria c ON c.criterion_id = t.criterion_id WHERE t.status = 'open' "
                "AND t.view_status = 'current' AND t.criterion_id = ANY(%s)", (list({x[1] for x in rows}),))}
            by_pair: dict[tuple, list] = {}
            for x in rows:
                if (x[1], x[3]) in info:
                    by_pair.setdefault((x[0], x[2]), []).append(x)
            chosen, seen = [], set()
            for pair, xs in by_pair.items():
                x = min(xs, key=lambda x: criterion_order(x[1], x[5], info[(x[1], x[3])][3], first))
                k = (x[1], x[3])
                if k not in seen:
                    seen.add(k)
                    chosen.append((k, x))
            # keep the selection order (priority) between pairs
            pos = {id(x): i for i, x in enumerate(rows)}
            chosen.sort(key=lambda kx: pos[id(kx[1])])
            before = self.stats["requests_sent"]
            delivered_ids: list[str] = []
            stop = False
            for i in range(0, len(chosen), self.chunk_size):
                part = chosen[i:i + self.chunk_size]
                if not self._budget_ok(len(part)):
                    stop = True
                    break
                reqs = [self._request(k, x, *info[k][:3]) for k, x in part]
                cid = self._new_chunk([k for k, _ in part], reqs)
                self._judge_chunk(cid, reqs)
                delivered_ids += [x[0] for x in self._q("SELECT l.request_id FROM judge_tasks t JOIN judge_latest l "
                                                        "ON l.criterion_id = t.criterion_id AND l.facts_hash = "
                                                        "t.facts_hash WHERE t.chunk_id = %s AND t.status = 'answered'",
                                                        (cid,))]
            per_round.append({"round": r, "pairs": len(by_pair), "requests": self.stats["requests_sent"] - before,
                              "answers_delivered": len(delivered_ids), "skipped_ruled_out": skipped})
            self.log(f"[drain] round {r}: {per_round[-1]}")
            if delivered_ids:
                self._wait_applied(delivered_ids, apply_timeout_s)
            if stop or self.stats["requests_sent"] == before:
                break
        out = dict(self.stats)
        out["rounds"] = per_round
        return out

    def _budget_ok(self, n: int) -> bool:
        n_sent, usd_sent = self._sent()
        if self.max_requests is not None and n_sent + n > self.max_requests:
            self.log(f"[drain] budget: stopping before a chunk of {n} requests ({n_sent} sent, "
                     f"max_requests {self.max_requests})")
            self.stats["stopped_by_budget"] = 1
            return False
        if self.max_usd is not None and usd_sent + n * self.usd > self.max_usd + 1e-9:
            self.log(f"[drain] budget: stopping before a chunk of {n} requests (${usd_sent:.4f} spent, would be "
                     f"${usd_sent + n * self.usd:.4f} > ${self.max_usd})")
            self.stats["stopped_by_budget"] = 1
            return False
        return True

    def _skip_ruled_out(self, start: set) -> int:
        """Pending latest requests of pairs that were candidates when the drain started and are ruled out now."""
        rows = self._q("SELECT l.patient_id, l.nct_id, l.criterion_id, l.facts_hash, l.criterion_kind "
                       "FROM judge_latest l JOIN pair_status p ON p.patient_id = l.patient_id AND p.nct_id = l.nct_id "
                       "LEFT JOIN judge_tasks t ON t.criterion_id = l.criterion_id AND t.facts_hash = l.facts_hash "
                       "WHERE p.tracked AND p.status = 'ineligible' AND l.request_id IS NOT NULL "
                       "AND (t.criterion_id IS NULL OR t.status = 'open')")
        keys = {(c, h): k for p, n, c, h, k in rows if (p, n) in start}
        if keys:
            # a task (criterion, facts hash) can be the latest request of several patients (no facts at all):
            # skip it only if no candidate pair still waits for it
            still = {(c, h) for c, h in self._q(
                "SELECT l.criterion_id, l.facts_hash FROM judge_latest l JOIN pair_status p "
                "ON p.patient_id = l.patient_id AND p.nct_id = l.nct_id "
                "WHERE p.tracked AND p.status <> 'ineligible' AND l.criterion_id = ANY(%s)",
                (list({c for c, _ in keys}),))}
            keys = {k: v for k, v in keys.items() if k not in still}
        if not keys:
            return 0
        with self.conn.cursor() as cur:
            cur.executemany("INSERT INTO judge_tasks (criterion_id, facts_hash, criterion_kind, status, stored_at) "
                            "VALUES (%s, %s, %s, 'skipped_ruled_out', now()) ON CONFLICT (criterion_id, facts_hash) "
                            "DO UPDATE SET status = 'skipped_ruled_out', stored_at = now() "
                            "WHERE judge_tasks.status = 'open'", [(c, h, k) for (c, h), k in keys.items()])
        self.conn.commit()
        self.stats["skipped_ruled_out"] += len(keys)
        return len(keys)

    def _wait_applied(self, request_ids: list[str], timeout_s: float) -> None:
        """Wait until the operator has consumed every delivered answer (rows in judge_answers)."""
        t0 = time.time()
        want = len(set(request_ids))
        while time.time() - t0 < timeout_s:
            got = self._q("SELECT count(DISTINCT request_id) FROM judge_answers WHERE request_id = ANY(%s)",
                          (list(set(request_ids)),))[0][0]
            if got >= want:
                time.sleep(2)  # the pair rows are written in the same transaction; a little slack for the next read
                self.stats["apply_wait_s"] += round(time.time() - t0, 1)
                return
            time.sleep(2)
        raise RuntimeError(f"the stream did not apply {want} answers within {timeout_s} s (is it running?)")

    def recover(self) -> None:
        for cid, status in self._q("SELECT chunk_id, status FROM judge_chunks WHERE status <> 'delivered' "
                                   "ORDER BY chunk_id"):
            if status == "sent":
                self.log(f"[drain] resume: chunk {cid} was sent but its answers were not stored; sending it again"
                         + (" with the same chunk_id" if self._takes_chunk else ""))
                reqs = self._chunk_requests(cid)
                self.stats["chunks_resent"] += 1
                self._judge_chunk(cid, reqs, resumed=True)
            else:  # answered: only deliver
                self.log(f"[drain] resume: chunk {cid} has answers; delivering them (no judge call)")
                self.stats["chunks_redelivered"] += 1
                self._deliver_chunk(cid)

    # -- steps ------------------------------------------------------------------------------------------

    def _ensure_tasks(self, rows) -> None:
        with self.conn.cursor() as cur:
            cur.execute("CREATE TEMP TABLE IF NOT EXISTS _sel (criterion_id text, facts_hash text, nct_id text, "
                        "criterion_kind text, ts timestamptz) ON COMMIT DROP")
            with cur.copy("COPY _sel FROM STDIN") as cp:
                for r in {(r[1], r[3]): r for r in rows}.values():
                    cp.write_row((r[1], r[3], r[2], r[5], datetime.fromtimestamp(r[6], tz=timezone.utc)))
            cur.execute("INSERT INTO judge_tasks (criterion_id, facts_hash, nct_id, criterion_kind, first_ts) "
                        "SELECT criterion_id, facts_hash, nct_id, criterion_kind, ts FROM _sel "
                        "ON CONFLICT (criterion_id, facts_hash) DO NOTHING")
            self.stats["tasks_created"] += cur.rowcount
        self.conn.commit()

    def _fetch_views(self, rows) -> None:
        """Ask the operator for the fact view of every selected task that has none yet; wait for the replies."""
        need = {(c, h) for c, h in self._q(
            "SELECT criterion_id, facts_hash FROM judge_tasks WHERE status = 'open' AND view_status IS NULL "
            "AND criterion_id = ANY(%s)", (list({r[1] for r in rows}),))}
        want = [r for r in rows if (r[1], r[3]) in need]
        if not want:
            return
        sent = set()
        for r in want:
            if (r[1], r[3]) in sent:
                continue
            sent.add((r[1], r[3]))
            key, value = encode_view_request(r[0], r[1], r[3], r[6])
            self._produce(key, value)
        self.producer.flush(60)
        self.stats["view_requests"] += len(sent)
        self.log(f"[drain] asked the operator for {len(sent)} fact views; waiting")
        t0 = time.time()
        while time.time() - t0 < self.view_timeout_s:
            left = self._q("SELECT count(*) FROM judge_tasks WHERE status = 'open' AND view_status IS NULL "
                           "AND criterion_id = ANY(%s)", (list({k[0] for k in sent}),))[0][0]
            if left == 0:
                break
            time.sleep(2)
        st = dict(self._q("SELECT coalesce(view_status, 'no reply'), count(*) FROM judge_tasks "
                          "WHERE criterion_id = ANY(%s) AND status = 'open' GROUP BY 1",
                          (list({k[0] for k in sent}),)))
        self.stats["views_wait_s"] = round(time.time() - t0, 1)
        self.log(f"[drain] fact views: {st}")
        for k, v in st.items():
            self.stats[f"view_{k}"] += v

    def _request(self, k, r, fz, kind, text) -> dict:
        return {"request_id": r[4], "patient_id": r[0], "trial_id": r[2], "criterion_id": k[0],
                "criterion_text": text, "criterion_kind": kind or r[5], "ts": r[6], "facts_hash": k[1],
                "facts": json.loads(zlib.decompress(bytes(fz))) if fz is not None else None,
                # not in the contract: items left on the pair, all kinds (priority hint for the service)
                "pair_blocking": r[7], "pair_to_confirm": r[7]}

    def _new_chunk(self, keys, reqs) -> int:
        with self.conn.cursor() as cur:
            cur.execute("SELECT coalesce(max(chunk_id), 0) + 1 FROM judge_chunks")
            cid = cur.fetchone()[0]
            cur.execute("INSERT INTO judge_chunks (chunk_id, label, n_tasks, n_requests, est_usd, status) "
                        "VALUES (%s, %s, %s, %s, %s, 'sent')", (cid, self.label, len(keys), len(reqs),
                                                                 round(len(reqs) * self.usd, 6)))
            cur.execute("UPDATE judge_tasks t SET chunk_id = %s FROM unnest(%s::text[], %s::text[]) AS k(c, h) "
                        "WHERE t.criterion_id = k.c AND t.facts_hash = k.h",
                        (cid, [k[0] for k in keys], [k[1] for k in keys]))
        self.conn.commit()
        self.stats["chunks_sent"] += 1
        self.stats["requests_sent"] += len(reqs)
        return cid

    def _chunk_requests(self, cid: int) -> list[dict]:
        rows = self._q(
            "SELECT DISTINCT ON (t.criterion_id, t.facts_hash) l.patient_id, t.criterion_id, l.nct_id, t.facts_hash, "
            "l.request_id, t.criterion_kind, extract(epoch FROM l.ts)::bigint, p.blocking, p.status, t.facts_z, "
            "c.text FROM judge_tasks t JOIN judge_latest l ON l.criterion_id = t.criterion_id "
            "AND l.facts_hash = t.facts_hash LEFT JOIN pair_status p ON p.patient_id = l.patient_id "
            "AND p.nct_id = l.nct_id LEFT JOIN criteria c ON c.criterion_id = t.criterion_id "
            "WHERE t.chunk_id = %s AND t.status = 'open' ORDER BY t.criterion_id, t.facts_hash, l.patient_id", (cid,))
        return [self._request((r[1], r[3]), r[:9], r[9], r[5], r[10]) for r in rows]

    def _judge_chunk(self, cid: int, reqs: list[dict], resumed: bool = False) -> None:
        t0 = time.perf_counter()
        answers = self.judge(reqs, chunk_id=cid) if self._takes_chunk else self.judge(reqs)
        self.stats["judge_s"] += round(time.perf_counter() - t0, 3)
        self._hook("sent", cid)
        keys = {(r["criterion_id"], r["facts_hash"]) for r in reqs}
        now = _iso()
        n = 0
        with self.conn.cursor() as cur:
            for a in answers:
                k = (str(a.get("criterion_id")), str(a.get("facts_hash")))
                if k not in keys or a.get("verdict") not in ("met", "not_met", "unknown"):
                    self.stats["answers_without_task"] += 1
                    continue
                vals = [a.get(f) for f in ANSWER_STORE]
                vals[-1] = vals[-1] or now
                cur.execute("UPDATE judge_tasks SET status = 'answered', verdict = %s, confidence = %s, tier = %s, "
                            "model = %s, evidence = %s, prompt_version = %s, latency_ms = %s, cost_usd = %s, "
                            "answered_at = %s, stored_at = now() WHERE criterion_id = %s AND facts_hash = %s "
                            "AND status = 'open'", (*vals, *k))
                n += cur.rowcount
            cur.execute("UPDATE judge_chunks SET status = 'answered', answered_at = now(), n_answers = %s "
                        "WHERE chunk_id = %s", (n, cid))
        self.conn.commit()
        self.stats["answers_stored"] += n
        self.stats["answers_missing"] += len(reqs) - n
        self.log(f"[drain] chunk {cid}: {len(reqs)} requests, {n} answers" + (" (resumed)" if resumed else ""))
        self._hook("answered", cid)
        self._deliver_chunk(cid)

    def _deliver_chunk(self, cid: int) -> None:
        rows = self._q(
            "SELECT l.request_id, l.patient_id, l.nct_id, l.criterion_id, l.facts_hash, "
            + ", ".join("t." + f for f in ANSWER_STORE) +
            " FROM judge_tasks t JOIN judge_latest l ON l.criterion_id = t.criterion_id AND l.facts_hash = t.facts_hash "
            "WHERE t.chunk_id = %s AND t.status = 'answered' ORDER BY l.patient_id, l.request_id", (cid,))
        for r in rows:
            a = dict(zip(ANSWER_STORE, r[5:]))
            if isinstance(a.get("answered_at"), datetime):
                a["answered_at"] = a["answered_at"].isoformat(timespec="milliseconds")
            msg = {"request_id": r[0], "patient_id": r[1], "trial_id": r[2], "criterion_id": r[3], "facts_hash": r[4],
                   **a}
            self._produce(*encode_answer(msg))
        left = self.producer.flush(60)
        if left:
            raise RuntimeError(f"Kafka flush left {left} answer messages undelivered")
        with self.conn.cursor() as cur:
            cur.executemany("INSERT INTO judge_deliveries (request_id, patient_id, criterion_id, facts_hash) "
                            "VALUES (%s, %s, %s, %s) ON CONFLICT (request_id) DO NOTHING",
                            [(r[0], r[1], r[3], r[4]) for r in rows])
            cur.execute("UPDATE judge_chunks SET status = 'delivered', delivered_at = now(), n_delivered = %s "
                        "WHERE chunk_id = %s", (len(rows), cid))
        self.conn.commit()
        self.stats["answers_delivered"] += len(rows)

    def _hook(self, at: str, cid: int) -> None:
        if self.crash_after is not None and self.crash_after == (at, cid):
            self.log(f"[drain] crash hook: hard exit after chunk {cid} was {at}")
            os._exit(137)

    def _produce(self, key: bytes, value: bytes) -> None:
        while True:
            try:
                self.producer.produce(self.topic, value=value, key=key)
                return
            except BufferError:
                self.producer.poll(0.5)
