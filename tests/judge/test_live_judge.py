"""The live demo judge worker (ctm.judge.live): caps, de-duplication, order of questions, stub answers.

No database, Kafka or model: the drain helpers are replaced by fakes.
"""

from __future__ import annotations

import json

import pytest

from ctm.judge.live import (HARD_MAX_USD, STUB_LIVE_MODEL, CapReached, LiveJudge, LiveJudgeConfig, StubAsker,
                            check_caps, read_status, shortcut_verdict)
from ctm.match.judging import stub_verdict

FACTS = {"n_facts": 1,
         "items": [{"key": "cond:SNOMED:1", "kind": "condition", "display": "x", "periods": [["2017-01-01", None]]}]}


def req(cid="N1:inc:1", h="h1", kind="inclusion", facts=FACTS, rid=None):
    return {"request_id": rid or f"r-{cid}-{h}", "patient_id": "p1", "trial_id": cid.split(":")[0], "criterion_id": cid,
            "criterion_text": "some text", "criterion_kind": kind, "ts": 0, "facts_hash": h, "facts": facts}


class CostAsker:
    """A priced asker without a model: fixed cost and worst case per call."""

    mode = "live"
    model = "fake-priced"
    prompt_version = "v"

    def __init__(self, cost=0.1, worst=0.3):
        self.cost, self.worst, self.calls = cost, worst, 0

    def worst_usd(self, r):
        return self.worst

    def ask(self, r):
        self.calls += 1
        return {"request_id": r["request_id"], "patient_id": r["patient_id"], "trial_id": r["trial_id"],
                "criterion_id": r["criterion_id"], "facts_hash": r["facts_hash"], "verdict": "met", "confidence": 0.9,
                "tier": "cloud", "model": self.model, "evidence": "", "prompt_version": "v", "latency_ms": 5,
                "cost_usd": self.cost, "answered_at": "2026-12-03T00:00:00Z"}


def make(tmp_path, asker=None, **kw):
    kw.setdefault("injections_path", tmp_path / "injections.jsonl")
    cfg = LiveJudgeConfig(mode=(asker or StubAsker()).mode, status_path=tmp_path / "status.json",
                          asked_path=tmp_path / "asked.jsonl", **kw)
    return LiveJudge(None, None, "topic", asker or StubAsker(), cfg, sleep=lambda s: None, log=lambda m: None)


def sent(lj, eid, promised=None):
    """A record sent from the page (the injection log line the web service writes); ``promised``: the criterion
    of a model-question scenario, None for a rule-out scenario."""
    kind = "model_question" if promised else "rule_out"
    with open(lj.cfg.injections_path, "a", encoding="utf-8") as f:
        f.write(json.dumps({"event_id": eid, "kind": kind, "patient_id": "p9", "ts": 1,
                            "expect": {"kind": kind, "criterion_id": promised}}) + "\n")


def trace(eid, *rids):
    """The stream's trace row of a sent record: the requests its burst raised."""
    return json.dumps({"event_id": eid, "requests": [{"request_id": r} for r in rids]})


def test_caps_are_checked_and_over_one_dollar_is_refused():
    check_caps("stub", 0.5, 300, 1.0)
    check_caps("live", HARD_MAX_USD, None, 0.5)
    for bad in (dict(max_usd=1.01), dict(max_usd=5.0), dict(max_usd=-1), dict(rate=0), dict(rate=10),
                dict(max_requests=-1), dict(mode="batch")):
        args = {"mode": "live", "max_usd": 0.5, "max_requests": 10, "rate": 1.0, **bad}
        with pytest.raises(ValueError):
            check_caps(**args)

def test_the_worker_refuses_a_cap_over_one_dollar(tmp_path):
    with pytest.raises(ValueError):
        make(tmp_path, max_usd=2.0)
    assert not (tmp_path / "status.json").exists()


def test_stub_answers_are_marked_and_cost_nothing(tmp_path):
    lj = make(tmp_path)
    r = req()
    (a,) = lj._judge_one([r])
    assert a["model"] == STUB_LIVE_MODEL and a["tier"] == "stub" and a["cost_usd"] == 0.0
    assert a["verdict"] == stub_verdict(r["criterion_id"], r["facts_hash"]) and "no model call" in a["evidence"]
    st = read_status(tmp_path / "status.json")
    assert st["mode"] == "stub" and st["model"] == STUB_LIVE_MODEL and st["spent_usd"] == 0.0


def test_no_facts_shortcut_needs_no_call(tmp_path):
    asker = CostAsker()
    lj = make(tmp_path, asker)
    empty = {"n_facts": 0, "items": []}
    assert shortcut_verdict(req(kind="exclusion", facts=empty)) == "not_met"
    assert shortcut_verdict(req(kind="inclusion", facts=empty)) == "unknown"
    assert shortcut_verdict(req()) is None
    (a,) = lj._judge_one([req(kind="exclusion", facts=empty)])
    assert a["tier"] == "rule" and a["verdict"] == "not_met" and asker.calls == 0
    assert lj.stats["model_calls"] == 0 and lj.stats["shortcut"] == 1


def test_max_requests_stops_cleanly(tmp_path):
    lj = make(tmp_path, max_requests=2)
    lj._judge_one([req(h="a")])
    lj._judge_one([req(h="b")])
    with pytest.raises(CapReached):
        lj._judge_one([req(h="c")])
    assert "max_requests" in lj.stop_reason and lj.stats["model_calls"] == 2


def test_max_usd_counts_the_worst_case_of_the_next_call(tmp_path):
    asker = CostAsker(cost=0.1, worst=0.3)
    lj = make(tmp_path, asker, max_usd=0.5)
    lj._judge_one([req(h="a")])                   # 0.0 + 0.3 <= 0.5
    lj._judge_one([req(h="b")])                   # 0.1 + 0.3 <= 0.5
    lj._judge_one([req(h="c")])                   # 0.2 + 0.3 <= 0.5
    with pytest.raises(CapReached):
        lj._judge_one([req(h="d")])               # 0.3 + 0.3 > 0.5: not sent
    assert asker.calls == 3 and lj.spent == pytest.approx(0.3)
    assert lj.status()["spent_usd"] == pytest.approx(0.3) and "max_usd" in lj.stop_reason


def test_the_spend_guard_refusing_stops_without_retry(tmp_path):
    from ctm.convert.llm import BudgetExceeded

    class Broken(CostAsker):
        def ask(self, r):
            self.calls += 1
            raise BudgetExceeded("spend guard: budget exceeded")

    asker = Broken()
    lj = make(tmp_path, asker)
    with pytest.raises(CapReached):
        lj._judge_one([req()])
    assert asker.calls == 1 and "budget exceeded" in lj.stop_reason
    # the key was recorded before the call: never asked again, also not by a new worker
    assert ("N1:inc:1", "h1") in make(tmp_path, CostAsker()).asked


class FakeDrain:
    """Stands in for BatchDrain: canned query answers; records what is judged."""

    def __init__(self, lj, demo_payloads, demo_rows, main_rows):
        self.lj, self.demo_payloads, self.demo_rows, self.main_rows = lj, demo_payloads, demo_rows, main_rows
        self.judged: list[tuple] = []
        self.stats = {"answers_stored": 0}
        self._cid = 0
        self.top_batch = 5                  # newest batch with a demo trace
        self.no_view: set[tuple] = set()    # keys whose fact view has not come back
        self.stale: set[tuple] = set()      # keys whose fact view came back stale
        self.tasks: list[tuple] = []        # rows given to _ensure_tasks
        self.produced: list[dict] = []
        self.updates: list[tuple] = []
        self.producer = self
        self.on_ask = None                  # called before each question is judged
        self.active: set[str] = set()       # patients with a record in the last quiet_s of simulated time

    def flush(self, timeout=None):
        return 0

    def _produce(self, key, value):
        self.produced.append(json.loads(value))

    def _q(self, sql, params=()):
        if "to_regclass" in sql:
            return [(True,)]
        if "max(batch_id)" in sql and "event_traces" in sql:
            return [(self.top_batch,)]
        if sql.startswith("UPDATE judge_tasks SET view_status = NULL"):
            self.updates.append(params)
            self.stale.discard(params)
            return []
        if "view_status IS NOT NULL" in sql:
            keys = {(r[1], r[3]) for r in self.demo_rows + self.main_rows}
            return [k for k in keys if k not in self.no_view and k[0] in params[0]]
        if "view_status IS NULL" in sql:
            return [k for k in self.no_view if k[0] in params[0]]
        if "view_status = 'stale'" in sql:
            return [k for k in self.stale if k[0] in params[0]]
        if "FROM event_traces" in sql:
            return [(p,) for p in self.demo_payloads]
        if "l.request_id = ANY" in sql:
            return [r for r in self.demo_rows if r[4] in params[0]]
        if "max(sim_ts)" in sql:
            self.quiet_s = params[0]
            return [(p,) for p in sorted(self.active)]
        if "ORDER BY (l.patient_id = ANY(%s)), p.blocking" in sql:
            rows = [r for r in self.main_rows if (r[1], r[3]) not in {(x[0], x[1]) for x in self.judged}]
            return sorted(rows, key=lambda r: r[0] in params[0])[:params[1]]   # stable: the rest keeps its order
        if "FROM judge_tasks t LEFT JOIN criteria" in sql:
            rows = self.demo_rows + self.main_rows
            return [(r[1], r[3], None, r[5], "text of " + r[1]) for r in rows if (r[1], r[3]) not in self.no_view]
        raise AssertionError(sql)

    def _ensure_tasks(self, rows):
        self.tasks += list(rows)

    def _fetch_views(self, rows):
        raise AssertionError("the live worker does not wait for fact views")

    def _request(self, k, r, fz, kind, text):
        return {**req(cid=k[0], h=k[1], kind=kind, rid=r[4]), "facts": FACTS}

    def _new_chunk(self, keys, reqs):
        self._cid += 1
        return self._cid

    def _judge_chunk(self, cid, reqs):
        if self.on_ask:
            self.on_ask(reqs)
        for a in self.lj._judge_one(reqs):
            self.judged.append((a["criterion_id"], a["facts_hash"]))
            self.stats["answers_stored"] += 1


def row(pid, cid, h, rid, blocking):
    # (patient, criterion, nct, hash, request_id, kind, ts, blocking, status, n_facts, view_status)
    return (pid, cid, cid.split(":")[0], h, rid, "inclusion", 0, blocking, "possible", None, None)


def test_demo_questions_first_then_fewest_items_and_never_twice(tmp_path):
    lj = make(tmp_path)
    main = [row("p1", "N1:inc:1", "a", "r1", 1), row("p2", "N2:inc:1", "b", "r2", 2),
            row("p3", "N3:inc:1", "a", "r3", 2)]     # p3 shares nothing with p1 (other criterion)
    demo = [row("p9", "N9:inc:4", "z", "rd", 7)]
    sent(lj, "demo-1", "N9:inc:4")
    lj.drain = FakeDrain(lj, [trace("demo-1", "rd")], demo, main)
    assert lj.step() == 4
    assert lj.drain.judged[0] == ("N9:inc:4", "z")                    # the demo event's question first
    assert lj.drain.judged[1:] == [("N1:inc:1", "a"), ("N2:inc:1", "b"), ("N3:inc:1", "a")]
    assert lj.step() == 0                                             # nothing asked twice
    # the same (criterion, facts) key raised again by another patient is not asked again either
    lj.drain.main_rows.append(row("p7", "N1:inc:1", "a", "r7", 0))
    lj.drain.judged.clear()
    assert lj.step() == 0
    lines = (tmp_path / "asked.jsonl").read_text().splitlines()
    assert len(lines) == 4 and len({(json.loads(x)["criterion_id"], json.loads(x)["facts_hash"]) for x in lines}) == 4


def test_background_questions_of_recently_active_patients_go_last(tmp_path):
    lj = make(tmp_path)
    main = [row("busy", "N1:inc:1", "a", "r1", 0), row("calm", "N2:inc:1", "b", "r2", 3),
            row("busy", "N1:inc:2", "c", "r3", 1), row("calm2", "N3:inc:1", "d", "r4", 5)]
    demo = [row("busy", "N9:inc:4", "z", "rd", 7)]
    sent(lj, "demo-1", "N9:inc:4")
    lj.drain = FakeDrain(lj, [trace("demo-1", "rd")], demo, main)
    lj.drain.active = {"busy"}
    assert lj.step() == 5
    assert lj.drain.quiet_s == 7 * 86400 and lj.stats["active_patients"] == 1
    assert lj.drain.judged == [("N9:inc:4", "z"),                       # a demo question is never deferred
                               ("N2:inc:1", "b"), ("N3:inc:1", "d"),    # quiet patients first
                               ("N1:inc:1", "a"), ("N1:inc:2", "c")]    # then the active one, still asked
    lj2 = make(tmp_path / "off", quiet_s=0)
    lj2.drain = FakeDrain(lj2, [], [], [row("busy", "N1:inc:1", "a", "r1", 0)])
    lj2.drain.active = {"busy"}
    assert lj2.active_patients() == set()                              # 0 turns the preference off


def test_newest_demo_event_and_promised_criterion_first(tmp_path):
    lj = make(tmp_path, select_limit=2)
    sent(lj, "demo-old")                                               # a rule-out record: no promise
    sent(lj, "demo-new", "N8:inc:2")
    old = [row("p1", "N1:inc:1", "a", "o1", 1)]
    new = [row("p8", "N8:inc:1", "b", "n1", 5), row("p8", "N8:inc:2", "c", "n2", 5)]
    # payloads come newest first (ORDER BY batch_id DESC)
    lj.drain = FakeDrain(lj, [json.dumps({"event_id": "demo-new",
                                          "requests": [{"request_id": "n1", "criterion_id": "N8:inc:1"},
                                                       {"request_id": "n2", "criterion_id": "N8:inc:2"}]}),
                              json.dumps({"event_id": "demo-old",
                                          "requests": [{"request_id": "o1", "criterion_id": "N1:inc:1"}]})],
                         old + new, [])
    assert lj.step() == 2                                              # at most select_limit per step
    assert lj.drain.judged == [("N8:inc:2", "c"), ("N8:inc:1", "b")]
    assert lj.step() == 1 and lj.drain.judged[-1] == ("N1:inc:1", "a")
    assert lj.stats["demo_calls"] == 1                                 # only the promised one is a demo call


def test_a_missing_fact_view_is_requested_without_waiting(tmp_path):
    lj = make(tmp_path)
    main = [row("p1", "N1:inc:1", "a", "r1", 1), row("p2", "N2:inc:1", "b", "r2", 2)]
    lj.drain = FakeDrain(lj, [], [], main)
    lj.drain.no_view = {("N2:inc:1", "b")}
    assert lj.step() == 1                                    # the one with a view is asked now
    assert lj.drain.judged == [("N1:inc:1", "a")]
    assert [(m["kind"], m["criterion_id"], m["facts_hash"]) for m in lj.drain.produced] == \
        [("view_request", "N2:inc:1", "b")]
    assert lj.step() == 0 and len(lj.drain.produced) == 1    # not asked for again before view_timeout_s
    lj.drain.no_view.clear()                                 # the stream sent it
    assert lj.step() == 1 and lj.drain.judged[-1] == ("N2:inc:1", "b")


def test_the_fact_view_of_a_demo_question_coming_back_wakes_the_worker(tmp_path):
    lj = make(tmp_path)
    demo = [row("p9", "N9:inc:4", "z", "rd", 7)]
    sent(lj, "demo-1", "N9:inc:4")
    lj.drain = FakeDrain(lj, [json.dumps({"event_id": "demo-1", "requests": [{"request_id": "rd",
                                                                             "criterion_id": "N9:inc:4"}]})], demo, [])
    lj.drain.no_view = {("N9:inc:4", "z")}
    assert lj.step() == 0                                    # view asked for, nothing to ask yet
    s0 = lj.demo_signal()
    assert lj.demo_signal() == s0                            # still waiting: no change
    lj.drain.no_view.clear()                                 # the stream wrote the view
    assert lj.demo_signal() != s0                            # the poll loop starts a step at once
    assert lj.step() == 1 and lj.drain.judged == [("N9:inc:4", "z")]


def test_a_new_demo_trace_preempts_the_running_step(tmp_path):
    lj = make(tmp_path)
    main = [row("p1", "N1:inc:1", "a", "r1", 1), row("p2", "N2:inc:1", "b", "r2", 2),
            row("p3", "N3:inc:1", "c", "r3", 3)]
    lj.drain = FakeDrain(lj, [], [], main)

    def new_trace(reqs):
        if reqs[0]["criterion_id"] == "N1:inc:1":        # a demo trace is committed while the first is asked
            lj.drain.top_batch += 1

    lj.drain.on_ask = new_trace
    assert lj.step() == 1 and lj.stats["preempted"] == 1    # back to selection after one question
    assert lj.step() == 2


def test_the_promised_view_is_requested_as_soon_as_the_record_is_sent(tmp_path):
    inj = tmp_path / "injections.jsonl"
    inj.write_text(json.dumps({"kind": "model_question", "patient_id": "p0", "ts": 1,
                               "expect": {"criterion_id": "N0:inc:1", "facts_hash": "old"}}) + "\n")
    lj = make(tmp_path, injections_path=inj)
    lj.drain = FakeDrain(lj, [], [], [])
    assert lj.prefetch_views() == 0                          # records sent before the worker started: left alone
    with inj.open("a") as f:
        f.write(json.dumps({"kind": "rule_out", "patient_id": "p1", "ts": 5,
                            "expect": {"kind": "rule_out", "nct_id": "N1", "criteria": ["N1:exc:1"]}}) + "\n")
        f.write(json.dumps({"kind": "model_question", "patient_id": "p2", "ts": 1500000000,
                            "expect": {"kind": "model_question", "nct_id": "N2", "criterion_id": "N2:exc:3",
                                       "facts_hash": "h9"}}) + "\n")
        f.write('{"kind": "model_question", "patient_id"')   # a line still being written
    assert lj.prefetch_views() == 1
    assert [r[:4] + (r[5], r[6]) for r in lj.drain.tasks] == [("p2", "N2:exc:3", "N2", "h9", "exclusion", 1500000000)]
    (m,) = lj.drain.produced
    assert (m["kind"], m["patient_id"], m["criterion_id"], m["facts_hash"], m["as_of"]) == \
        ("view_request", "p2", "N2:exc:3", "h9", 1500000000)
    assert lj.prefetch_views() == 0                          # each record once
    # the view came back stale (the record was not applied yet): cleared once, so it is asked for again
    lj.drain.stale = {("N2:exc:3", "h9")}
    lj.prefetch_views()
    lj.drain.stale = {("N2:exc:3", "h9")}
    lj.prefetch_views()
    assert lj.drain.updates == [("N2:exc:3", "h9")]


def test_run_stops_at_the_cap_and_reports_it(tmp_path):
    lj = make(tmp_path, max_requests=2)
    main = [row("p1", "N1:inc:1", "a", "r1", 1), row("p2", "N2:inc:1", "b", "r2", 2),
            row("p3", "N3:inc:1", "c", "r3", 3)]
    lj.drain = FakeDrain(lj, [], [], main)
    lj.count_pending = lambda: 3
    st = lj.run()
    assert st["model_calls"] == 2 and "max_requests" in st["stop_reason"]
    disk = read_status(tmp_path / "status.json")
    assert disk["stopped"] is True and disk["mode"] == "stub" and "max_requests" in disk["stop_reason"]


# -- the demo reserve and the background pace ------------------------------------------------------------


def send(lj, i, promised=True, n=1, patient="p9"):
    """A record sent from the page that opens ``n`` questions (criteria Sx:inc:0..n-1); a model-question
    scenario promises the last of them, a rule-out scenario none."""
    cids = [f"S{i}:inc:{j}" for j in range(n)]
    rows = [row(patient, c, "z", f"rd{i}-{j}", 7) for j, c in enumerate(cids)]
    sent(lj, f"demo-{i}", cids[-1] if promised else None)
    lj.drain.demo_rows += rows
    lj.drain.demo_payloads.insert(0, json.dumps({"event_id": f"demo-{i}", "requests": [
        {"request_id": r[4], "criterion_id": r[1]} for r in rows]}))
    return (cids[-1], "z")


def test_background_stops_before_the_reserve_and_sent_records_are_still_answered(tmp_path):
    asker = CostAsker(cost=0.001, worst=0.002)
    lj = make(tmp_path, asker, max_requests=5, demo_reserve_requests=2)
    lj.drain = FakeDrain(lj, [], [], [row(f"p{i}", f"N{i}:inc:1", "a", f"r{i}", i) for i in range(6)])
    assert lj.step() == 3                                    # 5 calls - 2 kept for sent records
    assert lj.background_done and lj.stop_reason is None and lj.stats["background_calls"] == 3
    st = read_status(tmp_path / "status.json")
    assert st["phase"] == "demo_only" and st["stopped"] is False and "kept for sent records" in st["background_reason"]
    assert lj.step() == 0 and lj.stop_reason is None         # background held; the worker does not stop
    k1 = send(lj, 1, n=30)
    assert lj.step() == 1 and lj.drain.judged[-1] == k1     # only the promised question; the other 29 are held
    assert lj.stop_reason is None and lj.stats["demo_calls"] == 1
    k2 = send(lj, 2, n=30)
    with pytest.raises(CapReached):                          # answered, then the reserve is used up: the worker stops
        lj.step()
    assert lj.drain.judged[-1] == k2 and lj.stats["demo_calls"] == 2
    assert "max_requests (5)" in lj.stop_reason and asker.calls == 5 and lj.stats["model_calls"] == 5


def test_the_reserve_in_dollars_and_never_past_max_usd(tmp_path):
    asker = CostAsker(cost=0.1, worst=0.1)
    lj = make(tmp_path, asker, max_usd=0.5, max_requests=None, demo_reserve_usd=0.2)
    lj.drain = FakeDrain(lj, [], [], [row(f"p{i}", f"N{i}:inc:1", "a", f"r{i}", i) for i in range(9)])
    assert lj.step() == 3 and lj.background_done             # 0.2 spent + 0.1 worst <= 0.5 - 0.2; the next not
    send(lj, 1, n=5)
    assert lj.step() == 1 and lj.stop_reason is None         # 0.3 -> 0.4 from the reserve
    k2 = send(lj, 2, n=5)
    with pytest.raises(CapReached):                          # 0.4 -> 0.5; nothing more fits
        lj.step()
    assert lj.drain.judged[-1] == k2 and asker.calls == 5
    assert lj.spent == pytest.approx(0.5) and lj.spent <= 0.5 + 1e-9 and "max_usd" in lj.stop_reason


def test_without_a_reserve_the_worker_stops_at_the_cap_as_before(tmp_path):
    lj = make(tmp_path, CostAsker(cost=0.0, worst=0.0), max_requests=2)
    lj.drain = FakeDrain(lj, [], [], [row(f"p{i}", f"N{i}:inc:1", "a", f"r{i}", i) for i in range(3)])
    with pytest.raises(CapReached):
        lj.step()
    assert not lj.background_done and "max_requests" in lj.stop_reason


def test_only_records_sent_since_the_worker_started_count(tmp_path):
    inj = tmp_path / "injections.jsonl"
    inj.write_text(json.dumps({"event_id": "demo-old", "kind": "model_question",
                               "expect": {"kind": "model_question", "criterion_id": "N8:inc:1"}}) + "\n")
    lj = make(tmp_path)                                      # demo-old was sent before this worker started
    old = [row("p8", "N8:inc:1", "b", "o1", 9), row("p8", "N8:inc:2", "c", "o2", 9)]
    lj.drain = FakeDrain(lj, [json.dumps({"event_id": "demo-old", "requests": [{"request_id": "o1"},
                                                                               {"request_id": "o2"}]})],
                         old, [row("p1", "N1:inc:1", "a", "r1", 1)] + old)
    assert lj.demo_request_ids() == ([], set())
    assert lj.step() == 3 and lj.drain.judged[0] == ("N1:inc:1", "a")   # ordinary order: fewest items left first
    assert lj.stats["demo_calls"] == 0 and lj.stats["demo_questions_pending"] == 0
    # a trace of an event that is not a demo record gives no priority either, even if logged
    lj2 = make(tmp_path / "b")
    sent(lj2, "e-123", "N1:inc:1")
    sent(lj2, "demo-9", "N9:inc:1")
    lj2.drain = FakeDrain(lj2, [trace("e-123", "rx"), json.dumps({"event_id": "demo-9", "requests": [
        {"request_id": "rd", "criterion_id": "N9:inc:1"}, {"request_id": "rd2", "criterion_id": "N9:inc:2"}]})], [], [])
    assert lj2.demo_request_ids() == (["rd", "rd2"], {"rd"})


def paced(tmp_path, asker=None, **kw):
    t = [1000.0]
    asker = asker or CostAsker(cost=0.00025, worst=0.00115)
    cfg = LiveJudgeConfig(mode="live", status_path=tmp_path / "status.json", asked_path=tmp_path / "asked.jsonl",
                          injections_path=tmp_path / "injections.jsonl", **kw)
    lj = LiveJudge(None, None, "topic", asker, cfg, clock=lambda: t[0], sleep=lambda s: t.__setitem__(0, t[0] + s),
                   log=lambda m: None)
    return lj, t


class SimDrain(FakeDrain):
    """FakeDrain with set look-ups (large simulated runs) and an endless supply of ordinary background questions."""

    def _q(self, sql, params=()):
        if "ORDER BY (l.patient_id = ANY(%s)), p.blocking" in sql:
            return [r for r in self.main_rows if (r[1], r[3]) not in self.lj.asked][:params[1]]
        if "l.request_id = ANY" in sql:
            ids = set(params[0])
            return [r for r in self.demo_rows if r[4] in ids]
        if "FROM judge_tasks t LEFT JOIN criteria" in sql:
            ids = set(params[0])
            return [(r[1], r[3], None, r[5], "text of " + r[1]) for r in self.demo_rows + self.main_rows if r[1] in ids]
        return super()._q(sql, params)


def live_defaults(tmp_path):
    from ctm.judge.live import LIVE_BACKGROUND_PER_MIN, LIVE_DEMO_RESERVE_REQUESTS, LIVE_DEMO_RESERVE_USD

    lj, t = paced(tmp_path, max_usd=0.50, max_requests=240, demo_reserve_requests=LIVE_DEMO_RESERVE_REQUESTS,
                  demo_reserve_usd=LIVE_DEMO_RESERVE_USD, background_per_min=LIVE_BACKGROUND_PER_MIN)
    lj.drain = SimDrain(lj, [], [], [row(f"p{i}", f"N{i}:inc:1", "a", f"r{i}", i) for i in range(400)])
    return lj, t


def test_background_questions_are_paced_and_the_promised_one_is_not(tmp_path):
    lj, t = paced(tmp_path, background_per_min=6)
    lj.drain = FakeDrain(lj, [], [], [row(f"p{i}", f"N{i}:inc:1", "a", f"r{i}", i) for i in range(5)])
    assert lj.step() == 1                                    # one background call ...
    t[0] += 5
    assert lj.step() == 0                                    # ... then none for 10 s
    k = send(lj, 1, n=3)
    assert lj.step() == 1 and lj.drain.judged[-1] == k      # the promised question is not held back
    t[0] += 5
    assert lj.step() == 1 and lj.drain.judged[-1] == ("S1:inc:0", "z")   # the record's others at the pace, first


def test_a_send_that_opens_200_questions_takes_one_reserve_call(tmp_path):
    lj, t = live_defaults(tmp_path)
    for _ in range(30):                                      # one minute of background before the Send
        lj.step()
        t[0] += 2.0
    before, idx = lj.stats["background_calls"], len(lj.drain.judged)
    k = send(lj, 1, n=200)
    lj.step()
    assert lj.drain.judged[idx] == k                         # the promised question first, in the next step
    start = t[0]
    while t[0] - start < 10 * 60:
        lj.step()
        t[0] += 2.0
    assert lj.stats["demo_calls"] == 1                       # exactly one unpaced call from the reserve
    bg = lj.stats["background_calls"] - before
    assert 58 <= bg <= 62                                    # the other questions go at 6 per minute ...
    assert all(x[0].startswith("S1:") for x in lj.drain.judged[idx:])   # ... ahead of other background questions
    assert 199 - bg <= lj.stats["demo_questions_pending"] <= 200 - bg


def test_forty_minutes_with_a_send_every_three_minutes_never_stops_or_exceeds_the_caps(tmp_path):
    lj, t = live_defaults(tmp_path)
    start, sends, promised = t[0], 0, []
    while t[0] - start < 40 * 60:
        if t[0] - start >= sends * 180:
            promised.append((send(lj, sends, n=100, patient=f"s{sends}"), lj.background_done))
            sends += 1
        lj.step()                                            # raises CapReached if a cap stopped the worker
        t[0] += 2.0
        if abs(t[0] - start - 30 * 60) < 1:
            assert not lj.background_done                    # background questions still moving at minute 30
    assert lj.stop_reason is None and sends == 14
    assert lj.stats["model_calls"] <= 240 and lj.spent <= 0.50
    # the background allowance is 200 calls in all (promised calls made before it ran out count in it); then
    # at least the 40 reserved calls are still there for sent records
    assert lj.stats["demo_calls"] == 14 and lj.background_done and 185 <= lj.stats["background_calls"] <= 200
    assert 240 - lj.stats["model_calls"] >= 40 - len([1 for _, done in promised if done])
    asked = set(lj.drain.judged)
    assert all(k in asked for k, _ in promised)              # every promised question answered ...
    late = [k for k, done in promised if done]
    assert late                                              # ... also those sent after the background allowance
    for k in late:                                           # ... and before any other question of their record
        i = lj.drain.judged.index(k)
        assert not any(x[0].split(":")[0] == k[0].split(":")[0] for x in lj.drain.judged[:i])
