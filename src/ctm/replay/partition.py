"""Replay one partition of patients and account the work of five strategies (v2).

What runs for real
------------------
Two :class:`~ctm.match.IncrementalEngine` instances see the same events:

* ``eng_e`` ("ours, per event") processes every event on its own;
* ``eng_b`` ("ours, per burst") processes each burst (one patient, one second)
  with :meth:`~ctm.match.IncrementalEngine.process_burst`.

Both use the run's options: timers, ``lazy_text`` (the text cascade),
``untrack_at_death``, and ignore events after the patient's death (counted).
Tracked pairs come from :class:`CandidateGate`.

What is counted (not executed)
------------------------------
The baselines re-check every tracked criterion of a patient (no timers):
B1 after every event, B2 after every burst, B3 at the midnight after every
simulated day in which the patient had an event. Same gate, same handling of
death as ours (events after death ignored; with ``untrack_at_death`` a dead
patient's pairs are evaluated once at death and then dropped).

Their cost is ``tracked criteria (by status) x samples``. Their observed result
changes come from the exact status timeline our engines keep (a criterion is
"dirty" for strategy S once it changes after S's last look; S sees a change if
the status differs at its next look; the delay is its staleness).

LLM calls of a baseline (text evaluations), six variants:

* cache: ``none``; ``record`` (answer reused only if nothing at all in the
  patient's record changed since the last call - every baseline sample follows
  an applied event, so this equals ``none`` except for B3 re-asking, at
  midnight, criteria of pairs admitted after the day's last event); ``dep`` (answer reused
  unless a fact the criterion depends on changed; needs dependency keys).
* cascade: off, or on - at a sample the baseline evaluates all rule-like
  criteria first, which gives it the exact rule results at that instant, and
  then judges the text criteria only of pairs that are not *ruled out*: the
  patient is dead, or a rule-like criterion of the pair fails at that instant
  (with the null judge used here, text answers never fail a pair). A baseline
  has no timers, so this belief is exact at each of its samples and is not
  updated in between - which is all it needs, because it only acts at samples.

Exact LLM cache. Patient facts only grow during replay, so the facts a text
criterion depends on change exactly when an applied event matches one of its
dependency keys (``index.lookup``) or the patient dies. Those are the "version
bumps" of the criterion. ``ctm.replay.verify`` checks every counted variant
against really executed engines with real fact hashes.
"""

from __future__ import annotations

import hashlib
import heapq
import time
from bisect import bisect_right
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ctm.match import DependencyIndex, IncrementalEngine
from ctm.match.judging import request_id, stub_answer
from ctm.match.trial import FAIL, PENDING, criterion_outcome
from ctm.rules.keys import event_key
from ctm.rules.model import Age, has_opaque, iter_atoms
from ctm.state import PatientState, to_epoch
from ctm.state.timeutil import DAY

from .gate import CandidateGate
from .rulesets import RuleSet
from .source import iter_bursts, iter_events
from .sysinfo import peak_memory_mb

STRATEGIES = ("B1", "B2", "B3", "ours_event", "ours_burst")
B_STRATS = ("B1", "B2", "B3")
EVAL_STATUSES = ("rule", "text", "unobservable", "human")
VIEW_OF = {"B1": "e", "B2": "b", "B3": "b"}
STRATS_OF_VIEW = {"e": ("B1",), "b": ("B2", "B3")}
CANDIDATE = ("possible", "eligible")
ITEM_KINDS = ("text", "human", "data_missing", "rule_unknown", "partial_rule", "unclear_polarity")
DELAY_EDGES = (0, 60, 3600, 6 * 3600, DAY, 7 * DAY, 30 * DAY, 365 * DAY)
DELAY_LABELS = ("0s", "<=1min", "<=1h", "<=6h", "<=1d", "<=7d", "<=30d", "<=365d", ">365d")


@dataclass
class ReplayConfig:
    events_dir: str
    rules: str
    trials: str | None
    manifest: str
    gate: str = "now"
    use_timers: bool = True
    lazy_text: bool = False
    untrack_at_death: bool = True
    window_start: str = "2016-11-01T00:00:00Z"
    window_end: str = "2026-11-01T00:00:00Z"
    checkpoint_months: int = 6
    consistency_fraction: float = 0.1
    replay_months: tuple[str | None, str | None] = (None, None)
    out_dir: str | None = None
    record_status_changes: bool = True
    # asynchronous judging: None = no answers (the default judge: every text criterion stays unknown);
    # "stub" = answers from ctm.match.judging.stub_answer, delivered answer_delay simulated seconds after
    # the request (0 = right after the step that asked); "schedule" = answers read from answer_schedule
    # (JSONL rows {patient_id, after_bursts, at, answer}, e.g. recorded by the stream)
    judge: str | None = None
    answer_delay: int = 0
    answer_schedule: str | None = None
    # write every judge request to out_dir/_requests/ (patient, criterion, time, facts hash, number of facts);
    # "views" also hashes the readable fact view without patient identity (to count shareable tasks)
    request_log: str | None = None

    def to_dict(self) -> dict:
        return asdict(self)


def month_starts(w0: int, w1: int) -> list[int]:
    """Epoch seconds of every month start from w0's month up to w1 (inclusive if aligned)."""
    d = datetime.fromtimestamp(w0, tz=timezone.utc)
    y, m = d.year, d.month
    out = []
    while True:
        t = to_epoch(f"{y:04d}-{m:02d}-01")
        if t > w1:
            break
        out.append(t)
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return out


def month_label(t: int) -> str:
    d = datetime.fromtimestamp(t, tz=timezone.utc)
    return f"{d.year:04d}-{d.month:02d}"


def in_consistency_sample(pid: str, fraction: float) -> bool:
    if fraction >= 1:
        return True
    return int(hashlib.sha1(pid.encode()).hexdigest()[:8], 16) / 2 ** 32 < fraction


def _never(state, nct) -> bool:
    return False


def crit_category(crit) -> str:
    """rule_time / rule_static / text / unobservable / human (for consistency reports)."""
    if crit.status == "rule":
        return "rule_time" if crit.time_sensitive else "rule_static"
    return crit.status


TIME_CAUSES = ("age", "window", "min_days", "mixed", "other")
CAUSE_COUNTERS = ("compared_by_cause", "mismatches_by_cause", "trial_mismatch_kinds", "trial_mismatches_by_cause")


def time_cause(crit) -> str:
    """Kind of time dependence of a criterion (experiment 2 reports).

    ``age`` (an age bound), ``window`` (a look-back window, ``lookback_days``),
    ``min_days`` (``min_duration_days`` or ``first_before_days``: a minimum time
    since onset / start / first record), ``mixed`` (more than one of these kinds in
    the same rule) or ``other`` (not a rule, or a rule that cannot change with time
    alone)."""
    if crit.status != "rule" or not crit.time_sensitive or crit.expr is None:
        return "other"
    kinds = set()
    for a in iter_atoms(crit.expr):
        if isinstance(a, Age):
            kinds.add("age")
            continue
        if getattr(a, "lookback_days", None) is not None:
            kinds.add("window")
        if (getattr(a, "min_duration_days", None) is not None
                or getattr(a, "first_before_days", None) is not None):
            kinds.add("min_days")
    if not kinds:
        return "other"
    return kinds.pop() if len(kinds) == 1 else "mixed"


def trial_mismatch_kind(mine, truth) -> str:
    """How an engine's (status, blocking) of a pair differs from the recomputed one:
    ``untracked`` (one side has no entry), ``blocking_only`` (same status, other count of
    pending criteria) or ``<engine status>-><recomputed status>``."""
    if mine is None or truth is None:
        return "untracked"
    if mine[0] == truth[0]:
        return "blocking_only"
    return f"{mine[0]}->{truth[0]}"


def pattern_class(crit) -> str:
    """For text criteria: ``star`` (``*``), ``family`` (``cond:*`` ...), ``exact_over100`` (more than 100
    exact keys) or ``exact`` keys."""
    if crit.status != "text":
        return "-"
    if "*" in crit.depends_on:
        return "star"
    if any(k.endswith("*") for k in crit.depends_on):
        return "family"
    return "exact_over100" if len(crit.depends_on) > 100 else "exact"


def failure_kind(crit) -> str:
    """Why a failing criterion rules a pair out: ``demographic`` (a rule on age / sex / race / ethnicity
    only), ``time`` (a rule whose value can change with time alone) or ``clinical`` (any other rule)."""
    if crit.status == "rule" and crit.depends_on and all(k.startswith("demo:") for k in crit.depends_on):
        return "demographic"
    if crit.status == "rule" and crit.time_sensitive:
        return "time"
    return "clinical"


def item_kind(crit) -> str:
    """Kind of a pending (not yet decided) criterion of a candidate pair."""
    if crit.polarity == "unknown":
        return "unclear_polarity"
    if crit.status == "text":
        return "text"
    if crit.status == "human":
        return "human"
    if crit.status == "unobservable":
        return "data_missing"
    return "partial_rule" if has_opaque(crit) else "rule_unknown"


def _n_facts(st, patterns: tuple[str, ...]) -> int:
    """Number of patient facts behind a text criterion's dependency patterns."""
    from ctm.match.facts import select_keys

    n = 0
    for k in select_keys(st, patterns):
        fam = k.split(":", 1)[0]
        store = st.bounds if fam in ("cond", "med") else st.obs if fam == "lab" else st.points
        n += len(store.get(k, ()))
    return n


class Partition:
    """Replay of one set of patients (independent of every other patient)."""

    def __init__(self, cfg: ReplayConfig, ruleset: RuleSet, patients: list[dict], part_id: int = 0):
        self.cfg = cfg
        self.part_id = part_id
        self.w0 = to_epoch(cfg.window_start)
        self.w1 = to_epoch(cfg.window_end)
        self.index = DependencyIndex(ruleset.criteria)
        self.crit = self.index.criteria
        self.cstat = {cid: c.status for cid, c in self.crit.items()}
        self.cnct = {cid: c.nct_id for cid, c in self.crit.items()}
        self.cpat = {cid: pattern_class(c) for cid, c in self.crit.items()}
        self.ccause = {cid: time_cause(c) for cid, c in self.crit.items()}
        self.trial_cids: dict[str, list[str]] = {}
        self.trial_n: dict[str, tuple[int, ...]] = {}
        self.trial_text: dict[str, list[str]] = {}
        for nct in self.index.trials:
            cids = [c for c in self.index.criteria_of(nct) if self.cstat[c] != "not_patient"]
            self.trial_cids[nct] = cids
            self.trial_n[nct] = tuple(sum(1 for c in cids if self.cstat[c] == s) for s in EVAL_STATUSES)
            self.trial_text[nct] = [c for c in cids if self.cstat[c] == "text"]
        self.gate = CandidateGate(ruleset.trials, cfg.gate, (self.w0, self.w1))
        self.async_judge = cfg.judge is not None
        self._requests: list[tuple] = []          # (pid, crit, t, facts_hash, trigger) from the per-burst engine
        self._answer_heap: list[tuple] = []       # (at, seq, pid, after_bursts, answer)
        self._answer_seq = 0
        self._deferred: dict[str, list[tuple]] = defaultdict(list)  # answers waiting for the patient's k-th burst
        self._nb: Counter = Counter()             # bursts started per patient (answer positions)
        self.answers_delivered = 0
        self.req_rows: list[tuple] = []
        self.breq_rows: list[tuple] = []          # (strategy, pid, criterion, t, facts_hash, n_facts) of B1-B3
        mk = lambda view: IncrementalEngine(  # noqa: E731
            self.index, gate=_never, use_timers=cfg.use_timers, ignore_after_death=True,
            lazy_text=cfg.lazy_text, untrack_at_death=cfg.untrack_at_death, on_evaluate=self._hook(view),
            async_judge=self.async_judge,
            on_request=(lambda *x: self._requests.append(x)) if view == "b" else None)
        self.eng = {"e": mk("e"), "b": mk("b")}
        self.eng_e, self.eng_b = self.eng["e"], self.eng["b"]
        self.records = {p["patient_id"]: p for p in patients}
        self.pids = sorted(self.records)
        self.coh = {pid: (p.get("cohort") or "unknown") for pid, p in self.records.items()}
        self.ck_pids = [p for p in self.pids if in_consistency_sample(p, cfg.consistency_fraction)]

        self._mb = month_starts(self.w0, self.w1)
        self._nm = max(1, len(self._mb) - (1 if self._mb and self._mb[-1] == self.w1 else 0))
        self._daym: dict[int, int] = {}
        ck = []
        if cfg.checkpoint_months > 0:
            ck = [t for i, t in enumerate(self._mb) if i > 0 and i % cfg.checkpoint_months == 0 and t < self.w1]
        self.checkpoints = ck + [self.w1]
        self.ck_i = 0

        self.phase = "initial"
        self._death_now = False
        self.acc: Counter = Counter()        # (month, cohort, strategy, metric) -> n
        self.cid_acc: Counter = Counter()    # (cohort, criterion, strategy, metric) -> n
        self.dly: Counter = Counter()        # (series, cohort, 'n'|'sum'|bin) -> n
        self.dly_max: dict[tuple[str, str], int] = {}
        self.kstats: dict[str, list[int]] = {}
        self.kind_stats: dict[tuple[str, str], list[int]] = {}
        self.cause: Counter = Counter()      # (cohort, cause, pattern class) -> ours_burst LLM calls
        self.cause_key: Counter = Counter()  # dependency key -> ours_burst LLM calls touched by it
        self.sdelta: Counter = Counter()     # (month, cohort, status) -> +-n
        self.cflow: Counter = Counter()      # (nct, month, 'gain'|'loss'|'initial') -> n
        self.ever_eligible: set[tuple[str, str]] = set()
        # per view bookkeeping ("e" = per-event engine for B1, "b" = per-burst engine for B2/B3)
        self.tcount = {v: {} for v in "eb"}             # pid -> [rule, text, unobs, human] tracked
        self.pairs = {v: defaultdict(set) for v in "eb"}  # pairs registered and alive in the view
        self.nfail = {v: Counter() for v in "eb"}       # (pid, nct) -> failing rule-like criteria
        self.open_text = {v: Counter() for v in "eb"}   # pid -> text criteria of pairs not ruled out
        self.dead = {v: set() for v in "eb"}
        self._dying = {v: None for v in "eb"}
        self._death_res = {v: {} for v in "eb"}
        self.ttext: dict[str, set[str]] = defaultdict(set)  # tracked text criteria (for version bumps)
        self.recent_adm: dict[str, list] = defaultdict(list)  # admissions since the patient's last event
        self.n_ev: Counter = Counter()
        self.n_bu: Counter = Counter()
        self.n_days: Counter = Counter()
        self.pair_start: dict[tuple[str, str], tuple[int, int, int, int]] = {}
        self.pair_end: dict[tuple[str, str], tuple[int, int, int, int]] = {}
        self.chg = {s: defaultdict(dict) for s in B_STRATS}
        self.txt_dirty = {s: defaultdict(set) for s in B_STRATS}            # dep cache, no cascade
        self.pend = {s: defaultdict(set) for s in B_STRATS}                 # dep cache + cascade
        self.parked = {s: defaultdict(lambda: defaultdict(set)) for s in B_STRATS}
        self.gate_heap: list[tuple[int, str, str]] = []
        self.active: set[str] = set()
        self.cur_day: int | None = None
        self._step: dict[tuple[str, str, int], list[str]] = defaultdict(list)
        self._bkeys: list | None = None
        self.rows: list[tuple] = []
        self.consistency: list[dict] = []
        self.timing: dict[str, float] = {}
        self.history_events = 0
        self.history_after_death = 0
        self.judged: set[tuple[str, str]] = set()  # (patient, text criterion) asked at least once (per burst)
        if cfg.judge == "schedule":
            self._load_schedule()

    # ------------------------------------------------------------ helpers

    def _m(self, t: int) -> int:
        d = t // DAY
        m = self._daym.get(d)
        if m is None:
            m = bisect_right(self._mb, t) - 1
            m = 0 if m < 0 else (self._nm - 1 if m >= self._nm else m)
            self._daym[d] = m
        return m

    def _delay(self, series: str, coh: str, d: int) -> None:
        dl = self.dly
        dl[(series, coh, "n")] += 1
        dl[(series, coh, "sum")] += d
        dl[(series, coh, "bin", bisect_right(DELAY_EDGES, d - 1) if d > 0 else 0)] += 1
        k = (series, coh)
        if d > self.dly_max.get(k, -1):
            self.dly_max[k] = d

    def _fails(self, cid: str, status: str) -> bool:
        return criterion_outcome(self.crit[cid], status) == FAIL

    def _is_open(self, view: str, pid: str, nct: str) -> bool:
        return pid not in self.dead[view] and nct in self.pairs[view][pid] and self.nfail[view][(pid, nct)] == 0

    # -------------------------------------------------------------- hooks

    def _hook(self, view: str):
        S_ours = "ours_event" if view == "e" else "ours_burst"
        b_strats = STRATS_OF_VIEW[view]

        def hook(pid, cid, t, trig, old, new):
            s = self.cstat[cid]
            coh = self.coh[pid]
            if trig == "answer":  # an answer is not an evaluation the strategies pay for
                if view == "b" and old is not None and old.status != new.status:
                    self._step[(pid, self.cnct[cid], t)].append(cid)
                return
            if s != "text":  # rule-like results decide whether a pair is ruled out (null judge)
                f_new = self._fails(cid, new.status)
                f_old = old is not None and self._fails(cid, old.status)
                if f_new != f_old:
                    nct = self.cnct[cid]
                    key = (pid, nct)
                    nf = self.nfail[view]
                    n = nf[key] + (1 if f_new else -1)
                    nf[key] = n
                    if pid not in self.dead[view] and nct in self.pairs[view][pid]:
                        if f_new and n == 1:
                            self.open_text[view][pid] -= len(self.trial_text[nct])
                        elif not f_new and n == 0:
                            self.open_text[view][pid] += len(self.trial_text[nct])
                            for S in b_strats:
                                moved = self.parked[S][pid].pop(nct, None)
                                if moved:
                                    self.pend[S][pid] |= moved
            if self._dying[view] == pid:
                self._death_res[view].setdefault(pid, {})[cid] = new.status
            m = self._m(t)
            acc = self.acc
            if trig == "init":
                if view == "e":
                    if s != "text":  # text: counted per pair in _admit (a baseline asks all of them)
                        acc[(m, coh, "common", ("init_" if self.phase == "initial" else "admit_") + s)] += 1
                    if s == "text":
                        acc[(m, coh, "ours", ("init" if self.phase == "initial" else "admit") + "_judge_calls")] += 1
                else:
                    if s == "text":
                        self._cause(coh, cid, "initial_load" if self.phase == "initial" else "admission", pid)
                return
            acc[(m, coh, S_ours, "evals_" + s)] += 1
            self.cid_acc[(coh, cid, S_ours, "evals")] += 1
            if view == "e" and (not self._death_now or trig == "timer"):
                self.cid_acc[(coh, cid, "ours_event", "triggered")] += 1
            if trig == "timer":
                acc[(m, coh, S_ours, "timer_evals")] += 1
            if s == "text" and view == "b":
                if trig == "timer":
                    self._cause(coh, cid, "released_by_timer", pid)
                else:
                    key = self._attr(cid)
                    if key is None:
                        self._cause(coh, cid, "released_by_rule_change", pid)
                    else:
                        self._cause(coh, cid, "touched_by_event", pid)
                        self.cause_key[key] += 1
            if old is not None and old.status != new.status:
                acc[(m, coh, S_ours, "changed")] += 1
                for S in b_strats:
                    d = self.chg[S][pid]
                    if cid not in d:
                        d[cid] = (t, old.status)
                if view == "b":
                    self._step[(pid, self.cnct[cid], t)].append(cid)
                    self.cid_acc[(coh, cid, "ours_burst", "changed")] += 1
        return hook

    def _cause(self, coh: str, cid: str, cause: str, pid: str) -> None:
        """Every judge call of the per-burst engine (initial load, admission, event, release) comes here."""
        self.cause[(coh, cause, self.cpat[cid])] += 1
        self.cid_acc[(coh, cid, "ours_burst", "llm")] += 1
        self.judged.add((pid, cid))

    def _attr(self, cid: str) -> str | None:
        """Which dependency key of the current burst touched this criterion (None: none did)."""
        if not self._bkeys:
            return None
        for i, (key, hits) in enumerate(self._bkeys):
            if key == "demo:death":
                return key
            if hits is None:
                hits = self.index.lookup(key)
                self._bkeys[i] = (key, hits)
            if cid in hits:
                return key
        return None

    # ------------------------------------------------- status-change output

    def _count_e(self, changes) -> None:
        for c in changes:
            if c.old_status is not None and c.new_status is not None and c.old_status != c.new_status:
                self.acc[(self._m(c.ts), self.coh[c.patient_id], "ours_event", "status_changes")] += 1

    def _rows_b(self, changes, label: str | None = None, burst: list[dict] | None = None) -> None:
        rec = self.cfg.record_status_changes
        cur = self.eng_b.trial_statuses
        for c in changes:
            pid, nct, t = c.patient_id, c.nct_id, c.ts
            coh = self.coh[pid]
            m = self._m(t)
            if c.old_status != c.new_status:
                if c.old_status is not None:
                    self.acc[(m, coh, "ours_burst", "status_changes")] += 1
                    self.sdelta[(m, coh, c.old_status)] -= 1
                if c.new_status is not None:
                    self.sdelta[(m, coh, c.new_status)] += 1
                was, now = c.old_status in CANDIDATE, c.new_status in CANDIDATE
                if now and not was:
                    self.cflow[(nct, m, "initial" if label == "initial_load" else "gain")] += 1
                elif was and not now:
                    self.cflow[(nct, m, "loss")] += 1
            if c.new_status == "eligible":
                self.ever_eligible.add((pid, nct))
            if not rec:
                continue
            trig = label if (label and c.trigger == "init") else c.trigger
            cids = self._step.get((pid, nct, t), ())
            ev_id = ev_kind = ev_code = None
            if burst and c.trigger == "event" and cids:
                first = cids[0]
                for e in burst:
                    if e["kind"] == "death" or first in self.index.lookup(event_key(e)):
                        ev_id, ev_kind = e["event_id"], e["kind"]
                        ev_code = None if e["kind"] == "death" else f"{e['system']}:{e['code']}"
                        break
            ts_now = cur.get(pid, {}).get(nct)
            self.rows.append((pid, coh, nct, t, c.old_status, c.new_status, c.old_blocking, c.new_blocking,
                              ts_now.to_confirm if ts_now is not None else None,
                              trig, "|".join(cids), ev_id, ev_kind, ev_code))
        self._step.clear()

    # ------------------------------------------------ asynchronous judging

    def _load_schedule(self) -> None:
        """``judge="schedule"``: answers recorded elsewhere (e.g. by the stream), for this partition's patients."""
        import json

        with open(self.cfg.answer_schedule, encoding="utf-8") as fh:
            for line in fh:
                if not line.strip():
                    continue
                r = json.loads(line)
                if r["patient_id"] in self.records:
                    self._push_answer(int(r["at"]), r["patient_id"], int(r["after_bursts"]), r["answer"],
                                      r.get("grp"))

    def _push_answer(self, at: int, pid: str, after_bursts: int, answer: dict, grp=None) -> None:
        """``grp``: answers of one patient with the same group are applied in one call (the stream applies
        consecutive answers together); None = everything due for the patient at once."""
        heapq.heappush(self._answer_heap, (at, self._answer_seq, pid, after_bursts, answer, grp))
        self._answer_seq += 1

    def _apply_grouped(self, pid: str, items: list[tuple]) -> None:
        """items: (answer, grp) in order; consecutive equal groups in one call."""
        i = 0
        while i < len(items):
            j = i + 1
            while j < len(items) and items[j][1] == items[i][1]:
                j += 1
            self._apply_answers(pid, [a for a, _ in items[i:j]])
            i = j

    def _after_step(self, t: int) -> None:
        """Turn the requests of the last engine call into scheduled stub answers (delay 0: deliver now)."""
        if not self._requests:
            return
        reqs, self._requests = self._requests, []
        if self.cfg.request_log:
            self._log_requests(reqs)
        if self.cfg.judge != "stub":
            return
        for pid, crit, tr, h, _trig in reqs:
            ans = stub_answer({"request_id": request_id(pid, crit.criterion_id, h), "patient_id": pid,
                               "trial_id": crit.nct_id, "criterion_id": crit.criterion_id, "facts_hash": h},
                              answered_at=tr + self.cfg.answer_delay)
            self._push_answer(tr + self.cfg.answer_delay, pid, self._nb[pid], ans)
        if self.cfg.answer_delay == 0:
            self._deliver_at(t)

    def _log_requests(self, reqs) -> None:
        import json as _json

        from ctm.match.facts import fact_view

        views = self.cfg.request_log == "views"
        for pid, crit, t, h, trig in reqs:
            st = self.eng_b.states[pid]
            pats = tuple(crit.depends_on)
            n = _n_facts(st, pats)
            vh = None
            if views:
                v = fact_view(st, pats)
                vh = hashlib.sha1(_json.dumps([v["items"], v["deceased_at"]], separators=(",", ":"),
                                              sort_keys=True).encode()).hexdigest()
            self.req_rows.append((pid, crit.criterion_id, t, h, trig, n, vh))

    def _deliver_at(self, t: int) -> None:
        """Deliver every scheduled answer due at or before ``t`` (the engines' clock is already ``t``)."""
        due: dict[str, list[tuple]] = defaultdict(list)
        while self._answer_heap and self._answer_heap[0][0] <= t:
            at, _, pid, k, ans, grp = heapq.heappop(self._answer_heap)
            if self._nb[pid] < k:  # its burst (same second) is not processed yet: deliver right after it
                self._deferred[pid].append((k, ans, grp))
                continue
            due[pid].append((ans, grp))
        for pid in sorted(due):
            self._apply_grouped(pid, due[pid])

    def _deliver_deferred(self, pid: str) -> None:
        wait = self._deferred.get(pid)
        if not wait:
            return
        now = [(a, g) for k, a, g in wait if k <= self._nb[pid]]
        self._deferred[pid] = [x for x in wait if x[0] > self._nb[pid]]
        if now:
            self._apply_grouped(pid, now)

    def _apply_answers(self, pid: str, answers: list[dict]) -> None:
        self._rows_b(self.eng_b.apply_answers(pid, answers))
        self._count_e(self.eng_e.apply_answers(pid, answers))
        self.answers_delivered += len(answers)
        self._after_step(self.eng_b.clock)

    # ------------------------------------------------------ B samples

    def _sample(self, S: str, pid: str, t: int, m: int) -> None:
        view = VIEW_OF[S]
        eng = self.eng[view]
        coh = self.coh[pid]
        acc = self.acc
        tc = self.tcount[view].get(pid)
        if tc:
            for s, n in zip(EVAL_STATUSES, tc):
                if n:
                    acc[(m, coh, S, "evals_" + s)] += n
        ot = self.open_text[view][pid]
        if ot and pid not in self.dead[view]:
            acc[(m, coh, S, "llm_cascade")] += ot
        ra = self.recent_adm.get(pid)
        if ra and tc and any(tc):  # pairs admitted after the patient's last event: record unchanged
            for nct, n, open_then in ra:
                if nct not in self.pairs[view].get(pid, ()):
                    continue
                acc[(m, coh, S, "llm_record_hit")] += n
                if open_then and self._is_open(view, pid, nct):
                    acc[(m, coh, S, "llm_record_hit_cascade")] += n
        d = self.txt_dirty[S].pop(pid, None)
        if d:
            acc[(m, coh, S, "llm_dep")] += len(d)
            for cid in d:
                self.cid_acc[(coh, cid, S, "llm_dep")] += 1
        p = self.pend[S].pop(pid, None)
        if p:
            n = 0
            log = self.cfg.request_log is not None
            for cid in sorted(p) if log else p:
                nct = self.cnct[cid]
                if self._is_open(view, pid, nct):
                    n += 1
                    if log:  # the baseline's request (cascade + dependency cache), with its real facts hash
                        crit = self.crit[cid]
                        st = eng.states[pid]
                        self.breq_rows.append((S, pid, cid, t, eng.facts_hash(pid, crit),
                                               _n_facts(st, tuple(crit.depends_on))))
                elif pid not in self.dead[view] and nct in self.pairs[view][pid]:
                    self.parked[S][pid][nct].add(cid)
            if n:
                acc[(m, coh, S, "llm_dep_cascade")] += n
        ch = self.chg[S].pop(pid, None)
        if ch:
            res = eng.results.get(pid, {})
            dres = self._death_res[view].get(pid, {})
            for cid, (tc_, seen) in ch.items():
                r = res.get(cid)
                cur = r.status if r is not None else dres.get(cid)
                if cur is None:
                    continue  # pair dropped at death before this baseline looked again
                if cur != seen:
                    acc[(m, coh, S, "changed")] += 1
                    self._delay(S, coh, t - tc_)
                else:
                    acc[(m, coh, S, "masked_changes")] += 1

    # --------------------------------------------------------- tracking

    def _admit(self, pid: str, nct: str, t: int, initial: bool) -> None:
        if self.cfg.untrack_at_death and pid in self.dead["b"]:
            return
        self.eng_e.track(pid, nct)
        self._rows_b(self.eng_b.track(pid, nct), "initial_load" if initial else "admission")
        texts = self.trial_text[nct]
        for v in "eb":
            self.pairs[v][pid].add(nct)
            tc = self.tcount[v].setdefault(pid, [0] * len(EVAL_STATUSES))
            for i, n in enumerate(self.trial_n[nct]):
                tc[i] += n
            if self.nfail[v][(pid, nct)] == 0 and pid not in self.dead[v]:
                self.open_text[v][pid] += len(texts)
            elif texts:
                for S in STRATS_OF_VIEW[v]:  # never asked yet: the cascade asks when the pair reopens
                    self.parked[S][pid][nct].update(texts)
        self.ttext[pid].update(texts)
        coh = self.coh[pid]
        m = self._m(t)
        self.acc[(m, coh, "common", ("init" if initial else "admit") + "_text")] += len(texts)
        open_now = self.nfail["b"][(pid, nct)] == 0 and pid not in self.dead["b"]
        if open_now:
            self.acc[(m, coh, "common", ("init" if initial else "admit") + "_text_cascade")] += len(texts)
        if texts:  # whole-record cache: these answers stay valid until the record changes
            self.recent_adm[pid].append((nct, len(texts), open_now))
        self.pair_start[(pid, nct)] = (self.n_ev[pid], self.n_bu[pid], self.n_days[pid], t)
        self.acc[(m, coh, "common", "initial_pairs" if initial else "admitted_pairs")] += 1

    def _bump(self, pid: str, e: dict) -> None:
        """A fact version bump for the tracked text criteria this event touches."""
        tt = self.ttext.get(pid)
        if not tt:
            return
        if e["kind"] == "death":
            hit = set(tt)
        else:
            hit = self.index.lookup(event_key(e)) & tt
        if not hit:
            return
        for S in B_STRATS:
            if self.cfg.untrack_at_death and pid in self.dead[VIEW_OF[S]] and e["kind"] != "death":
                continue
            self.txt_dirty[S][pid] |= hit
            self.pend[S][pid] |= hit

    def _on_death(self, view: str, pid: str, t: int) -> None:
        """After the death round of one engine: the patient is ruled out everywhere in this view."""
        self.dead[view].add(pid)
        self.open_text[view][pid] = 0

    def _drop_dead(self, view: str, pid: str, t: int) -> None:
        """untrack_at_death: forget the patient's pairs in this view (after its baselines looked)."""
        if view == "b":
            for nct in self.pairs[view][pid]:
                if (pid, nct) in self.pair_start and (pid, nct) not in self.pair_end:
                    self.pair_end[(pid, nct)] = (self.n_ev_at_death.get(pid, self.n_ev[pid]), self.n_bu[pid],
                                                 self.n_days[pid], t)
                self.sdelta[(self._m(t), self.coh[pid], "ineligible")] -= 1  # reported, then dropped
                self.acc[(self._m(t), self.coh[pid], "common", "dropped_pairs")] += 1
            self.ttext.pop(pid, None)
        self.pairs[view].pop(pid, None)
        self.tcount[view][pid] = [0] * len(EVAL_STATUSES)
        for S in STRATS_OF_VIEW[view]:
            self.txt_dirty[S].pop(pid, None)
            self.pend[S].pop(pid, None)
            self.parked[S].pop(pid, None)
            if S == "B3":
                self.chg[S].pop(pid, None)
        self._death_res[view].pop(pid, None)

    # ---------------------------------------------------------- phases

    def load_history(self) -> None:
        t0 = time.perf_counter()
        st_e = {pid: PatientState(rec) for pid, rec in self.records.items()}
        st_b = {pid: PatientState(rec) for pid, rec in self.records.items()}
        for _, rows in iter_events(self.cfg.events_dir, "history", self.pids):
            for r in rows:
                pid = r["patient_id"]
                a = st_e.get(pid)
                if a is None:
                    continue
                d = a.death_ts
                if d is not None and r["ts"] > d:
                    self.history_after_death += 1
                    continue
                a.apply(r)
                st_b[pid].apply(r)
                self.history_events += 1
        self._states = (st_e, st_b)
        self.timing["history_s"] = time.perf_counter() - t0

    def initial_load(self) -> None:
        t0 = time.perf_counter()
        st_e, st_b = self._states
        del self._states
        self.n_ev_at_death: dict[str, int] = {}
        self.phase = "initial"
        for pid in self.pids:
            self.eng_e.add_patient(st_e[pid], as_of=self.w0)
            self.eng_b.add_patient(st_b[pid], as_of=self.w0)
            for v in "eb":
                self.tcount[v][pid] = [0] * len(EVAL_STATUSES)
                if st_b[pid].death_ts is not None and st_b[pid].death_ts <= self.w0:
                    self.dead[v].add(pid)
            admit, timers = self.gate.initial(st_b[pid], self.w0)
            for nct in admit:
                self._admit(pid, nct, self.w0, True)
            for w, nct in timers:
                heapq.heappush(self.gate_heap, (w, pid, nct))
        self.phase = "replay"
        self._after_step(self.w0)
        self.timing["initial_load_s"] = time.perf_counter() - t0

    def replay(self) -> None:
        t0 = time.perf_counter()
        for _, rows in iter_events(self.cfg.events_dir, "replay", self.pids, self.cfg.replay_months):
            for ts, pid, evs in iter_bursts(rows):
                self.until(ts)
                self.burst(ts, pid, evs)
        end = self.w1
        lo, hi = self.cfg.replay_months
        if hi:
            y, m = int(hi[:4]), int(hi[5:7]) + 1
            if m == 13:
                y, m = y + 1, 1
            end = min(end, to_epoch(f"{y:04d}-{m:02d}-01"))
            self.checkpoints = [c for c in self.checkpoints if c < end] + [end]
        self.until(end)
        self.end_time = end
        self.timing["replay_s"] = time.perf_counter() - t0

    def until(self, ts: int) -> None:
        """Handle every scheduled point (midnight batch, checkpoint, gate timer) at or before ts."""
        while True:
            best = None
            if self.cur_day is not None:
                mid = (self.cur_day + 1) * DAY
                if mid <= ts:
                    best = (mid, 0)
            if self.ck_i < len(self.checkpoints) and self.checkpoints[self.ck_i] <= ts:
                c = (self.checkpoints[self.ck_i], 1)
                best = c if best is None or c < best else best
            if self.gate_heap and self.gate_heap[0][0] <= ts:
                g = (self.gate_heap[0][0], 2)
                best = g if best is None or g < best else best
            if self._answer_heap and self._answer_heap[0][0] <= ts:
                a = (self._answer_heap[0][0], 3)
                best = a if best is None or a < best else best
            if best is None:
                return
            t, kind = best
            self.advance(t)
            if kind == 0:
                self.close_day(t)
            elif kind == 1:
                self.checkpoint(t)
                self.ck_i += 1
            elif kind == 2:
                while self.gate_heap and self.gate_heap[0][0] == t:
                    _, pid, nct = heapq.heappop(self.gate_heap)
                    st = self.eng_b.states[pid]
                    if nct not in self.eng_b.tracked[pid] and self.gate.admits(st, nct, t):
                        self._admit(pid, nct, t, False)
                self._after_step(t)
            else:
                self._deliver_at(t)

    def advance(self, t: int) -> None:
        self._count_e(self.eng_e.advance_time(t))
        self._rows_b(self.eng_b.advance_time(t))
        self._after_step(t)

    def close_day(self, mid: int) -> None:
        m = self._m(mid - 1)
        for pid in sorted(self.active):
            self._sample("B3", pid, mid, m)
            self.n_days[pid] += 1
        self.active.clear()
        self.cur_day = None

    def burst(self, ts: int, pid: str, evs: list[dict]) -> None:
        if pid not in self.records:
            return
        self._nb[pid] += 1
        self._burst(ts, pid, evs)
        if self.async_judge:
            self._after_step(ts)
            self._deliver_deferred(pid)

    def _burst(self, ts: int, pid: str, evs: list[dict]) -> None:
        if self.cur_day is None:
            self.cur_day = ts // DAY
        eng_e = self.eng_e
        ctr = eng_e.counters
        coh = self.coh[pid]
        m = self._m(ts)
        acc = self.acc
        by_trig = ctr.evaluations_by_trigger
        untrack = self.cfg.untrack_at_death
        applied = []
        died = False
        stale_b3 = (ts // DAY + 1) * DAY - ts
        for e in evs:
            before = by_trig["event"]
            n_applied, n_dead = ctr.events_applied, ctr.events_after_death
            is_death = e["kind"] == "death"
            self._death_now = is_death
            if is_death:
                self._dying["e"] = pid
            self._count_e(eng_e.process(e))  # the engine ignores (and counts) events after death
            self._death_now = False
            self._dying["e"] = None
            if ctr.events_applied == n_applied:
                if ctr.events_after_death != n_dead:
                    acc[(m, coh, "common", "events_after_death")] += 1
                else:
                    acc[(m, coh, "common", "duplicate_events")] += 1
                continue
            touched = by_trig["event"] - before
            applied.append(e)
            self.n_ev[pid] += 1
            self.recent_adm.pop(pid, None)
            acc[(m, coh, "common", "events")] += 1
            self._trigger_stats(e, coh, touched, bool(self.pairs["e"].get(pid)))
            if is_death:
                self._on_death("e", pid, ts)
                died = True
            self._bump(pid, e)
            self._sample("B1", pid, ts, m)
            self._delay("B3_event", coh, stale_b3)
            if is_death and untrack:
                self.n_ev_at_death[pid] = self.n_ev[pid]
                self._drop_dead("e", pid, ts)
        self._bkeys = [("demo:death" if e["kind"] == "death" else event_key(e), None) for e in applied]
        if died:
            self._dying["b"] = pid
        self._rows_b(self.eng_b.process_burst(evs), burst=applied)
        self._dying["b"] = None
        self._bkeys = None
        if not applied:
            return
        if died:
            self._on_death("b", pid, ts)
        self.n_bu[pid] += 1
        acc[(m, coh, "common", "bursts")] += 1
        self._sample("B2", pid, ts, m)
        self.active.add(pid)
        if died and untrack:
            self._drop_dead("b", pid, ts)
            return
        admit, timers = self.gate.on_burst(self.eng_b.states[pid], applied, ts, self.eng_b.tracked[pid])
        for nct in admit:
            self._admit(pid, nct, ts, False)
        for w, nct in timers:
            heapq.heappush(self.gate_heap, (w, pid, nct))

    def _trigger_stats(self, e: dict, coh: str, touched: int, tracked: bool) -> None:
        key = "demo:death" if e["kind"] == "death" else event_key(e)
        ks = self.kstats.get(key)
        if ks is None:
            ks = self.kstats[key] = [0, 0, 0]
        ks[0] += 1
        ks[1] += touched
        k2 = (coh, e["kind"])
        kk = self.kind_stats.get(k2)
        if kk is None:
            kk = self.kind_stats[k2] = [0, 0, 0, 0]
        kk[0] += 1
        kk[1] += touched
        if not touched:
            ks[2] += 1
            kk[2] += 1
        if not tracked:
            kk[3] += 1

    def checkpoint(self, t: int) -> None:
        """Compare the per-burst engine with a from-scratch recomputation for the sampled patients.

        Trial statuses (status, blocking) are always compared. Criterion results
        are compared except stale text criteria of the cascade (they only exist in
        ruled-out pairs and are, by design, not judged)."""
        t0 = time.perf_counter()
        pids = self.ck_pids
        rec: dict[str, Any] = {"t": t, "patients": len(pids), "compared": Counter(), "mismatches": Counter(),
                               "trials_compared": 0, "trial_mismatches": 0, "stale_skipped": 0,
                               "event_vs_burst_mismatches": 0}
        # experiment 2 breakdowns: criterion results by kind of time dependence (compared / wrong),
        # wrong pair statuses by how they differ and by the causes of the wrong criteria inside the pair
        by_cause = {k: Counter() for k in CAUSE_COUNTERS}
        if pids:
            full = self.eng_b.full_recompute(as_of=t, patients=pids)
            snap = self.eng_b.snapshot(pids)
            stale = {p: self.eng_b.stale_text(p) for p in pids} if self.cfg.lazy_text else {}
            for (pid, cid) in full.criteria:
                if cid in stale.get(pid, ()):
                    rec["stale_skipped"] += 1
                else:
                    rec["compared"][crit_category(self.crit[cid])] += 1
                    by_cause["compared_by_cause"][self.ccause[cid]] += 1
            rec["trials_compared"] = len(full.trials)
            pair_causes: dict[tuple[str, str], set[str]] = defaultdict(set)
            wrong_pairs = []
            for kind, key, mine, theirs in snap.diff(full):
                if kind == "criterion":
                    if key[1] in stale.get(key[0], ()):
                        continue
                    rec["mismatches"][crit_category(self.crit[key[1]])] += 1
                    cause = self.ccause[key[1]]
                    by_cause["mismatches_by_cause"][cause] += 1
                    pair_causes[(key[0], self.cnct[key[1]])].add(cause)
                else:
                    rec["trial_mismatches"] += 1
                    wrong_pairs.append(key)
                    by_cause["trial_mismatch_kinds"][trial_mismatch_kind(mine, theirs)] += 1
            for key in wrong_pairs:
                cs = pair_causes.get(key, ())
                by_cause["trial_mismatches_by_cause"][
                    "no_wrong_criterion" if not cs else next(iter(cs)) if len(cs) == 1 else "several"] += 1
            se = self.eng_e.snapshot(pids)
            rec["event_vs_burst_mismatches"] = sum(1 for kind, *_ in se.diff(snap) if kind == "trial")
        rec["compared"] = dict(rec["compared"])
        rec["mismatches"] = dict(rec["mismatches"])
        for k, v in by_cause.items():
            rec[k] = dict(v)
        self.consistency.append(rec)
        self.timing["consistency_s"] = self.timing.get("consistency_s", 0.0) + time.perf_counter() - t0

    # ------------------------------------------------------------ result

    def finish(self) -> dict:
        end_m = self._m(self.end_time - 1)
        for S in B_STRATS:
            eng = self.eng[VIEW_OF[S]]
            for pid, ch in self.chg[S].items():
                res = eng.results.get(pid, {})
                for cid, (tc, seen) in ch.items():
                    r = res.get(cid)
                    if r is not None and r.status != seen:
                        self.acc[(end_m, self.coh[pid], S, "never_visible")] += 1
        expo: Counter = Counter()
        years: Counter = Counter()
        first_admit: dict[str, int] = {}
        for (pid, nct), (e0, b0, d0, t0) in self.pair_start.items():
            coh = self.coh[pid]
            e1, b1, d1, t1 = self.pair_end.get((pid, nct), (self.n_ev[pid], self.n_bu[pid], self.n_days[pid],
                                                             self.end_time))
            expo[(coh, nct, "B1")] += e1 - e0
            expo[(coh, nct, "B2")] += b1 - b0
            expo[(coh, nct, "B3")] += d1 - d0
            death = self.eng_b.states[pid].death_ts
            t_end = min(t1, death) if death is not None else t1
            years[(coh, "pair_years")] += max(0, t_end - t0) / (365.25 * DAY)
            first_admit[pid] = min(first_admit.get(pid, t0), t0)
        for pid, t0 in first_admit.items():
            death = self.eng_b.states[pid].death_ts
            t_end = min(self.end_time, death) if death is not None else self.end_time
            years[(self.coh[pid], "patient_years")] += max(0, t_end - t0) / (365.25 * DAY)
        final: Counter = Counter()
        for pid, d in self.eng_b.trial_statuses.items():
            coh = self.coh[pid]
            res = self.eng_b.results[pid]
            stale = self.eng_b.stale_text(pid) if self.cfg.lazy_text else set()
            for nct, ts in d.items():
                final[(coh, "status", ts.status)] += 1
                final[("trial", nct, ts.status)] += 1
                if ts.deceased:
                    final[(coh, "deceased", ts.status)] += 1
                if ts.blocking == 1:
                    final[(coh, "one_away", ts.status)] += 1
                if (pid, nct) in self.ever_eligible:
                    final[(coh, "ever_eligible", "pairs")] += 1
                final[(coh, "to_confirm_sum", ts.status)] += ts.to_confirm
                if ts.status in CANDIDATE:
                    kinds = Counter()
                    for cid in self.trial_cids[nct]:
                        crit = self.crit[cid]
                        st_ = "unknown" if cid in stale else res[cid].status
                        if criterion_outcome(crit, st_) == PENDING:
                            kinds[item_kind(crit)] += 1
                    n = sum(kinds.values())
                    final[(coh, "candidate_items", min(n, 3))] += 1
                    for k, v in kinds.items():
                        final[(coh, "candidate_items_by_kind", k)] += v
                        final[(coh, "candidates_having_kind", k)] += 1
                    if n and set(kinds) <= {"human", "data_missing", "unclear_polarity"}:
                        final[(coh, "candidate_only_human_or_data", "pairs")] += 1
                    if n == 1:
                        final[(coh, "one_item_kind", next(iter(kinds)))] += 1
        extra = self._extra()
        tracked_patients = Counter(self.coh[p] for p, t in self.eng_b.tracked.items() if t)
        ever_tracked = Counter(self.coh[p] for p in first_admit)
        patients = Counter(self.coh.values())
        self.timing["peak_memory_mb"] = peak_memory_mb()
        if self.cfg.request_log and self.cfg.out_dir:
            import pyarrow as pa
            import pyarrow.parquet as pq

            rp = Path(self.cfg.out_dir) / "_requests" / f"requests-{self.part_id:04d}.parquet"
            rp.parent.mkdir(parents=True, exist_ok=True)
            cols = list(zip(*self.req_rows)) if self.req_rows else [[] for _ in range(7)]
            names = ("patient_id", "criterion_id", "ts", "facts_hash", "trigger", "n_facts", "view_hash")
            types = (pa.string(), pa.string(), pa.int64(), pa.string(), pa.string(), pa.int32(), pa.string())
            pq.write_table(pa.table({n: pa.array(list(c), type=ty) for n, c, ty in zip(names, cols, types)}), str(rp))
            # the counted baselines' requests (cascade + dependency cache) at their samples; their initial and
            # admission requests are the same as ours (trigger "init" in the file above)
            cols = list(zip(*self.breq_rows)) if self.breq_rows else [[] for _ in range(6)]
            names = ("strategy", "patient_id", "criterion_id", "ts", "facts_hash", "n_facts")
            types = (pa.string(), pa.string(), pa.string(), pa.int64(), pa.string(), pa.int32())
            pq.write_table(pa.table({n: pa.array(list(c), type=ty) for n, c, ty in zip(names, cols, types)}),
                           str(rp.with_name(f"baseline-requests-{self.part_id:04d}.parquet")))
        path = None
        if self.cfg.record_status_changes and self.cfg.out_dir:
            path = write_rows(self.rows, Path(self.cfg.out_dir) / "_parts" / f"status_changes-{self.part_id:04d}.parquet")
        return {
            "part_id": self.part_id,
            "acc": self.acc, "cid_acc": self.cid_acc, "dly": self.dly, "dly_max": self.dly_max,
            "kstats": self.kstats, "kind_stats": self.kind_stats, "sdelta": self.sdelta,
            "cause": self.cause, "cause_key": self.cause_key, "cflow": self.cflow, "extra": extra,
            "expo": expo, "years": years, "final": final, "consistency": self.consistency,
            "patients": patients, "tracked_patients": tracked_patients, "ever_tracked_patients": ever_tracked,
            "history_events": self.history_events, "history_after_death": self.history_after_death,
            "engine_e": self.eng_e.counters.to_dict(), "engine_b": self.eng_b.counters.to_dict(),
            "pending_timers": self.eng_b.pending_timers,
            "timing": self.timing, "status_changes_path": str(path) if path else None,
            "status_changes_rows": len(self.rows),
        }

    def _extra(self) -> Counter:
        """Per-trial and per-disease detail for large rule sets (keys are tuples, values counts).

        * ``("pairs_ever", coh, nct)``, ``("final", coh, nct, status)``, ``("items", coh, nct, 0..3)``,
          ``("item_kind", coh, nct, kind)``: tracked pairs and the end-of-window split per trial;
        * ``("latest", coh, nct, scope)``: distinct (patient, text criterion) ever asked (= the requests left
          if only the latest one per (patient, criterion) is answered); scope ``all``, ``tracked_end`` (the
          pair is still tracked at the end) or ``le2_end`` (the pair is a candidate with at most 2 items left
          at the end);
        * ``("ruled_out", coh, nct, signature)``: ruled-out pairs by the kinds of failing criteria
          (``demographic`` / ``time`` / ``clinical`` joined with ``+``);
        * ``("dyears", coh, disease, "patient_years"|"pair_years")`` (floats), ``("dpatients", coh, disease)``;
        * ``("blob", ...)``: JSON size of the per-patient engine blob (a fixed 10% of patients).
        """
        import json as _json

        ex: Counter = Counter()
        eng = self.eng_b
        le2: set[tuple[str, str]] = set()
        for pid, d in eng.trial_statuses.items():
            coh = self.coh[pid]
            res = eng.results[pid]
            stale = eng.stale_text(pid) if self.cfg.lazy_text else set()
            for nct, ts in d.items():
                ex[("final", coh, nct, ts.status)] += 1
                if ts.status in CANDIDATE:
                    n = 0
                    for cid in self.trial_cids[nct]:
                        crit = self.crit[cid]
                        st_ = "unknown" if cid in stale else res[cid].status
                        if criterion_outcome(crit, st_) == PENDING:
                            n += 1
                            ex[("item_kind", coh, nct, item_kind(crit))] += 1
                    ex[("items", coh, nct, min(n, 3))] += 1
                    if n <= 2:
                        le2.add((pid, nct))
                elif ts.status == "ineligible":
                    kinds = set()
                    for cid in self.trial_cids[nct]:
                        if cid in stale:
                            continue
                        crit = self.crit[cid]
                        if criterion_outcome(crit, res[cid].status) == FAIL:
                            kinds.add(failure_kind(crit))
                    ex[("ruled_out", coh, nct, "+".join(sorted(kinds)) or "deceased")] += 1
        for (pid, nct) in self.pair_start:
            ex[("pairs_ever", self.coh[pid], nct)] += 1
        for pid, cid in self.judged:
            coh = self.coh[pid]
            nct = self.cnct[cid]
            ex[("latest", coh, nct, "all")] += 1
            if nct in eng.tracked.get(pid, ()):
                ex[("latest", coh, nct, "tracked_end")] += 1
            if (pid, nct) in le2:
                ex[("latest", coh, nct, "le2_end")] += 1
        trials = self.gate.trials
        first: dict[tuple[str, str], int] = {}
        for (pid, nct), (_e, _b, _d, t0) in self.pair_start.items():
            t1 = self.pair_end.get((pid, nct), (0, 0, 0, self.end_time))[3]
            death = eng.states[pid].death_ts
            t_end = min(t1, death) if death is not None else t1
            for dis in (trials[nct].primary or "(none)",):  # per primary disease: trials partition
                ex[("dyears", self.coh[pid], dis, "pair_years")] += max(0, t_end - t0) / (365.25 * DAY)
                k = (pid, dis)
                first[k] = min(first.get(k, t0), t0)
        for (pid, dis), t0 in first.items():
            death = eng.states[pid].death_ts
            t_end = min(self.end_time, death) if death is not None else self.end_time
            ex[("dyears", self.coh[pid], dis, "patient_years")] += max(0, t_end - t0) / (365.25 * DAY)
            ex[("dpatients", self.coh[pid], dis)] += 1
        for pid in self.pids:  # a fixed 10% of patients, independent of how patients are partitioned
            if not in_consistency_sample(pid, 0.1):
                continue
            b = len(_json.dumps(eng.export_patient(pid), separators=(",", ":")))
            grp = "blob_tracked" if eng.tracked.get(pid) else "blob_untracked"
            for g in ("blob", grp):
                ex[(g, "bytes")] += b
                ex[(g, "n")] += 1
            if b > ex[("blob", "max")]:
                ex[("blob", "max")] = b
        return ex

    def run(self) -> dict:
        t0 = time.perf_counter()
        self.load_history()
        self.initial_load()
        self.replay()
        out = self.finish()
        out["timing"]["total_s"] = time.perf_counter() - t0
        return out


ROW_COLUMNS = ("patient_id", "cohort", "nct_id", "ts", "from_status", "to_status", "from_blocking",
               "to_blocking", "to_confirm", "trigger", "criteria", "event_id", "event_kind", "event_code")


def write_rows(rows: list[tuple], path: Path) -> Path:
    import pyarrow as pa
    import pyarrow.parquet as pq

    path.parent.mkdir(parents=True, exist_ok=True)
    cols = list(zip(*rows)) if rows else [[] for _ in ROW_COLUMNS]
    types = [pa.string(), pa.string(), pa.string(), pa.int64(), pa.string(), pa.string(), pa.int32(),
             pa.int32(), pa.int32(), pa.string(), pa.string(), pa.string(), pa.string(), pa.string()]
    t = pa.table({n: pa.array(list(c), type=ty) for n, c, ty in zip(ROW_COLUMNS, cols, types)})
    pq.write_table(t, str(path))
    return path
