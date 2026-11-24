"""Replay one partition of patients and account the work of five strategies.

What runs for real
------------------
Two :class:`~ctm.match.IncrementalEngine` instances see the same events:

* ``eng_e`` ("ours, per event") processes every event on its own;
* ``eng_b`` ("ours, per burst") processes each burst (one patient, one second)
  with :meth:`~ctm.match.IncrementalEngine.process_burst`.

Both keep timers (unless ``use_timers`` is off) and ignore events after the
patient's death (counted). Tracked pairs come from :class:`CandidateGate`.

What is counted (not executed)
------------------------------
The baselines re-check every tracked criterion of a patient:

* B1 after every event, B2 after every burst, B3 once per simulated day (at
  the following midnight) for every patient with an event that day.

Their cost is ``number of tracked criteria (by status) x number of samples``.
Their observed result changes are derived from the exact status timeline that
the incremental engines keep: a criterion is "dirty" for strategy S once its
status changes after S's last sample, and S observes a change at its next
sample if the status then differs from the one S saw (so changes that revert
before S looks are not counted, exactly like a real re-check). The delay from
the true change to that sample is the strategy's staleness.

Exact LLM cache. A cache keyed by (criterion, hash of the patient facts the
criterion depends on) misses exactly when a fact the criterion depends on was
added since the last call: patient facts only grow during replay, so the
fact set changes iff an event matching one of the criterion's dependency keys
(or a death) was applied. Those are precisely the events for which the
dependency index returns the criterion, so ``eng_e``'s event-triggered
evaluations of text criteria are the cache "version bumps". A strategy's
cached LLM calls = samples at which at least one bump happened since its
previous call. ``ctm.replay.verify`` checks all of this against really
executed baselines with real fact hashes.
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
from ctm.match.trial import PENDING, criterion_outcome
from ctm.rules.keys import event_key
from ctm.state import PatientState, to_epoch
from ctm.state.timeutil import DAY

from .gate import CandidateGate
from .rulesets import RuleSet
from .source import iter_bursts, iter_events
from .sysinfo import peak_memory_mb

STRATEGIES = ("B1", "B2", "B3", "ours_event", "ours_burst")
B_STRATS = ("B1", "B2", "B3")
EVAL_STATUSES = ("rule", "text", "unobservable")
DELAY_EDGES = (0, 60, 3600, 6 * 3600, DAY, 7 * DAY, 30 * DAY, 365 * DAY)
DELAY_LABELS = ("0s", "<=1min", "<=1h", "<=6h", "<=1d", "<=7d", "<=30d", "<=365d", ">365d")


@dataclass
class ReplayConfig:
    events_dir: str
    rules: str
    trials: str | None
    manifest: str
    gate: str = "window"
    use_timers: bool = True
    window_start: str = "2016-11-01T00:00:00Z"
    window_end: str = "2026-11-01T00:00:00Z"
    checkpoint_months: int = 6
    consistency_fraction: float = 0.1
    replay_months: tuple[str | None, str | None] = (None, None)
    out_dir: str | None = None
    record_status_changes: bool = True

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
    """rule_time / rule_static / text / unobservable (for consistency reports)."""
    if crit.status == "rule":
        return "rule_time" if crit.time_sensitive else "rule_static"
    return crit.status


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
        self.trial_cids: dict[str, list[str]] = {}
        self.trial_n: dict[str, tuple[int, int, int]] = {}
        for nct in self.index.trials:
            cids = [c for c in self.index.criteria_of(nct) if self.cstat[c] != "not_patient"]
            self.trial_cids[nct] = cids
            self.trial_n[nct] = tuple(sum(1 for c in cids if self.cstat[c] == s) for s in EVAL_STATUSES)
        self.gate = CandidateGate(ruleset.trials, cfg.gate, (self.w0, self.w1))
        mk = lambda hook: IncrementalEngine(  # noqa: E731
            self.index, gate=_never, use_timers=cfg.use_timers, ignore_after_death=True, on_evaluate=hook)
        self.eng_e = mk(self._hook_e)
        self.eng_b = mk(self._hook_b)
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
        self.acc: Counter = Counter()       # (month, cohort, strategy, metric) -> n
        self.cid_acc: Counter = Counter()    # (cohort, criterion, strategy, metric) -> n
        self.dly: Counter = Counter()        # (series, cohort, 'n'|'sum'|bin) -> n
        self.dly_max: dict[tuple[str, str], int] = {}
        self.kstats: dict[str, list[int]] = {}             # key -> [events, touched, zero]
        self.kind_stats: dict[tuple[str, str], list[int]] = {}  # (cohort, kind) -> [events, touched, zero, untracked]
        self.sdelta: Counter = Counter()     # (month, cohort, status) -> +-n
        self.ever_eligible: set[tuple[str, str]] = set()
        self.tcount: dict[str, list[int]] = {}
        self.n_ev: Counter = Counter()
        self.n_bu: Counter = Counter()
        self.n_days: Counter = Counter()
        self.pair_start: dict[tuple[str, str], tuple[int, int, int]] = {}
        self.chg = {s: defaultdict(dict) for s in B_STRATS}
        self.txt_dirty = {s: defaultdict(set) for s in B_STRATS}
        self.gate_heap: list[tuple[int, str, str]] = []
        self.active: set[str] = set()
        self.cur_day: int | None = None
        self._step: dict[tuple[str, str, int], list[str]] = defaultdict(list)
        self.rows: list[tuple] = []
        self.consistency: list[dict] = []
        self.timing: dict[str, float] = {}
        self.history_events = 0
        self.history_after_death = 0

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

    # -------------------------------------------------------------- hooks

    def _hook_e(self, pid, cid, t, trig, old, new):
        s = self.cstat[cid]
        coh = self.coh[pid]
        if trig == "init":
            self.acc[(self._m(t), coh, "common", ("init_" if self.phase == "initial" else "admit_") + s)] += 1
            return
        m = self._m(t)
        acc = self.acc
        acc[(m, coh, "ours_event", "evals_" + s)] += 1
        self.cid_acc[(coh, cid, "ours_event", "evals")] += 1
        if not self._death_now or trig == "timer":
            # "triggered" = touched by an ordinary event or a timer (a death touches everything)
            self.cid_acc[(coh, cid, "ours_event", "triggered")] += 1
        if trig == "timer":
            acc[(m, coh, "ours_event", "timer_evals")] += 1
        elif s == "text":
            acc[(m, coh, "ours_event", "llm_cached")] += 1
            for S in B_STRATS:
                self.txt_dirty[S][pid].add(cid)
        if old is not None and old.status != new.status:
            acc[(m, coh, "ours_event", "changed")] += 1
            d = self.chg["B1"][pid]
            if cid not in d:
                d[cid] = (t, old.status)

    def _hook_b(self, pid, cid, t, trig, old, new):
        if trig == "init":
            return
        s = self.cstat[cid]
        coh = self.coh[pid]
        m = self._m(t)
        acc = self.acc
        acc[(m, coh, "ours_burst", "evals_" + s)] += 1
        self.cid_acc[(coh, cid, "ours_burst", "evals")] += 1
        if trig == "timer":
            acc[(m, coh, "ours_burst", "timer_evals")] += 1
        elif s == "text":
            acc[(m, coh, "ours_burst", "llm_cached")] += 1
        if old is not None and old.status != new.status:
            acc[(m, coh, "ours_burst", "changed")] += 1
            for S in ("B2", "B3"):
                d = self.chg[S][pid]
                if cid not in d:
                    d[cid] = (t, old.status)
            self._step[(pid, self.crit[cid].nct_id, t)].append(cid)

    # ------------------------------------------------- status-change output

    def _count_e(self, changes) -> None:
        for c in changes:
            if c.old_status is not None and c.old_status != c.new_status:
                self.acc[(self._m(c.ts), self.coh[c.patient_id], "ours_event", "status_changes")] += 1

    def _rows_b(self, changes, label: str | None = None, burst: list[dict] | None = None) -> None:
        rec = self.cfg.record_status_changes
        for c in changes:
            pid, nct, t = c.patient_id, c.nct_id, c.ts
            coh = self.coh[pid]
            m = self._m(t)
            if c.old_status != c.new_status:
                if c.old_status is not None:
                    self.acc[(m, coh, "ours_burst", "status_changes")] += 1
                    self.sdelta[(m, coh, c.old_status)] -= 1
                self.sdelta[(m, coh, c.new_status)] += 1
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
            self.rows.append((pid, coh, nct, t, c.old_status, c.new_status, c.old_blocking, c.new_blocking,
                              trig, "|".join(cids), ev_id, ev_kind, ev_code))
        self._step.clear()

    # ------------------------------------------------------ B samples

    def _sample(self, S: str, pid: str, t: int, eng: IncrementalEngine, m: int) -> None:
        coh = self.coh[pid]
        acc = self.acc
        r, x, u = self.tcount[pid]
        if r:
            acc[(m, coh, S, "evals_rule")] += r
        if x:
            acc[(m, coh, S, "evals_text")] += x
        if u:
            acc[(m, coh, S, "evals_unobservable")] += u
        d = self.txt_dirty[S].pop(pid, None)
        if d:
            acc[(m, coh, S, "llm_cached")] += len(d)
            for cid in d:
                self.cid_acc[(coh, cid, S, "llm_cached")] += 1
        ch = self.chg[S].pop(pid, None)
        if ch:
            res = eng.results[pid]
            for cid, (tc, seen) in ch.items():
                if res[cid].status != seen:
                    acc[(m, coh, S, "changed")] += 1
                    self._delay(S, coh, t - tc)
                else:
                    acc[(m, coh, S, "masked_changes")] += 1

    # --------------------------------------------------------- tracking

    def _admit(self, pid: str, nct: str, t: int, initial: bool) -> None:
        self.eng_e.track(pid, nct)
        self._rows_b(self.eng_b.track(pid, nct), "initial_load" if initial else "admission")
        r, x, u = self.trial_n[nct]
        tc = self.tcount[pid]
        tc[0] += r
        tc[1] += x
        tc[2] += u
        self.pair_start[(pid, nct)] = (self.n_ev[pid], self.n_bu[pid], self.n_days[pid])
        self.acc[(self._m(t), self.coh[pid], "common", "initial_pairs" if initial else "admitted_pairs")] += 1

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
        self.phase = "initial"
        for pid in self.pids:
            self.eng_e.add_patient(st_e[pid], as_of=self.w0)
            self.eng_b.add_patient(st_b[pid], as_of=self.w0)
            self.tcount[pid] = [0, 0, 0]
            admit, timers = self.gate.initial(st_b[pid], self.w0)
            for nct in admit:
                self._admit(pid, nct, self.w0, True)
            for w, nct in timers:
                heapq.heappush(self.gate_heap, (w, pid, nct))
        self.phase = "replay"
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
            if best is None:
                return
            t, kind = best
            self.advance(t)
            if kind == 0:
                self.close_day(t)
            elif kind == 1:
                self.checkpoint(t)
                self.ck_i += 1
            else:
                while self.gate_heap and self.gate_heap[0][0] == t:
                    _, pid, nct = heapq.heappop(self.gate_heap)
                    st = self.eng_b.states[pid]
                    if nct not in self.eng_b.tracked[pid] and self.gate.admits(st, nct, t):
                        self._admit(pid, nct, t, False)

    def advance(self, t: int) -> None:
        self._count_e(self.eng_e.advance_time(t))
        self._rows_b(self.eng_b.advance_time(t))

    def close_day(self, mid: int) -> None:
        m = self._m(mid - 1)
        for pid in sorted(self.active):
            self._sample("B3", pid, mid, self.eng_b, m)
            self.n_days[pid] += 1
        self.active.clear()
        self.cur_day = None

    def burst(self, ts: int, pid: str, evs: list[dict]) -> None:
        if pid not in self.records:
            return
        if self.cur_day is None:
            self.cur_day = ts // DAY
        eng_e = self.eng_e
        ctr = eng_e.counters
        coh = self.coh[pid]
        m = self._m(ts)
        acc = self.acc
        by_trig = ctr.evaluations_by_trigger
        applied = []
        stale_b3 = (ts // DAY + 1) * DAY - ts
        for e in evs:
            before = by_trig["event"]
            n_applied, n_dead = ctr.events_applied, ctr.events_after_death
            self._death_now = e["kind"] == "death"
            self._count_e(eng_e.process(e))  # the engine ignores (and counts) events after death
            self._death_now = False
            if ctr.events_applied == n_applied:
                if ctr.events_after_death != n_dead:
                    acc[(m, coh, "common", "events_after_death")] += 1
                else:
                    acc[(m, coh, "common", "duplicate_events")] += 1
                continue
            touched = by_trig["event"] - before
            applied.append(e)
            self.n_ev[pid] += 1
            acc[(m, coh, "common", "events")] += 1
            self._trigger_stats(e, coh, touched, bool(eng_e.tracked[pid]))
            self._sample("B1", pid, ts, eng_e, m)
            self._delay("B3_event", coh, stale_b3)
        self._rows_b(self.eng_b.process_burst(evs), burst=applied)
        if not applied:
            return
        self.n_bu[pid] += 1
        acc[(m, coh, "common", "bursts")] += 1
        self._sample("B2", pid, ts, self.eng_b, m)
        self.active.add(pid)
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
        t0 = time.perf_counter()
        pids = self.ck_pids
        rec: dict[str, Any] = {"t": t, "patients": len(pids), "compared": Counter(), "mismatches": Counter(),
                               "trials_compared": 0, "trial_mismatches": 0, "event_vs_burst_mismatches": 0}
        if pids:
            full = self.eng_b.full_recompute(as_of=t, patients=pids)
            snap = self.eng_b.snapshot(pids)
            for (pid, cid) in full.criteria:
                rec["compared"][crit_category(self.crit[cid])] += 1
            rec["trials_compared"] = len(full.trials)
            for kind, key, _mine, _theirs in snap.diff(full):
                if kind == "criterion":
                    rec["mismatches"][crit_category(self.crit[key[1]])] += 1
                else:
                    rec["trial_mismatches"] += 1
            rec["event_vs_burst_mismatches"] = len(self.eng_e.snapshot(pids).diff(snap))
        rec["compared"] = dict(rec["compared"])
        rec["mismatches"] = dict(rec["mismatches"])
        self.consistency.append(rec)
        self.timing["consistency_s"] = self.timing.get("consistency_s", 0.0) + time.perf_counter() - t0

    # ------------------------------------------------------------ result

    def finish(self) -> dict:
        end_m = self._m(self.end_time - 1)
        # changes a baseline never got to see before the end of the replay
        for S, eng in (("B1", self.eng_e), ("B2", self.eng_b), ("B3", self.eng_b)):
            for pid, ch in self.chg[S].items():
                res = eng.results[pid]
                for cid, (tc, seen) in ch.items():
                    if res[cid].status != seen:
                        self.acc[(end_m, self.coh[pid], S, "never_visible")] += 1
        # exposure of each tracked pair to baseline samples (for per-criterion baseline counts)
        expo: Counter = Counter()
        for (pid, nct), (e0, b0, d0) in self.pair_start.items():
            coh = self.coh[pid]
            expo[(coh, nct, "B1")] += self.n_ev[pid] - e0
            expo[(coh, nct, "B2")] += self.n_bu[pid] - b0
            expo[(coh, nct, "B3")] += self.n_days[pid] - d0
        # final picture of the tracked pairs
        final: Counter = Counter()
        for pid, d in self.eng_b.trial_statuses.items():
            coh = self.coh[pid]
            res = self.eng_b.results[pid]
            for nct, ts in d.items():
                final[(coh, "status", ts.status)] += 1
                final[("trial", nct, ts.status)] += 1
                if ts.deceased:
                    final[(coh, "deceased", ts.status)] += 1
                if ts.blocking == 1:
                    final[(coh, "one_away", ts.status)] += 1
                if (pid, nct) in self.ever_eligible:
                    final[(coh, "ever_eligible", "pairs")] += 1
                if ts.status == "possible":
                    cats = set()
                    for cid in self.trial_cids[nct]:
                        crit = self.crit[cid]
                        if criterion_outcome(crit, res[cid].status) == PENDING:
                            cats.add("unk_polarity" if crit.polarity == "unknown" else
                                     ("rule_unknown" if crit.status == "rule" else crit.status))
                    for c in cats:
                        final[(coh, "possible_pending_has", c)] += 1
                    only = "only_text_unobs" if cats <= {"text", "unobservable", "unk_polarity"} else "has_rule_unknown"
                    final[(coh, "possible_kind", only)] += 1
        tracked_patients = Counter(self.coh[p] for p, t in self.eng_b.tracked.items() if t)
        patients = Counter(self.coh.values())
        self.timing["peak_memory_mb"] = peak_memory_mb()
        path = None
        if self.cfg.record_status_changes and self.cfg.out_dir:
            path = write_rows(self.rows, Path(self.cfg.out_dir) / "_parts" / f"status_changes-{self.part_id:04d}.parquet")
        return {
            "part_id": self.part_id,
            "acc": self.acc, "cid_acc": self.cid_acc, "dly": self.dly, "dly_max": self.dly_max,
            "kstats": self.kstats, "kind_stats": self.kind_stats, "sdelta": self.sdelta,
            "expo": expo, "final": final, "consistency": self.consistency,
            "patients": patients, "tracked_patients": tracked_patients,
            "history_events": self.history_events, "history_after_death": self.history_after_death,
            "engine_e": self.eng_e.counters.to_dict(), "engine_b": self.eng_b.counters.to_dict(),
            "pending_timers": self.eng_b.pending_timers,
            "timing": self.timing, "status_changes_path": str(path) if path else None,
            "status_changes_rows": len(self.rows),
        }

    def run(self) -> dict:
        t0 = time.perf_counter()
        self.load_history()
        self.initial_load()
        self.replay()
        out = self.finish()
        out["timing"]["total_s"] = time.perf_counter() - t0
        return out


ROW_COLUMNS = ("patient_id", "cohort", "nct_id", "ts", "from_status", "to_status", "from_blocking",
               "to_blocking", "trigger", "criteria", "event_id", "event_kind", "event_code")


def write_rows(rows: list[tuple], path: Path) -> Path:
    import pyarrow as pa
    import pyarrow.parquet as pq

    path.parent.mkdir(parents=True, exist_ok=True)
    cols = list(zip(*rows)) if rows else [[] for _ in ROW_COLUMNS]
    types = [pa.string(), pa.string(), pa.string(), pa.int64(), pa.string(), pa.string(), pa.int32(),
             pa.int32(), pa.string(), pa.string(), pa.string(), pa.string(), pa.string()]
    t = pa.table({n: pa.array(list(c), type=ty) for n, c, ty in zip(ROW_COLUMNS, cols, types)})
    pq.write_table(t, str(path))
    return path
