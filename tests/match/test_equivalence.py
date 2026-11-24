"""Randomised equivalence: incremental engine == full recompute (experiment 2 in miniature).

Random rule sets (time-sensitive atoms included, text criteria with declared
dependencies) and random event streams (same-time bursts, duplicates, late
events, unmatched stops, deaths) are fed to the IncrementalEngine. Every N
events the engine's stored statuses are compared with a from-scratch
``full_recompute`` at the current clock; they must agree exactly. The
RecheckAllEngine must agree too.

With timers switched off the same check must FAIL for time-sensitive rules
(and still pass when no rule is time-sensitive): this is the timer ablation
reported in the paper.
"""

from __future__ import annotations

import random

import pytest

from ctm.match import MET, NOT_MET, UNKNOWN, IncrementalEngine, RecheckAllEngine
from ctm.rules import parse_criteria
from ctm.state import DAY, to_epoch, to_iso

START = to_epoch("2020-01-01T00:00:00Z")
COND = [f"SNOMED:{c}" for c in (101, 102, 103, 104)]
MED = [f"RXNORM:{c}" for c in (201, 202, 203)]
LAB = [f"LOINC:{c}" for c in ("301-1", "302-2", "303-3")]
PROC = [f"SNOMED:{c}" for c in (401, 402)]
ENC = ["SNOMED:501"]


# ---------------------------------------------------------------- random rules

def rand_atom(rnd: random.Random, time_sensitive: bool) -> dict:
    kinds = ["sex", "condition", "medication", "procedure", "encounter", "lab"] + (["age"] * 2 if time_sensitive else [])
    k = rnd.choice(kinds)
    codes = lambda pool: rnd.sample(pool, rnd.randint(1, min(2, len(pool))))
    lb = lambda: rnd.choice([7, 30, 90, 180]) if time_sensitive and rnd.random() < 0.6 else None
    if k == "sex":
        return {"type": "sex", "value": rnd.choice("MF")}
    if k == "age":
        lo = rnd.randint(18, 70)
        return rnd.choice([{"type": "age", "min": lo}, {"type": "age", "max": lo},
                           {"type": "age", "min": lo, "max": lo + rnd.randint(0, 10)}])
    if k == "condition":
        a = {"type": "condition", "concept": "c", "codes": codes(COND)}
        w = lb()
        if w:
            a.update(state=rnd.choice(["ever", "onset"]), lookback_days=w)
            if a["state"] == "onset" and rnd.random() < 0.3:
                a["min_count"] = 2  # v1.1
        elif time_sensitive and rnd.random() < 0.3:
            a["min_duration_days"] = rnd.choice([10, 60])
        else:
            a["state"] = rnd.choice(["active", "ever"])
            if time_sensitive and rnd.random() < 0.2:
                a["first_before_days"] = rnd.choice([10, 60])  # v1.1
        if rnd.random() < 0.1:
            a["if_missing"] = "unknown"  # v1.1
        return a
    if k == "medication":
        a = {"type": "medication", "concept": "m", "codes": codes(MED)}
        w = lb()
        if w:
            a.update(state=rnd.choice(["ever", "started"]), lookback_days=w)
        elif time_sensitive and rnd.random() < 0.3:
            a["min_duration_days"] = rnd.choice([10, 60])
        else:
            a["state"] = rnd.choice(["current", "ever"])
        return a
    if k in ("procedure", "encounter"):
        a = {"type": k, "concept": "p", "codes": codes(PROC if k == "procedure" else ENC)}
        w = lb()
        if w:
            a["lookback_days"] = w
        if rnd.random() < 0.3:
            a["min_count"] = rnd.choice([2, 3])  # v1.1
        if time_sensitive and rnd.random() < 0.2:
            a["first_before_days"] = rnd.choice([10, 60])  # v1.1
        if rnd.random() < 0.1:
            a["if_missing"] = "unknown"
        return a
    a = {"type": "lab", "concept": "l", "codes": codes(LAB)}
    w = lb()
    if w:
        a["lookback_days"] = w
    mode = rnd.random()
    if mode < 0.15:
        return a  # has a result
    if mode < 0.25:
        a["text_in"] = ["pos"]
        a["select"] = rnd.choice(["latest", "any"])
        return a
    a["select"] = rnd.choice(["latest", "any", "min", "max"])
    lo = rnd.choice([None, 3.0, 5.0])
    hi = rnd.choice([None, 6.0, 8.0]) if lo is not None else rnd.choice([6.0, 8.0])
    if lo is not None:
        a["min"] = lo
        if rnd.random() < 0.3:
            a["min_exclusive"] = True  # v1.1
    if hi is not None:
        a["max"] = hi
        if rnd.random() < 0.3:
            a["max_exclusive"] = True
    a["unit"] = "u"
    if a["select"] == "any" and rnd.random() < 0.3:
        a["min_count"] = 2
    if rnd.random() < 0.15:
        a["if_missing"] = rnd.choice(["not_met", "unknown"])
    return a


def rand_expr(rnd, ts, depth=0):
    if depth < 2 and rnd.random() < 0.35:
        op = rnd.choice(["and", "or", "not"])
        if op == "not":
            return {"type": "not", "item": rand_expr(rnd, ts, depth + 1)}
        items = [rand_expr(rnd, ts, depth + 1) for _ in range(rnd.randint(2, 3))]
        # v1.1: opaque parts (never first, so every expression keeps a checkable atom)
        items = [items[0]] + [{"type": "opaque", "concept": "unchecked part", "why": rnd.choice(["data", "human", "text"])} if rnd.random() < 0.15 else x for x in items[1:]]
        return {"type": op, "items": items}
    return rand_atom(rnd, ts)


def rand_rules(rnd, n_trials=12, time_sensitive=True):
    recs = []
    for t in range(n_trials):
        nct = f"NCT{t + 1:08d}"
        counts = {"inc": 0, "exc": 0, "unk": 0}
        for _ in range(rnd.randint(2, 5)):
            tag = rnd.choices(["inc", "exc", "unk"], weights=[6, 4, 1])[0]
            counts[tag] += 1
            cid = f"{nct}:{tag}:{counts[tag]}"
            r = rnd.random()
            if r < 0.08:
                recs.append({"criterion_id": cid, "text": "free text", "status": "text",
                             "text_depends_on": ["cond:*"]})
            elif r < 0.12:
                recs.append({"criterion_id": cid, "text": "free text", "status": "text"})  # "*"
            elif r < 0.14:
                recs.append({"criterion_id": cid, "text": "ECOG", "status": "unobservable"})
            elif r < 0.15:
                recs.append({"criterion_id": cid, "text": "willing", "status": "human"})
            elif r < 0.17:
                recs.append({"criterion_id": cid, "text": "site", "status": "not_patient"})
            else:
                recs.append({"criterion_id": cid, "text": "rule", "status": "rule",
                             "expr": rand_expr(rnd, time_sensitive)})
    return parse_criteria(recs)


def judge(criterion, state, as_of):
    """Deterministic stand-in for an LLM, consistent with the declared dependencies."""
    if criterion.depends_on == ("cond:*",):
        n = sum(1 for k, b in state.bounds.items() if k.startswith("cond:") and b[0][0] <= as_of)
        return MET if n >= 2 else NOT_MET if n == 1 else UNKNOWN
    n = sum(1 for k in (*state.obs, *state.points, *state.bounds))
    return MET if n % 2 else NOT_MET


# ---------------------------------------------------------------- random events

def rand_patients(rnd, n):
    out = []
    for i in range(n):
        out.append({"patient_id": f"p{i:03d}",
                    "birth_date": f"{rnd.randint(1945, 2005)}-{rnd.randint(1, 12):02d}-{rnd.choice([1, 15, 28, 29]):02d}"
                    if rnd.random() > 0.05 else None,
                    "sex": rnd.choice(["M", "F", "F", None if rnd.random() < 0.1 else "M"]),
                    "death_date": None, "race": "x", "ethnicity": "y", "cohort": "base"})
    # 29th of February only where it exists
    for p in out:
        if p["birth_date"] and p["birth_date"].endswith("-02-29"):
            y = int(p["birth_date"][:4])
            if not (y % 4 == 0 and (y % 100 != 0 or y % 400 == 0)):
                p["birth_date"] = p["birth_date"][:8] + "28"
    return out


def rand_stream(rnd, patients, n_events):
    t = START
    sent: list[dict] = []
    out: list[dict] = []
    dead: set[str] = set()
    for i in range(n_events):
        if sent and rnd.random() < 0.04:  # duplicate delivery
            out.append(dict(rnd.choice(sent)))
            continue
        step = rnd.choice([0, 0, 0, 60, 3600, DAY, DAY, 3 * DAY, 7 * DAY, 20 * DAY])
        t += step
        ts = t - rnd.randint(1, 5 * DAY) if rnd.random() < 0.05 else t  # late event
        pid = rnd.choice(patients)["patient_id"]
        kind = rnd.choices(
            ["condition_onset", "condition_resolved", "medication_start", "medication_stop",
             "observation", "procedure", "encounter", "death"],
            weights=[10, 5, 8, 6, 30, 6, 6, 0.3])[0]
        if kind == "death":
            if pid in dead:
                continue
            dead.add(pid)
        pool = {"condition_onset": COND, "condition_resolved": COND, "medication_start": MED,
                "medication_stop": MED, "observation": LAB, "procedure": PROC, "encounter": ENC}.get(kind)
        system, code = (rnd.choice(pool).split(":") if pool else (None, None))
        e = {"event_id": f"ev{i:06d}", "patient_id": pid, "ts": to_iso(ts), "kind": kind,
             "system": system, "code": code, "display": f"{system}:{code}", "value_num": None,
             "value_text": None, "unit": None, "encounter_id": None, "phase": "replay"}
        if kind == "observation":
            r = rnd.random()
            if r < 0.75:
                e["value_num"] = round(rnd.uniform(1, 10), 1)
                e["unit"] = "u" if rnd.random() < 0.9 else "w"
            elif r < 0.95:
                e["value_text"] = rnd.choice(["pos", "neg"])
        sent.append(e)
        out.append(e)
    return out


def run_and_compare(engine, patients, stream, rnd, every=100, tail_years=4):
    """Feed the stream; compare with full_recompute every `every` events. Returns mismatch list."""
    mismatches = []
    for p in patients:
        engine.add_patient(p, as_of=START)
    i = 0
    checks = 0
    while i < len(stream):
        n = rnd.choice([1, 1, 1, 2, 5])
        batch = stream[i:i + n]
        if n == 1:
            engine.process(batch[0])
        else:
            engine.process_batch(batch)
        before = i
        i += n
        if i // every != before // every:
            checks += 1
            mismatches += engine.full_recompute().diff(engine.snapshot())
    # then let time run with no events: first timer by timer, checking one second before
    # each timer (nothing may have changed yet) and at it (the change must have happened)
    for _ in range(40):
        nt = engine.next_timer_at
        if nt is None:
            break
        if nt - 1 > engine.clock:
            engine.advance_time(nt - 1)
            checks += 1
            mismatches += engine.full_recompute().diff(engine.snapshot())
        engine.advance_time(nt)
        checks += 1
        mismatches += engine.full_recompute().diff(engine.snapshot())
    # then in big steps
    for _ in range(tail_years * 4):
        engine.advance_time(engine.clock + 91 * DAY)
        checks += 1
        mismatches += engine.full_recompute().diff(engine.snapshot())
    return mismatches, checks


def scenario(seed, n_events=3000, n_patients=25, time_sensitive=True):
    rnd = random.Random(seed)
    crits = rand_rules(rnd, time_sensitive=time_sensitive)
    patients = rand_patients(rnd, n_patients)
    stream = rand_stream(rnd, patients, n_events)
    return crits, patients, stream


# ---------------------------------------------------------------- tests

@pytest.mark.parametrize("seed", [1, 2, 3])
def test_incremental_matches_full_recompute(seed):
    crits, patients, stream = scenario(seed)
    assert sum(c.time_sensitive for c in crits) >= 10
    eng = IncrementalEngine(crits, judge=judge)
    mismatches, checks = run_and_compare(eng, patients, stream, random.Random(seed))
    assert checks >= 30
    assert mismatches == []
    c = eng.counters
    assert c.timers_fired > 50, c.to_dict()
    assert c.duplicate_events > 50 and c.evaluations_changed > 100
    assert c.judge_calls > 0


@pytest.mark.parametrize("seed", [4])
def test_recheck_all_matches_incremental(seed):
    crits, patients, stream = scenario(seed, n_events=1500)
    inc = IncrementalEngine(crits, judge=judge)
    rca = RecheckAllEngine(crits, judge=judge)
    m1, _ = run_and_compare(inc, patients, stream, random.Random(seed))
    m2, _ = run_and_compare(rca, patients, stream, random.Random(seed))
    assert m1 == [] and m2 == []
    assert inc.snapshot() == rca.snapshot()
    assert inc.counters.criterion_evaluations * 2 < rca.counters.criterion_evaluations
    assert inc.counters.judge_calls <= rca.counters.judge_calls  # equal when every text criterion depends on "*"


@pytest.mark.parametrize("seed", [1, 2])
def test_without_timers_time_sensitive_rules_diverge(seed):
    crits, patients, stream = scenario(seed)
    eng = IncrementalEngine(crits, judge=judge, use_timers=False)
    mismatches, _ = run_and_compare(eng, patients, stream, random.Random(seed))
    assert mismatches, "turning timers off should make time-sensitive results go stale"
    ts_ids = {c.criterion_id for c in crits if c.time_sensitive}
    crit_mism = [m for m in mismatches if m[0] == "criterion"]
    assert crit_mism and all(m[1][1] in ts_ids for m in crit_mism)
    trial_mism = {m[1][1] for m in mismatches if m[0] == "trial"}
    ts_trials = {c.nct_id for c in crits if c.time_sensitive}
    assert trial_mism <= ts_trials


def test_without_timers_still_exact_when_nothing_is_time_sensitive():
    crits, patients, stream = scenario(9, time_sensitive=False)
    assert not any(c.time_sensitive for c in crits)
    eng = IncrementalEngine(crits, judge=judge, use_timers=False)
    mismatches, _ = run_and_compare(eng, patients, stream, random.Random(9))
    assert mismatches == []


# ---------------------------------------------------------------- text cascade (lazy_text)

def hash_judge(criterion, state, as_of):
    """Deterministic fake LLM: met / not_met / unknown from a hash of the facts the criterion
    declares it depends on (so the answer changes only when a dependency changes)."""
    from hashlib import sha1

    from ctm.rules import key_matches

    pats = criterion.depends_on
    facts = []
    for store in (state.bounds, state.obs, state.points):
        for k in sorted(store):
            if any(key_matches(p, k) for p in pats):
                facts.append((k, tuple(store[k])))
    h = sha1(repr((criterion.criterion_id, facts)).encode()).digest()[0] % 3
    return (MET, NOT_MET, UNKNOWN)[h]


TEXT_DEPS = [["cond:*"], ["*"], ["lab:LOINC:*"], ["med:*", "proc:*"],
             ["lab:LOINC:301-1", "med:RXNORM:201"], ["cond:SNOMED:101", "enc:SNOMED:501"]]


def text_heavy_rules(rnd):
    """Random rules plus 1-3 extra text criteria per trial (so the cascade has work to do)."""
    from ctm.rules import criterion_to_dict

    crits = rand_rules(rnd)
    recs = [criterion_to_dict(c, include_derived=False) for c in crits]
    for nct in sorted({c.nct_id for c in crits}):
        for i in range(rnd.randint(1, 3)):
            tag = rnd.choice(["inc", "exc"])
            recs.append({"criterion_id": f"{nct}:{tag}:{50 + i}", "text": "free text", "status": "text",
                         "text_depends_on": rnd.choice(TEXT_DEPS)})
    return parse_criteria(recs)


def _statuses(snap):
    return {k: v[0] for k, v in snap.trials.items()}


@pytest.mark.parametrize("seed", [11, 12, 13])
def test_lazy_text_gives_the_same_trial_statuses(seed):
    """Cascade correctness: trial statuses equal the non-lazy engine's after every batch and
    full_recompute's at checkpoints; criterion results differ only for stale text criteria,
    and stale criteria exist only in pairs that are ineligible. Timers and bursts on."""
    rnd = random.Random(seed)
    crits = text_heavy_rules(rnd)
    patients = rand_patients(rnd, 25)
    stream = rand_stream(rnd, patients, 3000)
    lazy = IncrementalEngine(crits, judge=hash_judge, lazy_text=True)
    eager = IncrementalEngine(crits, judge=hash_judge)
    for p in patients:
        lazy.add_patient(p, as_of=START)
        eager.add_patient(p, as_of=START)
    batches = random.Random(seed)
    i = checks = 0

    def check(full_too: bool):
        nonlocal checks
        ls, es = lazy.snapshot(), eager.snapshot()
        assert _statuses(ls) == _statuses(es)
        for (pid, cid), s in ls.criteria.items():
            if cid in lazy._stale.get(pid, ()):
                nct = cid.split(":")[0]
                assert lazy.trial_status(pid, nct).status == "ineligible", (pid, cid)
            else:
                assert s == es.criteria[(pid, cid)], (pid, cid)
        if full_too:
            checks += 1
            assert _statuses(lazy.full_recompute()) == _statuses(ls)

    while i < len(stream):
        n = batches.choice([1, 1, 2, 5, 8])
        batch = stream[i:i + n]
        ch_l = lazy.process_batch(batch)
        ch_e = eager.process_batch(batch)
        # the same status transitions are reported (blocking counts may differ for ruled-out pairs)
        assert [(c.patient_id, c.nct_id, c.ts, c.new_status) for c in ch_l if c.old_status != c.new_status] == \
               [(c.patient_id, c.nct_id, c.ts, c.new_status) for c in ch_e if c.old_status != c.new_status]
        before, i = i, i + n
        check(full_too=i // 100 != before // 100)
    for _ in range(30):  # timer by timer
        nt = eager.next_timer_at
        if nt is None:
            break
        lazy.advance_time(nt)
        eager.advance_time(nt)
        check(full_too=True)
    assert checks >= 30
    cl, ce = lazy.counters, eager.counters
    assert cl.text_touches == ce.text_touches == ce.judge_calls
    assert cl.judge_calls < ce.judge_calls and cl.judge_calls_avoided > 0
    assert cl.judge_calls_avoided == cl.text_touches - cl.judge_calls
    assert cl.stale_marks > 0 and cl.deferred_judge_calls > 0
    # rule evaluations are identical; only text judging is saved
    assert cl.evaluations_by_status["rule"] == ce.evaluations_by_status["rule"]


def test_lazy_text_recheck_all_engine_too():
    rnd = random.Random(21)
    crits = text_heavy_rules(rnd)
    patients = rand_patients(rnd, 15)
    stream = rand_stream(rnd, patients, 1200)
    lazy = RecheckAllEngine(crits, judge=hash_judge, lazy_text=True, untrack_at_death=False)
    eager = RecheckAllEngine(crits, judge=hash_judge)
    for e in (lazy, eager):
        for p in patients:
            e.add_patient(p, as_of=START)
        for k in range(0, len(stream), 7):
            e.process_batch(stream[k:k + 7])
    assert _statuses(lazy.snapshot()) == _statuses(eager.snapshot()) == _statuses(eager.full_recompute())
    assert lazy.counters.judge_calls < eager.counters.judge_calls


def test_untrack_at_death_equivalence_on_living_pairs():
    """Dropping dead patients' pairs changes nothing for the living, with either death option."""
    rnd = random.Random(31)
    crits = text_heavy_rules(rnd)
    patients = rand_patients(rnd, 20)
    stream = rand_stream(rnd, patients, 2500)
    ref = IncrementalEngine(crits, judge=hash_judge)
    drop = IncrementalEngine(crits, judge=hash_judge, lazy_text=True, untrack_at_death=True,
                             ignore_after_death=True)
    for e in (ref, drop):
        for p in patients:
            e.add_patient(p, as_of=START)
        for k in range(0, len(stream), 5):
            e.process_batch(stream[k:k + 5])
    dead = {pid for pid, st in ref.states.items() if st.death_ts is not None}
    assert dead and drop.counters.pairs_dropped_at_death > 0
    living = lambda snap: {k: v for k, v in _statuses(snap).items() if k[0] not in dead}
    assert living(drop.snapshot()) == living(ref.snapshot())
    assert all(not drop.tracked[pid] for pid in dead)
    assert _statuses(drop.full_recompute()) == _statuses(drop.snapshot())
