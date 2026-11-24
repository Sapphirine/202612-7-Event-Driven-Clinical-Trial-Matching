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
    kinds = ["sex", "condition", "medication", "procedure", "lab"] + (["age"] * 2 if time_sensitive else [])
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
        elif time_sensitive and rnd.random() < 0.3:
            a["min_duration_days"] = rnd.choice([10, 60])
        else:
            a["state"] = rnd.choice(["active", "ever"])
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
    if k == "procedure":
        a = {"type": "procedure", "concept": "p", "codes": codes(PROC)}
        w = lb()
        if w:
            a["lookback_days"] = w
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
    if hi is not None:
        a["max"] = hi
    a["unit"] = "u"
    return a


def rand_expr(rnd, ts, depth=0):
    if depth < 2 and rnd.random() < 0.35:
        op = rnd.choice(["and", "or", "not"])
        if op == "not":
            return {"type": "not", "item": rand_expr(rnd, ts, depth + 1)}
        return {"type": op, "items": [rand_expr(rnd, ts, depth + 1) for _ in range(rnd.randint(2, 3))]}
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
            elif r < 0.15:
                recs.append({"criterion_id": cid, "text": "ECOG", "status": "unobservable"})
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
    assert inc.counters.judge_calls < rca.counters.judge_calls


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
