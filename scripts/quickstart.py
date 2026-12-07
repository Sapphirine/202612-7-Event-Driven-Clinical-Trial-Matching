"""Five-minute tour: the real matching engine on hand-written rules and synthetic patients.

No Docker, no data files, no API key. Runs in a few seconds:

    python scripts/quickstart.py                      # 20 patients, seed 7
    python scripts/quickstart.py --patients 50 --seed 3
    python scripts/quickstart.py --json               # machine-readable summary

What it does:
- loads the hand-written rules and trials of the test fixtures (tests/replay/fixtures/);
- generates small synthetic patients in code (visits with labs, diagnoses, drugs; a few deaths) over two
  simulated years, with a fixed seed;
- streams their events, one visit at a time, through ``ctm.match.IncrementalEngine`` (dependency index,
  timers, asynchronous judging of free-text criteria) and answers every model question with the
  deterministic stub judge (``ctm.match.judging.stub_answer``; no model is called);
- runs the same stream through ``ctm.match.RecheckAllEngine`` (re-checks every tracked criterion of the
  patient on every event) to show the work the dependency index saves, and checks that both engines
  and a full recomputation agree on every pair.

A pair is shown as "Ruled out" or "Candidate (n)", a candidate with n items left to confirm.
Exit status: 0 on success, 1 on error (or a Python older than 3.12), 2 if the engines disagree.

Standard library only: it runs with any Python >= 3.12 straight after cloning, before any install.
"""

import sys

# Checked before anything else. This file avoids syntax newer than Python 3.6 so that an older
# interpreter reaches this line and prints one plain sentence instead of a traceback.
if sys.version_info < (3, 12):
    sys.exit("quickstart needs Python 3.12 or newer; this is Python %d.%d. Install Python 3.12 or 3.13 "
             "(python.org) and run it with that interpreter (on Windows: py -3.13 scripts/quickstart.py)."
             % sys.version_info[:2])

import argparse  # noqa: E402
import json  # noqa: E402
import random  # noqa: E402
import time  # noqa: E402
from collections import Counter, defaultdict  # noqa: E402
from datetime import date  # noqa: E402
from itertools import groupby  # noqa: E402
from pathlib import Path  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.match import INELIGIBLE, IncrementalEngine, RecheckAllEngine  # noqa: E402
from ctm.match.judging import stub_answer  # noqa: E402
from ctm.match.trial import FAIL, criterion_outcome  # noqa: E402
from ctm.replay.rulesets import load_criteria  # noqa: E402
from ctm.state import DAY, to_epoch, to_iso  # noqa: E402

FIXTURES = REPO / "tests" / "replay" / "fixtures"
RULES = FIXTURES / "handwritten_rules.jsonl"
TRIALS = FIXTURES / "handwritten_trials.json"
START, END = "2024-01-01", "2026-01-01"
ENGINE_OPTS = dict(lazy_text=True, untrack_at_death=True, async_judge=True)  # as in the replay and the stream

# disease -> (diagnosis code, drugs the patient may start, labs taken at visits: code, unit, low, high)
DISEASES = {
    "type 2 diabetes": ("44054006", ["860975", "106892"],
                        [("4548-4", "%", 5.8, 11.0), ("39156-5", "kg/m2", 22, 42)]),
    "hypertension": ("59621000", ["314076"], [("8480-6", "mm[Hg]", 115, 185)]),
    "chronic kidney disease": ("433144002", ["314076"],
                               [("33914-3", "mL/min/{1.73_m2}", 15, 75), ("14959-1", "mg/g", 5, 120),
                                ("6298-4", "mmol/L", 3.6, 6.0)]),
    "asthma": ("195967001", ["245314", "895996", "312617"], []),
    "COPD": ("185086009", ["312617"], [("19926-5", "%", 45, 80)]),
}
SMOKING = ["Never smoked tobacco (finding)", "Ex-smoker (finding)", "Smokes tobacco daily (finding)"]


def make_patients(n: int, seed: int) -> tuple[list[dict], list[dict]]:
    """``n`` synthetic patients and their events (contract-shaped dicts), deterministic for ``seed``."""
    rng = random.Random(seed)
    t0, t1 = to_epoch(START), to_epoch(END)
    patients, events = [], []
    for i in range(n):
        pid = f"p{i + 1:02d}"
        patients.append({"patient_id": pid, "birth_date": date(rng.randint(1945, 2005), rng.randint(1, 12),
                                                               rng.randint(1, 28)).isoformat(),
                         "death_date": None, "sex": rng.choice("FM"), "race": "white",
                         "ethnicity": "nonhispanic", "cohort": "base"})
        k = 0

        def ev(kind, ts, system=None, code=None, pid=pid, **kw):
            nonlocal k
            k += 1
            events.append({"event_id": f"{pid}-{k:04d}", "patient_id": pid, "ts": ts, "kind": kind,
                           "system": system, "code": code,
                           "display": f"{system}:{code}" if code else "Death",
                           "value_num": kw.get("value_num"), "value_text": kw.get("value_text"),
                           "unit": kw.get("unit"), "encounter_id": None})

        diseases = rng.sample(sorted(DISEASES), k=rng.randint(1, 2))
        onset = {d: t0 + rng.randint(0, 400) * DAY for d in diseases}
        death = t0 + rng.randint(300, 700) * DAY if rng.random() < 0.1 else None
        meds_on: set[str] = set()
        diagnosed: set[str] = set()
        smoker = rng.choice(SMOKING)
        t = t0 + rng.randint(0, 60) * DAY
        while t < t1 and (death is None or t < death):
            ev("encounter", t, "SNOMED", "185349003")
            if rng.random() < 0.3:
                ev("observation", t, "LOINC", "72166-2", value_text=smoker)
            for d in diseases:
                code, drugs, labs = DISEASES[d]
                if t < onset[d]:
                    continue
                if d not in diagnosed:
                    ev("condition_onset", t, "SNOMED", code)
                    diagnosed.add(d)
                for lab, unit, lo, hi in labs:
                    if rng.random() < 0.7:
                        ev("observation", t, "LOINC", lab, value_num=round(rng.uniform(lo, hi), 1), unit=unit)
                for drug in drugs:
                    if drug in meds_on and rng.random() < 0.2:
                        ev("medication_stop", t, "RXNORM", drug)
                        meds_on.discard(drug)
                    elif drug not in meds_on and rng.random() < 0.3:
                        ev("medication_start", t, "RXNORM", drug)
                        meds_on.add(drug)
                if d == "COPD" and rng.random() < 0.4:
                    ev("procedure", t, "SNOMED", "127783003")  # spirometry
            t += rng.randint(30, 120) * DAY
        if death is not None:
            ev("death", death)
    return patients, events


def label(status: str | None, blocking: int | None) -> str:
    if status is None:
        return "-"
    return "Ruled out" if status == INELIGIBLE else f"Candidate ({blocking})"


class Run:
    """One engine over the stream; stub answers are delivered right after each visit."""

    def __init__(self, engine_cls, criteria, record: bool = False):
        self.pending: dict[str, list[dict]] = defaultdict(list)
        self.flips: dict[tuple, list] = defaultdict(list)  # (pid, t, trigger) -> [(cid, old, new)]
        hook = self._on_evaluate if record else None
        self.eng = engine_cls(criteria, on_request=self._on_request, on_evaluate=hook, **ENGINE_OPTS)
        self.changes: list = []

    def _on_request(self, pid, crit, t, facts_hash, trigger) -> None:
        self.pending[pid].append({"patient_id": pid, "trial_id": crit.nct_id, "criterion_id": crit.criterion_id,
                                  "facts_hash": facts_hash})

    def _on_evaluate(self, pid, cid, t, trigger, old, new) -> None:
        if old is not None and old.status != new.status:
            self.flips[(pid, t, trigger)].append((cid, old.status, new.status))

    def _answer(self) -> None:
        while self.pending:
            pid = min(self.pending)
            reqs = self.pending.pop(pid)
            self.changes += self.eng.apply_answers(pid, [stub_answer(r) for r in reqs])

    def add(self, patient: dict, as_of: int) -> None:
        self.changes += self.eng.add_patient(patient, as_of=as_of)
        self._answer()

    def visit(self, burst: list[dict]) -> None:
        self.changes += self.eng.process_burst(burst)
        self._answer()

    def finish(self, to: int) -> None:
        self.changes += self.eng.advance_time(to)
        self._answer()


def cause(run: Run, ch, crits, deaths: dict[str, int]) -> tuple[str, str]:
    """(criterion text, decided by) for one status change."""
    by = {"timer": "timer", "answer": "model (stub)"}.get(ch.trigger, "rule")
    d = deaths.get(ch.patient_id)
    if ch.new_status == INELIGIBLE and d is not None and d <= ch.ts:
        return "death recorded", "rule"
    flips = [f for f in run.flips.get((ch.patient_id, ch.ts, ch.trigger), ())
             if crits[f[0]].nct_id == ch.nct_id]
    if not flips:
        return "-", by
    if ch.new_status == INELIGIBLE:  # name the criterion that rules the pair out
        flips.sort(key=lambda f: criterion_outcome(crits[f[0]], f[2]) != FAIL)
    cid = flips[0][0]
    crit = crits[cid]
    if crit.status == "text" and ch.trigger != "answer":
        by = "awaits model"  # its facts changed: the old answer no longer counts
    kind = cid.split(":")[1] if cid.count(":") >= 2 else "?"
    return f"[{kind}] {crit.text}", by


def run(n_patients: int, seed: int) -> dict:
    t_start = time.perf_counter()
    criteria, _ = load_criteria(RULES)
    crits = {c.criterion_id: c for c in criteria}
    titles = {t["nct_id"]: t.get("brief_title") for t in json.loads(TRIALS.read_text(encoding="utf-8"))}
    patients, events = make_patients(n_patients, seed)
    deaths = {e["patient_id"]: e["ts"] for e in events if e["kind"] == "death"}
    bursts = [list(g) for _, g in groupby(sorted(events, key=lambda e: (e["ts"], e["patient_id"], e["event_id"])),
                                          key=lambda e: (e["ts"], e["patient_id"]))]
    inc, full = Run(IncrementalEngine, criteria, record=True), Run(RecheckAllEngine, criteria)
    t0 = to_epoch(START)
    for r in (inc, full):
        for p in patients:
            r.add(p, t0)
        for b in bursts:
            r.visit(b)
        r.finish(to_epoch(END))
    # the guarantee is on the status of every pair; with lazy_text the blocking count of a ruled-out pair may
    # count un-judged text criteria as pending, so blocking is not compared
    snap = inc.eng.snapshot().trials
    status = {k: v[0] for k, v in snap.items()}
    others = [full.eng.snapshot().trials, inc.eng.full_recompute().trials]
    mismatches = sum(len(set(status) ^ set(o)) + sum(status.get(k) != v[0] for k, v in o.items()) for o in others)

    rows = []
    for ch in inc.changes:
        old, new = label(ch.old_status, ch.old_blocking), label(ch.new_status, ch.new_blocking)
        if ch.old_status is None or ch.new_status is None or old == new:
            continue  # first evaluation of a pair, a pair dropped after death, or another reason to rule out
        why, by = cause(inc, ch, crits, deaths)
        rows.append({"time": to_iso(ch.ts)[:10], "patient": ch.patient_id, "trial": ch.nct_id, "from": old,
                     "to": new, "criterion": why, "decided_by": by})
    end = Counter("ruled_out" if s == INELIGIBLE else "candidate" for s, _ in snap.values())
    c_inc, c_full = inc.eng.counters, full.eng.counters
    used = Counter(c.status for c in criteria)
    return {
        "seed": seed,
        "rules": {"criteria": len(criteria), "trials": len(titles), "by_status": dict(sorted(used.items()))},
        "patients": len(patients),
        "deaths": len(deaths),
        "events": len(events),
        "visits": len(bursts),
        "window": [START, END],
        "pairs_tracked_at_start": n_patients * len(titles),
        "changes": rows,
        "totals": {
            "status_changes": len(rows),
            "decided_by": dict(sorted(Counter(r["decided_by"] for r in rows).items())),
            "candidates_at_end": end["candidate"],
            "one_item_left_at_end": sum(1 for s, b in snap.values() if s != INELIGIBLE and b == 1),
            "ruled_out_at_end": end["ruled_out"],
            "pairs_dropped_at_death": c_inc.pairs_dropped_at_death,
            "model_questions": c_inc.judge_requests,
            "stub_answers_applied": c_inc.answers_applied,
            "timers_fired": c_inc.timers_fired,
        },
        "work": {
            "criterion_evaluations_dependency_index": c_inc.criterion_evaluations,
            "criterion_evaluations_recheck_all": c_full.criterion_evaluations,
            "model_questions_dependency_index": c_inc.judge_requests,
            "model_questions_recheck_all": c_full.judge_requests,
        },
        "mismatches": mismatches,
        "elapsed_s": round(time.perf_counter() - t_start, 2),
    }


def render(res: dict, max_rows: int) -> str:
    r, tot, w = res["rules"], res["totals"], res["work"]
    st = r["by_status"]
    out = [
        f"Event-driven clinical trial matching: quickstart (seed {res['seed']})",
        f"Rules     {r['criteria']} criteria in {r['trials']} trials: {st.get('rule', 0)} rules, "
        f"{st.get('text', 0)} free text (model), {st.get('unobservable', 0)} not in the record, "
        f"{st.get('not_patient', 0)} not about the patient",
        f"Patients  {res['patients']} synthetic ({res['deaths']} die), "
        f"{res['pairs_tracked_at_start']} patient-trial pairs tracked",
        f"Events    {res['events']:,} in {res['visits']:,} visits, {res['window'][0]} to {res['window'][1]} "
        "(simulated time)",
        "",
        f"Status changes (first {min(max_rows, len(res['changes']))} of {len(res['changes'])}; "
        "Candidate (n) = Candidate with n items left to confirm)",
    ]
    hdr = ("date", "patient", "trial", "from", "", "to", "decided by", "criterion")
    table = [hdr] + [(c["time"], c["patient"], c["trial"], c["from"], "->", c["to"], c["decided_by"],
                      c["criterion"][:60]) for c in res["changes"][:max_rows]]
    widths = [max(len(row[i]) for row in table) for i in range(len(hdr) - 1)]
    for row in table:
        out.append("  " + "  ".join(v.ljust(widths[i]) for i, v in enumerate(row[:-1])) + "  " + row[-1])
    by = ", ".join(f"{k} {v}" for k, v in tot["decided_by"].items())
    a, b = w["criterion_evaluations_dependency_index"], w["criterion_evaluations_recheck_all"]
    out += [
        "",
        f"Totals    {tot['status_changes']} status changes ({by})",
        f"          at the end: {tot['candidates_at_end']} Candidate pairs ({tot['one_item_left_at_end']} with one "
        f"item left to confirm), {tot['ruled_out_at_end']} Ruled out, {tot['pairs_dropped_at_death']} dropped "
        "after death",
        f"          {tot['model_questions']} model questions, all answered by the stub judge (no API calls); "
        f"{tot['timers_fired']} timers fired",
        f"Work      criterion evaluations: {a:,} with the dependency index vs {b:,} re-checking all the patient's criteria "
        f"on every event ({b / max(a, 1):.1f}x)",
        f"          model questions: {w['model_questions_dependency_index']:,} vs "
        f"{w['model_questions_recheck_all']:,}",
        f"Check     {'same status for every pair' if not res['mismatches'] else str(res['mismatches']) + ' MISMATCHES'}"
        " (dependency index vs re-check all vs full recomputation)",
        f"Elapsed   {res['elapsed_s']:.2f} s",
    ]
    return "\n".join(out)


def next_steps() -> str:
    """The "Next" block printed after the summary: what to run after this tour (the same in every shell;
    demo_live.py re-runs itself with .venv's Python)."""
    rows = [
        ("python scripts/bootstrap.py", "set up .venv with the pinned packages, run the tests and this tour"),
        ("python scripts/demo_live.py preflight", "live demo checks: Docker, containers, data, memory"),
        ("python scripts/demo_live.py start", "live demo at http://127.0.0.1:8893/ (after preflight passes)"),
    ]
    w = max(len(c) for c, _ in rows)
    return "\n".join(["", "Next"] + [f"  {c.ljust(w)}  {what}" for c, what in rows]
                     + ["  Docs: README.md (Quick start), docs/README.md, scripts/README.md"])


def safe_output(stream=None) -> None:
    """Make ``stream`` (default stdout) replace characters its encoding cannot show instead of raising."""
    stream = sys.stdout if stream is None else stream
    try:
        stream.reconfigure(errors="replace")
    except (AttributeError, ValueError, OSError):  # not a text stream that supports it: leave it alone
        pass


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seed", type=int, default=7, help="random seed of the synthetic patients (default 7)")
    ap.add_argument("--patients", type=int, default=20, help="number of synthetic patients (default 20)")
    ap.add_argument("--rows", type=int, default=15, help="status changes shown in the table (default 15)")
    ap.add_argument("--json", action="store_true", help="print the full result as JSON instead of the summary")
    ap.add_argument("--no-next", action="store_true", help="leave out the Next block after the summary")
    safe_output(), safe_output(sys.stderr)
    a = ap.parse_args(argv)
    if a.patients < 1:
        ap.error("--patients must be at least 1")
    try:
        res = run(a.patients, a.seed)
    except Exception as e:  # noqa: BLE001 (report and exit non-zero)
        print(f"quickstart failed: {type(e).__name__}: {e}", file=sys.stderr)
        return 1
    if a.json:
        print(json.dumps(res, indent=1))
    else:
        print(render(res, a.rows) + ("" if a.no_next else "\n" + next_steps()))
    return 2 if res["mismatches"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
