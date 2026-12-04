"""Live demo scenarios: one new record for one patient whose effect on a trial match is known in advance.

Nothing here is hard-coded: the scenarios come from the rule set and the patients' current state.

1. **Patients**: candidates from the live schema (pairs that are tracked and not ruled out; the caller passes
   them in, with the pair's items left).
2. **State**: each patient's state is rebuilt offline with the stream's own code (``initial_blob`` from the
   history before the window, then every replayed burst up to the current simulated time ``T``, then the
   clock moved to ``T``), plus any demo record already sent for that patient (:class:`PatientCopy`).
3. **Candidate records** come from the criteria of the patient's candidate trials: a code the criterion
   reads (diagnosis, drug, procedure, visit type, lab with a value just inside / outside its bounds).
   Pending items of the pair are tried first, then exclusion rules.
4. **Probe**: each candidate record is applied to a copy of the state (``PatientSession.burst``) and the
   outcome classified:

   * ``rule_out`` - a candidate pair becomes ``ineligible``;
   * ``fewer_items`` - a candidate pair stays a candidate with fewer items left;
   * ``model_question`` - a text criterion of a pair that is still a candidate gets a new facts hash, so a
     question for the model is raised (async judging).

5. **Pick**: up to ``max_per_kind`` of each kind, different patients first.

Before a scenario is sent (``POST /api/demo/events``) it is probed again at the then current simulated time
(:meth:`ScenarioFinder.verify`); a scenario whose promised effect no longer holds is refused.
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from ctm.replay.source import month_files, read_month
from ctm.rules.keys import event_key
from ctm.rules.model import Condition, Encounter, Lab, Medication, Procedure, iter_atoms

from .session import initial_blob, pair_summaries, start_session

KINDS = ("rule_out", "fewer_items", "model_question")
FAMILY_KIND = {"cond": "condition_onset", "med": "medication_start", "proc": "procedure", "enc": "encounter",
               "lab": "observation"}
CANDIDATE = ("eligible", "possible")


def _ym(ts: int) -> str:
    d = datetime.fromtimestamp(int(ts), tz=timezone.utc)
    return f"{d.year:04d}-{d.month:02d}"


def _short(text: str | None, n: int = 110) -> str:
    t = " ".join((text or "").split())
    return t if len(t) <= n else t[: n - 3].rstrip() + "..."


# ------------------------------------------------------------------ patient copies


class PatientCopy:
    """An offline copy of one patient's stream state, moved forward to a simulated time on demand."""

    def __init__(self, ctx, record: Mapping[str, Any], history: list[dict], as_of: int):
        self.ctx = ctx
        self.pid = record["patient_id"]
        hist = sorted(history, key=lambda e: (e["ts"], e["event_id"]))
        self.blob, _ = initial_blob(ctx, record, hist, as_of)
        self.applied_to = as_of - 1          # every replayed event with ts <= applied_to is in the blob
        self.demo_seen: set[str] = set()

    @property
    def clock(self) -> int:
        return int(self.blob["clock"])

    def catch_up(self, until: int, replay_rows: Iterable[dict], demo_events: Iterable[dict] = ()) -> None:
        """Apply the replayed rows with ``applied_to < ts <= until`` (and new demo events up to ``until``) in
        time order, as the stream does (one burst per second), then move the clock to ``until``."""
        rows = [r for r in replay_rows if r["patient_id"] == self.pid and self.applied_to < r["ts"] <= until]
        rows += [dict(e) for e in demo_events if e["patient_id"] == self.pid and e["event_id"] not in self.demo_seen
                 and int(e["ts"]) <= until]
        rows.sort(key=lambda e: (int(e["ts"]), 1 if str(e["event_id"]).startswith("demo-") else 0, e["event_id"]))
        s = start_session(self.ctx, self.blob)
        i = 0
        while i < len(rows):
            ts = int(rows[i]["ts"])
            j = i
            while j < len(rows) and int(rows[j]["ts"]) == ts and str(rows[j]["event_id"]).startswith("demo-") == \
                    str(rows[i]["event_id"]).startswith("demo-"):
                j += 1
            b = [dict(r, ts=int(r["ts"])) for r in rows[i:j] if not s.has_event(r["event_id"])]
            if b:
                s.burst(b)
            for r in rows[i:j]:
                if str(r["event_id"]).startswith("demo-"):
                    self.demo_seen.add(r["event_id"])
            i = j
        if until > s.clock():
            s.advance(until)
        self.blob = s.blob()
        self.applied_to = max(self.applied_to, until)

    def candidates(self) -> dict[str, dict]:
        return {n: sm for n, sm in pair_summaries(self.ctx, self.blob).items() if sm["status"] in CANDIDATE}


def read_replay(events_dir: str | Path, patient_ids: Iterable[str], t_from: int, t_to: int) -> list[dict]:
    """Replayed rows of some patients with ``t_from < ts <= t_to`` (only the month files that can hold them)."""
    import pyarrow as pa

    ids = pa.array(sorted(set(patient_ids)), pa.string())
    lo, hi = _ym(max(t_from, 0)), _ym(t_to)
    out = []
    for ym, files in month_files(events_dir, "replay"):
        if ym < lo or ym > hi:
            continue
        out += [r for r in read_month(files, ids) if t_from < r["ts"] <= t_to]
    return out


def read_history(events_dir: str | Path, patient_ids: Iterable[str]) -> dict[str, list[dict]]:
    import pyarrow as pa

    ids = pa.array(sorted(set(patient_ids)), pa.string())
    out: dict[str, list[dict]] = defaultdict(list)
    for _, files in month_files(events_dir, "history"):
        for r in read_month(files, ids):
            out[r["patient_id"]].append(r)
    return out


# ------------------------------------------------------------------ candidate records


def _split_key(key: str) -> tuple[str, str, str] | None:
    parts = key.split(":", 2)
    if len(parts) != 3 or parts[0] not in FAMILY_KIND or key.endswith("*"):
        return None
    return parts[0], parts[1], parts[2]


def _record(key: str, display: str, value_num: float | None = None, value_text: str | None = None,
            unit: str | None = None) -> dict | None:
    sk = _split_key(key)
    if sk is None:
        return None
    fam, system, code = sk
    rec = {"kind": FAMILY_KIND[fam], "system": system, "code": code, "display": display or code,
           "value_num": None, "value_text": None, "unit": None}
    if fam == "lab":
        rec.update(value_num=value_num, value_text=value_text, unit=unit)
        if value_num is None and value_text is None:
            rec["value_num"] = 1.0
    return rec


def _lab_values(atom: Lab) -> list[tuple[float | None, str | None]]:
    vals: list[tuple[float | None, str | None]] = []
    if atom.text_in:
        vals.append((None, atom.text_in[0]))
    lo, hi = atom.min, atom.max
    if lo is not None:
        step = max(abs(lo) * 0.25, 1.0)
        vals += [(round(lo - step, 3), None), (round(lo + (step if hi is None else min(step, (hi - lo) / 2)), 3), None)]
    if hi is not None:
        step = max(abs(hi) * 0.25, 1.0)
        vals += [(round(hi + step, 3), None), (round(hi - (step if lo is None else min(step, (hi - lo) / 2)), 3), None)]
    if not vals:
        vals.append((1.0, None))
    out, seen = [], set()
    for v in vals:
        if v not in seen:
            seen.add(v)
            out.append(v)
    return out


def records_for(crit, max_codes: int = 2) -> list[dict]:
    """Candidate records that touch one criterion: a code it reads (and lab values around its bounds)."""
    out: list[dict] = []
    if crit.status == "rule" and crit.expr is not None:
        for atom in iter_atoms(crit.expr):
            if not isinstance(atom, (Condition, Medication, Procedure, Encounter, Lab)):
                continue
            codes = [c for c in atom.codes if not c.endswith("*")][:max_codes]
            for c in codes:
                key = f"{atom.family}:{c}"
                if isinstance(atom, Lab):
                    unit = atom.unit[0] if atom.unit else None
                    for vn, vt in _lab_values(atom):
                        r = _record(key, atom.concept, vn, vt, unit)
                        if r:
                            out.append(r)
                else:
                    r = _record(key, atom.concept)
                    if r:
                        out.append(r)
    elif crit.status == "text":
        for key in [k for k in crit.depends_on if _split_key(k)][:max_codes]:
            r = _record(key, key.split(":", 2)[2])
            if r:
                out.append(r)
    return out


_FEMALE_ONLY = ("pregnan", "lactat", "breastfeed", "postpartum", "ovar", "uter", "cervi", "menopaus")
_MALE_ONLY = ("prostat", "testic")


def plausible(rec: Mapping[str, Any], patient: Mapping[str, Any]) -> bool:
    """Leave out records that cannot belong to the patient (pregnancy for a male patient and the like)."""
    text = f"{rec.get('display') or ''}".lower()
    sex = str(patient.get("sex") or "").upper()[:1]
    if sex == "M" and any(w in text for w in _FEMALE_ONLY):
        return False
    if sex == "F" and any(w in text for w in _MALE_ONLY):
        return False
    return True


def record_id(patient_id: str, rec: Mapping[str, Any]) -> str:
    s = json.dumps([patient_id] + [rec.get(k) for k in ("kind", "system", "code", "value_num", "value_text", "unit")])
    return hashlib.sha1(s.encode()).hexdigest()[:10]


# ------------------------------------------------------------------ probing


@dataclass
class Probe:
    changes: list[dict]
    requests: list[dict]
    evaluations: int
    ms: float


def probe(ctx, blob: Mapping[str, Any], event: Mapping[str, Any]) -> Probe:
    """Apply one event to a copy of the state; nothing is kept."""
    t0 = time.perf_counter()
    s = start_session(ctx, json.loads(json.dumps(blob)))  # a private copy (faster than deepcopy for plain JSON)
    eng = s.eng
    ev0 = eng.counters.criterion_evaluations if eng is not None else 0
    s.burst([dict(event)])
    reqs = [{"nct_id": it[1], "criterion_id": it[2], "facts_hash": it[5],
             "request_id": (it[6] or {}).get("request_id") if len(it) > 6 else None} for it in s.tr.judge]
    ev = (eng.counters.criterion_evaluations - ev0) if eng is not None else 0
    return Probe(list(s.out.changes), reqs, ev, (time.perf_counter() - t0) * 1000)


def classify(ctx, pr: Probe, before: Mapping[str, dict], allowed: set[str] | None = None) -> list[dict]:
    """What the probe shows, per kind (candidate pairs before the event; ``allowed`` limits the trials)."""
    out = []
    after_status = {}
    for c in pr.changes:
        after_status[c["nct_id"]] = c["to_status"]
    for c in pr.changes:
        n = c["nct_id"]
        if n not in before or (allowed is not None and n not in allowed):
            continue
        if c["from_status"] in CANDIDATE and c["to_status"] == "ineligible":
            out.append({"kind": "rule_out", "nct_id": n, "from_status": c["from_status"], "to_status": "ineligible",
                        "from_blocking": c["from_blocking"], "to_blocking": c["to_blocking"],
                        "criteria": [x for x in (c.get("criteria") or "").split("|") if x]})
        elif (c["from_status"] in CANDIDATE and c["to_status"] in CANDIDATE and c["from_blocking"] is not None
              and c["to_blocking"] is not None and c["to_blocking"] < c["from_blocking"]):
            out.append({"kind": "fewer_items", "nct_id": n, "from_status": c["from_status"],
                        "to_status": c["to_status"], "from_blocking": c["from_blocking"],
                        "to_blocking": c["to_blocking"],
                        "criteria": [x for x in (c.get("criteria") or "").split("|") if x]})
    crits = ctx.index.criteria
    for r in pr.requests:
        n = r["nct_id"]
        if n not in before or (allowed is not None and n not in allowed):
            continue
        if after_status.get(n, before[n]["status"]) not in CANDIDATE:
            continue
        crit = crits.get(r["criterion_id"])
        if crit is None or crit.status != "text":
            continue
        out.append({"kind": "model_question", "nct_id": n, "criterion_id": r["criterion_id"],
                    "facts_hash": r["facts_hash"], "criteria": [r["criterion_id"]],
                    # reads a whole family ("cond:*", "enc:*"): any later record of the patient changes its facts
                    "broad": any(str(d).endswith("*") for d in getattr(crit, "depends_on", ()) or ())})
    return out


def holds(expect: Mapping[str, Any], found: list[dict]) -> bool:
    """Is the promised effect among the probe's outcomes?"""
    for f in found:
        if f["kind"] != expect["kind"] or f["nct_id"] != expect["nct_id"]:
            continue
        if expect["kind"] == "model_question" and f["criterion_id"] != expect.get("criterion_id"):
            continue
        return True
    return False


# ------------------------------------------------------------------ scenarios


@dataclass
class Scenario:
    id: str
    kind: str
    title: str
    description: str
    patient_id: str
    nct_id: str
    record: dict
    expect: dict
    found_at: int                          # simulated time of the offline check
    probe_ms: float = 0.0
    evaluations: int = 0
    criterion_id: str | None = None        # the criterion the record touches
    criterion_text: str | None = None

    def public(self) -> dict:
        """The view for the page: ``record`` {type, label, code_system, code, value, unit} and ``expect``
        {from_status, to_status, from_items_left, to_items_left, criterion_id, criterion_text}."""
        e = self.expect
        return {"id": self.id, "kind": self.kind, "patient_id": self.patient_id, "nct_id": self.nct_id,
                "title": self.title, "description": self.description,
                "record": public_record(self.record),
                "expect": {"from_status": e.get("from_status"), "to_status": e.get("to_status"),
                           "from_items_left": e.get("from_blocking"), "to_items_left": e.get("to_blocking"),
                           "criterion_id": self.criterion_id or e.get("criterion_id")
                           or ((e.get("criteria") or [None])[0]),
                           "criterion_text": self.criterion_text},
                "checked_at_sim": _iso_z(self.found_at)}


RECORD_TYPE = {"condition_onset": "diagnosis", "medication_start": "drug", "procedure": "procedure",
               "encounter": "visit", "observation": "lab"}
STATUS_WORD = {"eligible": "Candidate", "possible": "Candidate", "ineligible": "Ruled out"}


def _iso_z(ts: int | float) -> str:
    d = datetime.fromtimestamp(float(ts), tz=timezone.utc)
    return d.strftime("%Y-%m-%dT%H:%M:%S.") + f"{d.microsecond // 1000:03d}Z"


def short_label(display: str | None, code: str | None = None) -> str:
    """One short name: the first alternative of a display like "A or B or C", without parentheticals."""
    t = display or code or ""
    depth, out = 0, []
    for ch in t:                       # drop "( ... )", nested too
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(depth - 1, 0)
        elif depth == 0:
            out.append(ch)
    t = " ".join("".join(out).split())
    low = t.lower()
    i = low.find(" or ")
    if i > 0:
        t = t[:i]
    t = t.strip(" ,;/")
    return t or (code or "")


def has_name(rec: Mapping[str, Any]) -> bool:
    d = str(rec.get("display") or "").strip()
    return bool(d) and d != str(rec.get("code") or "") and not d.replace(".", "").replace("-", "").isdigit()


def load_names(vocab_path: str | Path) -> dict[tuple[str, str, str], str]:
    """(record kind, system, code) -> display, from the patients' vocabulary (``data/processed/vocab``)."""
    import pyarrow.parquet as pq

    p = Path(vocab_path)
    if not p.exists():
        return {}
    t = pq.read_table(p, columns=["kind_group", "system", "code", "display"]).to_pydict()
    return {(FAMILY_KIND[g], s, c): d for g, s, c, d in zip(t["kind_group"], t["system"], t["code"], t["display"])
            if g in FAMILY_KIND and d}


def named(rec: Mapping[str, Any], names: Mapping[tuple[str, str, str], str]) -> dict:
    """The record with a human name: the rule's concept if it has one, else the vocabulary's display."""
    r = dict(rec)
    if not has_name(r):
        d = names.get((r.get("kind"), r.get("system"), r.get("code")))
        if d:
            r["display"] = d
    return r


def public_record(rec: Mapping[str, Any]) -> dict:
    v = rec.get("value_num") if rec.get("value_num") is not None else rec.get("value_text")
    label = short_label(rec.get("display"), rec.get("code")) if has_name(rec) else None
    return {"type": RECORD_TYPE.get(rec["kind"], rec["kind"]), "label": label or None,
            "code_system": rec.get("system"), "code": rec.get("code"),
            "value": v if rec["kind"] == "observation" else None,
            "unit": rec.get("unit") if rec["kind"] == "observation" else None}


def _describe(kind: str, pid: str, rec: Mapping[str, Any], exp: Mapping[str, Any], crit_text: str | None) -> tuple[str, str]:
    pr = public_record(rec)
    val = ""
    if pr["value"] is not None:
        val = f" = {pr['value']:g}" if isinstance(pr["value"], (int, float)) else f" = {pr['value']}"
        val += f" {pr['unit']}" if pr.get("unit") else ""
    label = {"diagnosis": "new diagnosis", "drug": "new drug", "procedure": "procedure", "visit": "visit",
             "lab": "lab result"}.get(pr["type"], pr["type"])
    rec_s = (f"{label}: {pr['label']}{val} ({pr['code_system']} {pr['code']})" if pr["label"] else
             f"{label}: {pr['code_system']} {pr['code']}{val}")
    short = pid[:8]
    n = exp["nct_id"]
    crit = f" Criterion: {_short(crit_text)}" if crit_text else ""
    if kind == "rule_out":
        title = f"Ruled out: {label} for patient {short}"
        desc = (f"Sends a {rec_s} for patient {pid}. Expected: trial {n} goes from "
                f"{STATUS_WORD.get(exp.get('from_status'), 'Candidate')} to Ruled out." + crit)
    elif kind == "fewer_items":
        title = f"Fewer items left to confirm: {label} for patient {short}"
        desc = (f"Sends a {rec_s} for patient {pid}. Expected: trial {n} stays a Candidate and its items left to "
                f"confirm drop from {exp['from_blocking']} to {exp['to_blocking']}." + crit)
    else:
        title = f"Model question: {label} for patient {short}"
        desc = (f"Sends a {rec_s} for patient {pid}. Expected: the text criterion "
                f"\"{_short(crit_text)}\" of trial {n} gets new facts, so a question goes to the model judge; "
                f"its answer comes back through the stream.")
    return title, desc


@dataclass
class ScenarioFinder:
    ctx: Any
    events_dir: str
    patients: Mapping[str, Mapping[str, Any]]           # patient record by id
    as_of: int                                          # start of the replay window
    max_per_kind: int = 2
    max_total: int = 8
    time_budget_s: float = 120.0
    probes_per_patient: int = 60
    log: Callable[[str], None] = print
    names: Mapping = field(default_factory=dict)        # (kind, system, code) -> display (load_names)
    copies: dict = field(default_factory=dict)
    lock: Any = field(default_factory=threading.RLock)
    stats: dict = field(default_factory=lambda: defaultdict(int))

    # -- state -----------------------------------------------------------------------------------------
    def load(self, patient_ids: list[str], until: int, demo_events: Iterable[dict] = ()) -> None:
        with self.lock:
            new = [p for p in patient_ids if p not in self.copies and p in self.patients]
            if new:
                t0 = time.perf_counter()
                hist = read_history(self.events_dir, new)
                for p in new:
                    self.copies[p] = PatientCopy(self.ctx, self.patients[p], hist.get(p, []), self.as_of)
                self.stats["history_s"] += round(time.perf_counter() - t0, 2)
            self.catch_up(patient_ids, until, demo_events)

    def catch_up(self, patient_ids: list[str], until: int, demo_events: Iterable[dict] = ()) -> None:
        with self.lock:
            cps = [self.copies[p] for p in patient_ids if p in self.copies and self.copies[p].applied_to < until]
            if not cps:
                return
            t0 = time.perf_counter()
            rows = read_replay(self.events_dir, [c.pid for c in cps], min(c.applied_to for c in cps), until)
            demo = list(demo_events)
            for c in cps:
                c.catch_up(until, rows, demo)
            self.stats["catch_up_s"] += round(time.perf_counter() - t0, 2)

    # -- search ----------------------------------------------------------------------------------------
    def find(self, candidates: Mapping[str, Mapping[str, Mapping[str, Any]]], until: int,
             demo_events: Iterable[dict] = ()) -> list[Scenario]:
        """``candidates``: {patient: {nct: {"status", "blocking"}}} from the live schema."""
        t_start = time.perf_counter()
        pids = [p for p in candidates if p in self.patients]
        self.load(pids, until, demo_events)
        found: dict[str, list[Scenario]] = {k: [] for k in KINDS}
        for pid in pids:
            if time.perf_counter() - t_start > self.time_budget_s:
                self.log(f"[scenarios] time budget reached after {self.stats['probes']} probes")
                break
            want = {k for k in KINDS if len(found[k]) < self.max_per_kind}
            if not want:
                break
            for sc in self._search(pid, candidates[pid], want, t_start):
                found[sc.kind].append(sc)
        out: list[Scenario] = []
        # interleave the kinds, so a cap on the total keeps every kind
        for i in range(self.max_per_kind):
            for k in KINDS:
                if i < len(found[k]):
                    out.append(found[k][i])
        out = out[: self.max_total]
        self.stats["find_s"] = round(time.perf_counter() - t_start, 1)
        self.stats["found"] = len(out)
        return out

    def _search(self, pid: str, db: Mapping[str, Any], want: set[str], t_start: float,
                max_probes: int | None = None) -> list[Scenario]:
        """At most one scenario per wanted kind for one patient (each from a different record when possible),
        from the patient's copy as it is now. Stops when every wanted kind is found or the probes run out."""
        out: list[Scenario] = []
        want = set(want)
        with self.lock:
            cp = self.copies[pid]
            before = cp.candidates()
            allowed = {n for n in before if n in db}
            if not allowed:
                return out
            n = 0
            # per kind, a hit that is a weaker promise (a model question on a broad criterion) or shows only a
            # code (no name in the rule or the vocabulary): used only if no better one is found
            backup: dict[str, tuple] = {}
            for nct, cid, rec in self._plan(pid, before, allowed):
                if not want or n >= (max_probes or self.probes_per_patient) \
                        or time.perf_counter() - t_start > self.time_budget_s:
                    break
                e = dict(rec, event_id=f"demo-probe-{n}", patient_id=pid, ts=cp.clock, encounter_id=None)
                try:
                    event_key(e)
                except ValueError:
                    continue
                if not plausible(rec, self.patients.get(pid) or {}):
                    continue
                pr = probe(self.ctx, cp.blob, e)
                n += 1
                self.stats["probes"] += 1
                self.stats["probe_ms_total"] += int(pr.ms)
                hits = [f for f in classify(self.ctx, pr, before, allowed) if f["kind"] in want]
                rec = named(rec, self.names)
                good = [h for h in hits if not h.get("broad")] if has_name(rec) else []
                for h in hits:
                    if h not in good:
                        backup.setdefault(h["kind"], (h, rec, pr, cid))
                if not good:
                    continue
                # one kind per record, the rarest first (rule-outs are the hardest to find)
                f = min(good, key=lambda h: KINDS.index(h["kind"]))
                out.append(self._scenario(pid, before, f, rec, pr, cid, cp.clock))
                want.discard(f["kind"])
            used = {record_id(pid, s.record) for s in out}
            for k in KINDS:
                if k in want and k in backup and record_id(pid, backup[k][1]) not in used:
                    h, rec, pr, cid = backup[k]
                    out.append(self._scenario(pid, before, h, rec, pr, cid, cp.clock))
                    used.add(record_id(pid, rec))
        return out

    def _scenario(self, pid: str, before: Mapping[str, dict], f: dict, rec: dict, pr: Probe, cid: str,
                  clock: int) -> Scenario:
        k = f["kind"]
        f = {x: v for x, v in f.items() if x != "broad"}
        if k == "model_question":      # the pair keeps its status; the question is the effect
            b = before[f["nct_id"]]
            f = dict(f, from_status=b["status"], to_status=b["status"], from_blocking=b.get("blocking"),
                     to_blocking=b.get("blocking"))
        main_cid = (f.get("criteria") or [cid])[0]
        ctext = getattr(self.ctx.index.criteria.get(main_cid), "text", None)
        title, desc = _describe(k, pid, rec, f, ctext)
        return Scenario(f"{k}-{pid[:8]}", k, title, desc, pid, f["nct_id"], dict(rec), f, clock,
                        round(pr.ms, 1), pr.evaluations, main_cid, ctext)

    def find_one(self, pid: str, kind: str, db: Mapping[str, Any], until: int, demo_events: Iterable[dict] = (),
                 max_probes: int = 30) -> Scenario | None:
        """A new record of ``kind`` for one patient at ``until`` (a scenario whose record stopped working)."""
        self.load([pid], until, demo_events)
        got = self._search(pid, db, {kind}, time.perf_counter(), max_probes=max_probes)
        return got[0] if got else None

    def _plan(self, pid: str, before: Mapping[str, dict], allowed: set[str]) -> list[tuple[str, str, dict]]:
        """(trial, criterion, record) to probe: pending items of the pairs with the fewest items left first, then
        the exclusion rules of the same pairs."""
        crits = self.ctx.index.criteria
        pairs = sorted(allowed, key=lambda n: (before[n].get("blocking") or 0, n))
        first, second = [], []
        seen = set()
        for nct in pairs[:12]:
            pend = [c for c, _k in before[nct].get("pending_criteria") or []]
            for cid in pend:
                crit = crits.get(cid)
                if crit is None:
                    continue
                for rec in records_for(crit):
                    k = record_id(pid, rec)
                    if k not in seen:
                        seen.add(k)
                        first.append((nct, cid, rec))
            for cid in self.ctx.index.criteria_of(nct):
                crit = crits.get(cid)
                if crit is None or crit.status != "rule" or crit.polarity != "exclusion" or cid in pend:
                    continue
                for rec in records_for(crit, max_codes=1):
                    k = record_id(pid, rec)
                    if k not in seen:
                        seen.add(k)
                        second.append((nct, cid, rec))
        # alternate so both kinds of probe get a share of the per-patient budget
        out = []
        for i in range(max(len(first), len(second))):
            if i < len(first):
                out.append(first[i])
            if i < len(second):
                out.append(second[i])
        return out

    # -- check before sending ------------------------------------------------------------------------
    def verify(self, sc: Scenario, until: int, demo_events: Iterable[dict] = ()) -> tuple[bool, dict]:
        """Probe the scenario again at ``until`` (the current simulated time). Returns (holds, details)."""
        with self.lock:
            self.load([sc.patient_id], until, demo_events)
            cp = self.copies[sc.patient_id]
            before = cp.candidates()
            e = dict(sc.record, event_id="demo-probe-verify", patient_id=sc.patient_id, ts=cp.clock,
                     encounter_id=None)
            pr = probe(self.ctx, cp.blob, e)
            found = classify(self.ctx, pr, before)
            ok = holds(sc.expect, found)
            return ok, {"checked_at_sim": _iso_z(cp.clock), "probe_ms": round(pr.ms, 1), "evaluations": pr.evaluations,
                        "found": found[:6], "pair_before": before.get(sc.nct_id, {}).get("status") or "not a candidate"}


    def promised_hash(self, sc: Scenario, ts: int, demo_events: Iterable[dict] = (), event_id: str = "demo-probe-sent"
                      ) -> str | None:
        """The facts hash the stream will give the promised question of a sent record (stamped ``ts``): the
        record probed at exactly that second. None when the probe raises no question for that criterion."""
        cid = sc.expect.get("criterion_id")
        if not cid:
            return None
        with self.lock:
            self.load([sc.patient_id], ts, demo_events)
            cp = self.copies[sc.patient_id]
            e = dict(sc.record, event_id=event_id, patient_id=sc.patient_id, ts=ts, encounter_id=None)
            pr = probe(self.ctx, cp.blob, e)
        return next((r["facts_hash"] for r in pr.requests if r["criterion_id"] == cid), None)


def scenarios_json(scs: list[Scenario]) -> list[dict]:
    return [asdict(s) for s in scs]


def scenarios_from_json(rows: list[dict]) -> list[Scenario]:
    return [Scenario(**r) for r in rows]


__all__ = ["KINDS", "PatientCopy", "Probe", "Scenario", "ScenarioFinder", "classify", "holds", "probe",
           "has_name", "load_names", "named", "public_record", "read_history", "read_replay", "record_id", "records_for", "scenarios_from_json",
           "scenarios_json", "short_label"]
