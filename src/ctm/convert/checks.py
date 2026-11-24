"""Quality checks for the conversion pilot (no human labels available).

* :func:`conversion_stats`  - validator pass rates, status shares (overall / disease / polarity),
  top missing concepts, measured tokens and dollars per criterion, cost projections, format stumbles.
* :func:`execution_sanity`  - run every rule over a patient sample (PatientState as of a date).
* :func:`second_look`       - an independent Sonnet call judges "rule says the same as the text".
* :func:`local_status`      - the local Ollama model assigns only the four statuses; agreement.
"""
from __future__ import annotations

import json
import random
import re
from collections import Counter, defaultdict
from pathlib import Path
from typing import Callable

from .llm import DEFAULT_MODEL, PRICES, cost_usd, message_text, parse_json_object, request_params, usage_dict
from .pipeline import USAGE_KEYS, read_done
from .prompt import SECOND_LOOK_SYSTEM, format_second_look
from .render import render

STATUSES = ("rule", "text", "unobservable", "not_patient")
V5_START = "2026-11-24T15:33:50"  # first call with the final prompt (conv-v5)
FOCUS_5 = 24_433
ALL_8 = 94_249


def _read_jsonl(p: Path) -> list[dict]:
    return [json.loads(x) for x in Path(p).read_text(encoding="utf-8").splitlines() if x.strip()]


def _shares(c: Counter) -> dict:
    n = sum(c.values())
    return {"n": n, **{s: c.get(s, 0) for s in STATUSES},
            **{f"{s}_pct": round(100 * c.get(s, 0) / n, 1) if n else None for s in STATUSES}}


def _iter_nodes(e: dict):
    yield e
    if e.get("type") in ("and", "or"):
        for c in e["items"]:
            yield from _iter_nodes(c)
    elif e.get("type") == "not":
        yield from _iter_nodes(e["item"])


def _norm_concept(s: str) -> str:
    s = s.strip().lower()
    s = re.sub(r"\s+", " ", s)
    s = re.sub(r"inhibitors?$", "inhibitor", s)
    s = re.sub(r"^(history of|prior|previous) ", "", s)
    s = s.replace(" percent ", " % ").replace("percent predicted", "% predicted")
    return s


ERROR_KINDS = [
    ("lookback_days with active/current state", r"lookback_days' does not apply"),
    ("min_duration_days with non-active state", r"min_duration_days' only applies"),
    ("onset/started without lookback_days", r"needs 'lookback_days'"),
    ("text-valued lab used with min/max", r"text-valued observation"),
    ("text_in value not in data", r"text_in: .* is not a value"),
    ("unit not the catalogue unit", r"\.unit: .* is not the catalogue unit"),
    ("unknown / wrong-kind catalogue id", r"unknown catalogue id|is a \w+ entry"),
    ("wrong state name for atom type", r"use 'active' / 'ever' / 'onset'|use 'current' / 'ever' / 'started'"),
    ("unknown field", r"unknown field"),
    ("min greater than max", r"is greater than 'max'"),
    ("no result / not JSON", r"no result item|not valid JSON"),
    ("bad text_depends_on", r"text_depends_on"),
    ("age bound problem", r"age needs|\.min: must be|\.max: must be"),
]

REASON_KINDS = [
    ("relative to ULN / normal range", r"\buln\b|upper limit of normal|times normal|x ?normal"),
    ("encounter / hospitalization / visit", r"encounter|hospitali|admission|visit"),
    ("allergy / hypersensitivity / contraindication", r"allerg|hypersensitiv|contraindicat"),
    ("dose / regimen / stable treatment", r"\bdose|dosing|regimen|stable"),
    ("count of events", r"count|number of|at least \d+ (times|episodes|exacerbation)|exacerbations"),
    ("time anchored on another event", r"relative to|anchored|after (the )?(surgery|diagnosis|treatment)|prior to (the )?(start|first dose)|since"),
    ("investigator judgment / vague", r"judg|opinion|vague|clinically significant|subjective|uncontrolled"),
    ("future / plan / willingness", r"plan|future|willing|intend|agree"),
    ("trend / change", r"trend|change|decline|increase"),
    ("unit conversion / formula", r"conver|formula|calculat"),
    ("age in months / weeks", r"months? of age|age in months|weeks? of age"),
    ("childbearing potential / contraception", r"childbearing|contracept"),
    ("too complex / many parts", r"too (complex|many)|many (parts|conditions)|size limit"),
]


def conversion_stats(pilot_dir: Path, ledger: Path) -> dict:
    pilot_dir = Path(pilot_dir)
    conv = read_done(pilot_dir / "converted.jsonl")
    crit = _read_jsonl(pilot_dir / "pilot_criteria.jsonl")
    meta = {m["nct_id"]: m for m in _read_jsonl(pilot_dir / "pilot_trials_meta.jsonl")}
    pilot_h = {r["text_hash"] for r in crit}
    canc_h = {r["text_hash"] for r in _read_jsonl(pilot_dir / "cancer_sample.jsonl")}
    out: dict = {}

    def sub(hs):
        return [conv[h] for h in hs if h in conv]

    P, Cc = sub(pilot_h), sub(canc_h)
    out["coverage"] = {"pilot_hashes": len(pilot_h), "pilot_converted": len(P), "cancer_hashes": len(canc_h),
                       "cancer_converted": len(Cc), "pilot_criterion_rows": len(crit)}

    # validator
    def vstats(rs):
        n = len(rs)
        first_ok = sum(r["valid_first"] for r in rs)
        repaired = [r for r in rs if not r["valid_first"]]
        rep_ok = sum(not r["fallback"] for r in repaired)
        return {"n": n, "valid_first": first_ok, "valid_first_pct": round(100 * first_ok / n, 2) if n else None,
                "needed_repair": len(repaired), "repair_fixed": rep_ok, "fallback_to_text": len(repaired) - rep_ok,
                "valid_after_repair_pct": round(100 * (n - (len(repaired) - rep_ok)) / n, 2) if n else None}
    out["validator"] = {"pilot": vstats(P), "cancer": vstats(Cc), "all": vstats(P + Cc)}
    ek = Counter()
    for r in P + Cc:
        for e in r["first_errors"]:
            kind = next((k for k, rx in ERROR_KINDS if re.search(rx, e)), "other")
            ek[kind] += 1
    out["validator"]["first_error_kinds"] = ek.most_common()
    out["validator"]["examples"] = [{"text": r["text"][:200], "errors": r["first_errors"][:3],
                                     "final_status": r["status"], "fallback": r["fallback"]}
                                    for r in P + Cc if not r["valid_first"]][:15]

    # statuses
    out["status_pilot_distinct"] = _shares(Counter(r["status"] for r in P))
    out["status_pilot_rows"] = _shares(Counter(conv[r["text_hash"]]["status"] for r in crit if r["text_hash"] in conv))
    by_dis, by_pol = defaultdict(Counter), defaultdict(Counter)
    for r in crit:
        c = conv.get(r["text_hash"])
        if c:
            by_dis[meta[r["nct_id"]]["disease"]][c["status"]] += 1
            by_pol[r["polarity"]][c["status"]] += 1
    out["status_by_disease_rows"] = {d: _shares(c) for d, c in sorted(by_dis.items())}
    out["status_by_polarity_rows"] = {p: _shares(c) for p, c in sorted(by_pol.items())}
    out["status_cancer_distinct"] = _shares(Counter(r["status"] for r in Cc))
    cd = defaultdict(Counter)
    for r in Cc:
        for t in r["tags"]:
            if t.endswith("cancer"):
                cd[t][r["status"]] += 1
    out["status_cancer_by_type"] = {k: _shares(v) for k, v in sorted(cd.items())}
    # trials fully decidable by rules
    tri = defaultdict(Counter)
    for r in crit:
        c = conv.get(r["text_hash"])
        if c:
            tri[r["nct_id"]][c["status"]] += 1
    out["trials"] = {
        "n": len(tri),
        "all_patient_criteria_are_rules": sum(1 for c in tri.values() if c["text"] + c["unobservable"] == 0),
        "median_rule_share_pct": sorted(round(100 * c["rule"] / max(1, sum(c.values()))) for c in tri.values())[len(tri) // 2] if tri else None,
    }

    # missing concepts
    mc = Counter()
    for r in P + Cc:
        for m in r["missing_concepts"]:
            mc[_norm_concept(m)] += 1
    out["missing_concepts_top30"] = mc.most_common(30)
    mcp = Counter(_norm_concept(m) for r in P for m in r["missing_concepts"])
    out["missing_concepts_top30_pilot_only"] = mcp.most_common(30)

    # reasons for text
    rk = Counter()
    for r in P + Cc:
        if r["status"] == "text" and not r["fallback"]:
            kinds = [k for k, rx in REASON_KINDS if re.search(rx, (r["reason"] or "").lower())]
            for k in kinds or ["other"]:
                rk[k] += 1
    out["text_reason_kinds"] = rk.most_common()

    # format usage / stumbles in rules
    fu = Counter()
    for r in P + Cc:
        if r["status"] != "rule" or not r["expr"]:
            continue
        for n in _iter_nodes(r["expr"]):
            t = n.get("type")
            fu[f"node:{t}"] += 1
            if t == "not" and n["item"].get("type") == "lab" and (n["item"].get("min") is not None or n["item"].get("max") is not None):
                fu["strict bound via not(lab)"] += 1
            if t == "lab":
                fu[f"lab select:{n.get('select')}"] += 1
                if n.get("text_in"):
                    fu["lab text_in"] += 1
            if t in ("condition", "medication"):
                fu[f"{t} state:{n.get('state')}"] += 1
                if n.get("min_duration_days"):
                    fu[f"{t} min_duration_days"] += 1
        raw = json.dumps(r.get("raw_first") or {})
        if re.search(r"\d\.9{2,}", raw):
            fu["epsilon bound (x.99) in raw answer"] += 1
    out["rule_feature_use"] = dict(sorted(fu.items()))
    out["not_lab_strict_in_text"] = sum(1 for r in P + Cc if r["status"] == "rule" and re.search(r"[<>]", r["text"])
                                        and re.search(r"[<>](?!=)", r["text"]))

    # cost
    out["cost"] = cost_summary(P + Cc, ledger, since=V5_START)
    return out


def cost_summary(rows: list[dict], ledger: Path, since: str | None = None) -> dict:
    """``since``: only ledger rows at or after this local timestamp count for the per-request numbers
    (earlier rows belong to superseded prompt versions; they still count in the total)."""
    led_all = _read_jsonl(ledger) if Path(ledger).exists() else []
    led = [r for r in led_all if since is None or r["ts"] >= since]
    by_purpose = defaultdict(lambda: {"calls": 0, "usd": 0.0, **{k: 0 for k in USAGE_KEYS}})
    for r in led:
        b = by_purpose[f"{r['purpose']}|{r['mode']}"]
        b["calls"] += 1
        b["usd"] += r["usd"]
        for k in USAGE_KEYS:
            b[k] += r["usage"].get(k, 0)
    out = {"ledger_total_usd": round(sum(r["usd"] for r in led_all), 4), "since": since,
           "ledger_by_purpose": {k: {**v, "usd": round(v["usd"], 4)} for k, v in sorted(by_purpose.items())}}
    per_mode = {}
    for mode in ("ordinary", "batch"):
        rs = [r for r in rows if r["mode"] == mode]
        if not rs:
            continue
        n = len(rs)
        tot = {k: sum(r["usage"].get(k, 0) for r in rs) for k in USAGE_KEYS}
        usd = sum(r["usd"] for r in rs)
        # main requests only (excluding repairs) for cache hit behaviour
        purp = [v for k, v in by_purpose.items() if k.endswith("|" + mode) and ":repair" not in k
                and k.startswith("convert:") and not k.startswith("convert:dev") and "canceled" not in k]
        calls = sum(v["calls"] for v in purp)
        reads = sum(v["cache_read_input_tokens"] for v in purp)
        writes = sum(v["cache_creation_input_tokens"] for v in purp)
        per_mode[mode] = {
            "distinct_criteria": n, "usd_total": round(usd, 4), "usd_per_criterion": round(usd / n, 6),
            "per_criterion_tokens": {k: round(v / n, 1) for k, v in tot.items()},
            "requests": calls, "criteria_per_request": round(n / calls, 2) if calls else None,
            "requests_with_cache_read": None,
            "prefix_read_share_pct": round(100 * reads / (reads + writes), 1) if reads + writes else None,
        }
    out["per_mode"] = per_mode
    out["projection"] = project(per_mode)
    return out


def project(per_mode: dict, prefix_tokens: int = 19_926, model: str = DEFAULT_MODEL) -> dict:
    """Cost of converting N distinct criteria from measured per-criterion numbers, with a range.

    measured: the measured per-criterion cost (incl. repairs, cache behaviour as observed).
    best:     batch price, every request reads the cached prefix.
    worst:    batch price, no request hits the cache (each writes the prefix at the 1h rate).
    ordinary: standard price with the cache behaviour observed in ordinary calls.
    """
    pr = PRICES[model]
    out = {}
    base = per_mode.get("batch") or per_mode.get("ordinary")
    if not base:
        return out
    t = base["per_criterion_tokens"]
    k = base["criteria_per_request"] or 10
    fresh, outp = t["input_tokens"], t["output_tokens"]
    best = 0.5 * (prefix_tokens / k * pr["cr"] + fresh * pr["in"] + outp * pr["out"]) / 1e6
    worst = 0.5 * (prefix_tokens / k * pr["cw1h"] + fresh * pr["in"] + outp * pr["out"]) / 1e6
    half = (best + worst) / 2
    for label, n in (("five_diseases_24433", FOCUS_5), ("all_eight_94249", ALL_8)):
        d = {"batch_all_cache_hits_usd": round(best * n, 2), "batch_half_requests_miss_usd": round(half * n, 2),
             "batch_no_cache_hits_usd": round(worst * n, 2)}
        for mode, v in per_mode.items():
            d[f"{mode}_measured_usd"] = round(v["usd_per_criterion"] * n, 2)
        out[label] = d
    out["assumptions"] = {"prefix_tokens": prefix_tokens, "criteria_per_request": k,
                          "fresh_input_per_criterion": fresh, "output_per_criterion": outp}
    return out


# ---------------------------------------------------------------------------------------------- sanity
def execution_sanity(pilot_dir: Path, proc_dir: Path, n_patients: int = 2000, seed: int = 6893,
                     as_of: str = "2026-11-01T00:00:00Z") -> dict:
    import pyarrow.compute as pc
    import pyarrow.dataset as ds

    from ctm.match.evaluation import evaluate
    from ctm.rules import parse_expr
    from ctm.state import PatientState, to_epoch

    conv = read_done(Path(pilot_dir) / "converted.jsonl")
    rules = {h: r for h, r in conv.items() if r["status"] == "rule"}
    pts = ds.dataset(str(Path(proc_dir) / "patients"), format="parquet").to_table().to_pylist()
    alive = sorted((p for p in pts if p["death_date"] is None), key=lambda p: p["patient_id"])
    rng = random.Random(seed)
    sample = rng.sample(alive, min(n_patients, len(alive)))
    ids = [p["patient_id"] for p in sample]
    t_end = to_epoch(as_of)
    ev = ds.dataset(str(Path(proc_dir) / "events"), format="parquet", partitioning="hive").to_table(
        columns=["event_id", "patient_id", "ts", "kind", "system", "code", "display", "value_num", "value_text",
                 "unit"],
        filter=pc.field("patient_id").isin(ids))
    states = {p["patient_id"]: PatientState(p) for p in sample}
    n_ev = 0
    for e in ev.to_pylist():
        if to_epoch(e["ts"]) >= t_end:
            continue
        states[e["patient_id"]].apply(e)
        n_ev += 1
    per_rule = []
    for h, r in rules.items():
        expr = parse_expr(r["expr"])
        c = Counter(evaluate(expr, st, as_of).status for st in states.values())
        n = sum(c.values())
        per_rule.append({"text_hash": h, "text": r["text"], "tags": r["tags"], "polarity": r["polarity_seen"],
                         "met": c["met"], "not_met": c["not_met"], "unknown": c["unknown"],
                         "met_pct": round(100 * c["met"] / n, 2), "unknown_pct": round(100 * c["unknown"] / n, 2),
                         "rule_en": render(r["expr"])})
    nobody = [x for x in per_rule if x["met"] == 0]
    everybody = [x for x in per_rule if x["met"] == len(states)]
    all_unknown = [x for x in per_rule if x["unknown"] == len(states)]
    summary = {
        "patients": len(states), "events_applied": n_ev, "as_of": as_of, "rules": len(per_rule),
        "true_for_nobody": len(nobody), "true_for_everybody": len(everybody), "unknown_for_everybody": len(all_unknown),
        "median_met_pct": sorted(x["met_pct"] for x in per_rule)[len(per_rule) // 2] if per_rule else None,
        "median_unknown_pct": sorted(x["unknown_pct"] for x in per_rule)[len(per_rule) // 2] if per_rule else None,
        "rules_with_any_unknown": sum(1 for x in per_rule if x["unknown"] > 0),
    }
    return {"summary": summary, "per_rule": sorted(per_rule, key=lambda x: x["met_pct"])}


# ---------------------------------------------------------------------------------------------- second look
def second_look(pilot_dir: Path, n: int, seed: int, guard, client_factory: Callable, model: str,
                log: Callable = print) -> dict:
    conv = read_done(Path(pilot_dir) / "converted.jsonl")
    rules = sorted((r for r in conv.values() if r["status"] == "rule"), key=lambda r: r["text_hash"])
    rng = random.Random(seed + 1)
    pick = rng.sample(rules, min(n, len(rules)))
    client = client_factory()
    results = []
    for i in range(0, len(pick), 10):
        chunk = pick[i:i + 10]
        items = [{"id": j, "text": r["text"], "rule_en": render(r["expr"])} for j, r in enumerate(chunk, 1)]
        ut = format_second_look(items)
        params = request_params(model, SECOND_LOOK_SYSTEM, ut, 3000, ttl="5m", thinking="off", effort="low")
        worst = 3000 * PRICES[model]["out"] / 1e6 + (len(ut) + 3000) / 3 * PRICES[model]["cw5m"] / 1e6
        guard.reserve(worst)
        try:
            msg = client.messages.create(**params)
        finally:
            guard.release(worst)
        u = usage_dict(msg.usage)
        guard.record("second_look", model, u, batch=False)
        obj = parse_json_object(message_text(msg)) or {}
        by_id = {int(x.get("id")): x for x in obj.get("results", []) if isinstance(x, dict) and x.get("id") is not None}
        for j, r in enumerate(chunk, 1):
            a = by_id.get(j, {})
            results.append({"text_hash": r["text_hash"], "text": r["text"], "rule_en": items[j - 1]["rule_en"],
                            "label": a.get("label", "missing"), "problem": a.get("problem", ""),
                            "tags": r["tags"]})
        log(f"second look {i + len(chunk)}/{len(pick)}; ledger ${guard.total():.4f}")
    c = Counter(r["label"] for r in results)
    summary = {"n": len(results), **c, "same_pct": round(100 * c["same"] / len(results), 1) if results else None}
    return {"summary": summary, "items": results}


# ---------------------------------------------------------------------------------------------- local model
LOCAL_PROMPT = """You label one clinical-trial eligibility criterion with ONE status. The patient data available: \
diagnoses (common chronic diseases, cancers, pregnancy, infections), lab results (blood counts, chemistry, HbA1c, \
eGFR, lipids, liver tests, blood pressure, BMI, smoking status, some cancer markers), medications (common drugs; \
NO SGLT2 or DPP-4 inhibitors, NO immunotherapy), procedures (dialysis, transplant, surgery, chemo, radiotherapy), \
age and sex. NOT available: ECOG/performance status, breastfeeding, genetics, family history, allergies, \
hospital visits, language, insurance, trial participation.
Statuses:
- not_patient: not about the patient (consent, site, logistics, willingness to comply, headings).
- text: about the patient but cannot be written as a simple rule (judgment, plans, counts of events, trends, \
doses, time relative to another event, thresholds relative to ULN, allergies, hospital visits, very vague).
- unobservable: could be a simple rule, but needs data that is NOT available (see list).
- rule: a simple rule on age, sex, diagnoses, labs, medications or procedures that ARE available.
Reply with JSON only: {"status": "rule|text|unobservable|not_patient"}"""


def local_status(pilot_dir: Path, url: str, model: str, log: Callable = print, limit: int = 0) -> dict:
    import httpx

    conv = read_done(Path(pilot_dir) / "converted.jsonl")
    rows = sorted(conv.values(), key=lambda r: r["text_hash"])
    if limit:
        rows = rows[:limit]
    out = []
    with httpx.Client(timeout=120) as cl:
        for i, r in enumerate(rows):
            body = {"model": model, "temperature": 0, "reasoning_effort": "none",
                    "response_format": {"type": "json_object"},
                    "messages": [{"role": "system", "content": LOCAL_PROMPT},
                                 {"role": "user", "content": f"[{r['polarity_seen']}] {r['text'][:1500]}"}]}
            try:
                resp = cl.post(f"{url}/chat/completions", json=body)
                txt = resp.json()["choices"][0]["message"]["content"]
                st = (parse_json_object(txt) or {}).get("status")
            except Exception as e:  # noqa: BLE001
                st = f"error:{type(e).__name__}"
            out.append({"text_hash": r["text_hash"], "sonnet": r["status"], "local": st, "tags": r["tags"]})
            if (i + 1) % 100 == 0:
                log(f"local {i + 1}/{len(rows)}")
    agree = sum(o["sonnet"] == o["local"] for o in out)
    cm = Counter((o["sonnet"], o["local"]) for o in out)
    return {"summary": {"n": len(out), "agree": agree, "agree_pct": round(100 * agree / len(out), 1) if out else None,
                        "local_counts": Counter(o["local"] for o in out),
                        "confusion": {f"{a}->{b}": c for (a, b), c in sorted(cm.items())}},
            "items": out}
