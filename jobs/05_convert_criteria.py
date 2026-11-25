"""Job 05: convert eligibility criteria into rule format v1 with Claude (pilot).

Runs on the host (Python 3.13 venv), not in Spark. Subcommands, in order:

    python jobs/05_convert_criteria.py catalogue            # grounding catalogue (+ token size via count_tokens, free)
    python jobs/05_convert_criteria.py select               # 100 pilot trials, 150 cancer criteria, 40 dev criteria
    python jobs/05_convert_criteria.py convert --set dev --mode ordinary --max-usd 8
    python jobs/05_convert_criteria.py convert --set pilot --mode batch --max-usd 8
    python jobs/05_convert_criteria.py convert --set cancer --mode ordinary --max-usd 8
    python jobs/05_convert_criteria.py assemble             # criteria_rules.jsonl + trials.json
    python jobs/05_convert_criteria.py stats                # shares, validator rates, missing concepts, cost
    python jobs/05_convert_criteria.py sanity               # run every rule over ~2,000 patients
    python jobs/05_convert_criteria.py second-look --n 100 --max-usd 8
    python jobs/05_convert_criteria.py local-status         # optional: Ollama qwen3 assigns statuses (free)

``--max-usd`` is a hard limit on the TOTAL of the spend ledger
(data/processed/rules/spend_ledger.jsonl, every API call of this job), checked before
every call with the call's worst-case cost. The API key is read from .env at run time.
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pandas as pd  # noqa: E402

from ctm.convert.catalogue import Catalogue, build_catalogue, lab_profile_from_events  # noqa: E402
from ctm.convert.llm import DEFAULT_MODEL, SpendGuard, make_client  # noqa: E402
from ctm.convert.pipeline import Converter, RunConfig, WorkItem, read_done  # noqa: E402
from ctm.convert.prompt import PROMPT_VERSION, system_prompt  # noqa: E402
from ctm.convert.prompt_v2 import (PROMPT_VERSION_V2, PROMPT_VERSION_V3, system_prompt_v2,  # noqa: E402
                                   system_prompt_v3)
from ctm.convert.select import CANCERS, FIVE, load_criteria, load_recruiting_trials, select_pilot_trials  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
PROC = ROOT / "data" / "processed"
RULES = PROC / "rules"
PILOT = RULES / "pilot"
DEV = RULES / "dev"
LEDGER = RULES / "spend_ledger.jsonl"
CAT_JSON = RULES / "catalogue.json"
CAT_TXT = RULES / "catalogue.txt"
CAT_STATS = RULES / "catalogue_stats.json"
SEED = 6893
V2 = False
V3 = False
RENDER = "v2"
SYSTEM_PROMPT = system_prompt
PROMPT_V = PROMPT_VERSION
CONTEXT = RULES / "trial_context.json"


def use_v2() -> None:
    """Converter v2 / rule format v1.1: own catalogue, prompt and output folders (v1 files untouched)."""
    global V2, PILOT, DEV, CAT_JSON, CAT_TXT, CAT_STATS, SYSTEM_PROMPT, PROMPT_V
    V2 = True
    PILOT, DEV = RULES / "pilot_v2", RULES / "dev_v2"
    CAT_JSON, CAT_TXT, CAT_STATS = RULES / "catalogue_v2.json", RULES / "catalogue_v2.txt", RULES / "catalogue_stats_v2.json"
    SYSTEM_PROMPT, PROMPT_V = system_prompt_v2, PROMPT_VERSION_V2


def use_v3() -> None:
    """Converter v3 for the full scope A (five diseases + cancer sample), rule format v1.1.

    Same expansion as v2; prompt conv3-v1; catalogue entries identical to v2 but rendered with style "v3".
    Output folder ``rules/full_a`` uses the pilot's file names (``pilot_criteria.jsonl`` = the five-disease
    rows, ``cancer_sample.jsonl`` = the cancer-sample rows) so the stats / sanity code works unchanged."""
    global V2, V3, RENDER, PILOT, DEV, CAT_JSON, CAT_TXT, CAT_STATS, SYSTEM_PROMPT, PROMPT_V, CONTEXT
    V2 = V3 = True
    RENDER = "v3"
    PILOT, DEV = RULES / "full_a", RULES / "dev_v3"
    CAT_JSON, CAT_TXT, CAT_STATS = RULES / "catalogue_v3.json", RULES / "catalogue_v3.txt", RULES / "catalogue_stats_v3.json"
    SYSTEM_PROMPT, PROMPT_V = system_prompt_v3, PROMPT_VERSION_V3
    CONTEXT = PILOT / "trial_context.json"


def log(msg: str) -> None:
    print(time.strftime("%H:%M:%S"), msg, flush=True)


# ---------------------------------------------------------------------------------------------- catalogue
def cmd_catalogue(args) -> None:
    prof = lab_profile_from_events(PROC / "events")
    cat = build_catalogue(PROC / "vocab", prof, encounters=V2)
    if V3:
        cat.version = "cat-v3"  # same entries and ids as cat-v2; rendered with style "v3"
    cat.save(CAT_JSON)
    text = cat.render(RENDER)
    CAT_TXT.write_text(text, encoding="utf-8")
    sys_text = SYSTEM_PROMPT(text)
    st = {"entries": Counter(e.kind for e in cat.entries.values()), "catalogue_chars": len(text),
          "system_prompt_chars": len(sys_text), "prompt_version": PROMPT_V, "catalogue_version": cat.version}
    if not args.no_count:
        client = make_client()
        n_cat = client.messages.count_tokens(model=args.model, messages=[{"role": "user", "content": text}])
        n_sys = client.messages.count_tokens(model=args.model, system=sys_text,
                                             messages=[{"role": "user", "content": "x"}])
        st["catalogue_tokens"] = n_cat.input_tokens
        st["system_prompt_tokens"] = n_sys.input_tokens
    CAT_STATS.write_text(json.dumps(st, indent=1), encoding="utf-8")
    log(json.dumps(st))


# ---------------------------------------------------------------------------------------------- select
def cmd_select(args) -> None:
    PILOT.mkdir(parents=True, exist_ok=True)
    DEV.mkdir(parents=True, exist_ok=True)
    trials = load_recruiting_trials(PROC / "trials")
    crit_all = load_criteria(PROC / "criteria", trials.nct_id)
    counts = crit_all.groupby("nct_id").size().to_dict()
    sel = select_pilot_trials(trials, counts, per_disease=20, seed=SEED)
    pilot_crit = crit_all[crit_all.nct_id.isin(sel.nct_id)].copy()
    order = {n: i for i, n in enumerate(sel.nct_id)}
    pol_order = {"inclusion": 0, "exclusion": 1, "unknown": 2}
    pilot_crit["o1"] = pilot_crit.nct_id.map(order)
    pilot_crit["o2"] = pilot_crit.polarity.map(pol_order)
    pilot_crit = pilot_crit.sort_values(["o1", "o2", "seq"]).drop(columns=["o1", "o2"])
    pilot_crit.to_json(PILOT / "pilot_criteria.jsonl", orient="records", lines=True, force_ascii=False)
    meta = sel[["nct_id", "brief_title", "conditions", "diseases", "disease", "sex", "min_age_years",
                "max_age_years", "min_age_raw", "max_age_raw"]].copy()
    meta["conditions"] = meta.conditions.map(list)
    meta.to_json(PILOT / "pilot_trials_meta.jsonl", orient="records", lines=True, force_ascii=False)
    pilot_hashes = set(pilot_crit.text_hash)

    # cancer comparison sample: 150 distinct hashes from the three cancer subsets
    rng = random.Random(SEED)
    canc_trials = trials[trials.diseases.map(lambda d: any(x in CANCERS for x in d))]
    cc = crit_all[crit_all.nct_id.isin(canc_trials.nct_id) & ~crit_all.text_hash.isin(pilot_hashes)]
    first = cc.drop_duplicates("text_hash")
    hashes = sorted(first.text_hash)
    pick = set(rng.sample(hashes, 150))
    canc = first[first.text_hash.isin(pick)]
    canc.to_json(PILOT / "cancer_sample.jsonl", orient="records", lines=True, force_ascii=False)

    # dev set: 32 criteria of other five-disease trials + 8 cancer criteria, none in pilot or cancer sample
    five_trials = trials[trials.diseases.map(lambda d: any(x in FIVE for x in d)) & ~trials.nct_id.isin(sel.nct_id)]
    fc = crit_all[crit_all.nct_id.isin(five_trials.nct_id) & ~crit_all.text_hash.isin(pilot_hashes | pick)]
    fc = fc.drop_duplicates("text_hash")
    dev_h = rng.sample(sorted(fc.text_hash), 32)
    cc2 = first[~first.text_hash.isin(pick)]
    dev_h += rng.sample(sorted(cc2.text_hash), 8)
    dev = pd.concat([fc[fc.text_hash.isin(dev_h)], cc2[cc2.text_hash.isin(dev_h)]])
    dev.to_json(DEV / "dev_set.jsonl", orient="records", lines=True, force_ascii=False)
    tinfo = trials.set_index("nct_id")
    (RULES / "trial_context.json").write_text(json.dumps({
        n: {"title": tinfo.at[n, "brief_title"], "conditions": [str(x) for x in (tinfo.at[n, "conditions"] if tinfo.at[n, "conditions"] is not None else [])],
            "diseases": list(tinfo.at[n, "diseases"])}
        for n in set(pilot_crit.nct_id) | set(canc.nct_id) | set(dev.nct_id)}, ensure_ascii=False), encoding="utf-8")
    log(f"pilot trials {len(sel)} ({sel.disease.value_counts().to_dict()}), pilot criteria rows {len(pilot_crit)}, "
        f"distinct hashes {len(pilot_hashes)}; cancer sample {len(canc)}; dev {len(dev)}")


HARD_CASE_PATTERNS = [
    r"maintenance h(a)?emodialysis|chronic hemodialysis|on dialysis", r"hospitali[sz]", r"exacerbation",
    r"insulin, anti-obesity", r"HIV infection or who test", r"eGFR >15", r"FEV1/ ?FVC < 0\.7", r"< 60",
    r"urinary tract infection or", r"Current dialysis or kidney", r"Postpartum", r"breastfeeding|lactat",
    r"informed consent", r"willing", r"Black race", r"months of age|years \(prior to", r"at least (2|two)",
    r"emergency", r"Non-smokers", r"any active infection",
]


def cmd_select_v2(args) -> None:
    """v2 uses the same pilot trials, criteria and cancer sample as v1; adds a dev set with the hard cases
    from the v1 pilot note and a 200-criterion stability subset."""
    import re
    import shutil
    src = RULES / "pilot"
    PILOT.mkdir(parents=True, exist_ok=True)
    DEV.mkdir(parents=True, exist_ok=True)
    for f in ("pilot_criteria.jsonl", "pilot_trials_meta.jsonl", "cancer_sample.jsonl"):
        shutil.copyfile(src / f, PILOT / f)
    crit = _read_jsonl(PILOT / "pilot_criteria.jsonl") + _read_jsonl(PILOT / "cancer_sample.jsonl")
    first = {}
    for r in crit:
        first.setdefault(r["text_hash"], r)
    hard, seen = [], set()
    for pat in HARD_CASE_PATTERNS:
        for h, r in sorted(first.items()):
            if h not in seen and re.search(pat, r["text"], re.I):
                hard.append(r)
                seen.add(h)
                break
    v1dev = [r for r in _read_jsonl(RULES / "dev" / "dev_set.jsonl") if r["text_hash"] not in seen]
    rng = random.Random(SEED + 2)
    extra = rng.sample(v1dev, max(0, 40 - len(hard)))
    with (DEV / "dev_set.jsonl").open("w", encoding="utf-8") as f:
        for r in hard + extra:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    pil = {}
    for r in _read_jsonl(PILOT / "pilot_criteria.jsonl"):
        pil.setdefault(r["text_hash"], r)
    stab = rng.sample(sorted(pil), 200)
    with (PILOT / "stability_set.jsonl").open("w", encoding="utf-8") as f:
        for h in stab:
            f.write(json.dumps(pil[h], ensure_ascii=False) + "\n")
    log(f"v2 selection copied; dev {len(hard) + len(extra)} ({len(hard)} hard cases from the pilot); stability 200")

COUNT_RE = (r"(no more than|not more than|at most|fewer than|less than|more than|greater than|>=?|≥|<=?|≤|at least|"
            r"maximum of|minimum of|up to)\s*(\d+|one|two|three|four|five)\s*(\(\d+\)\s*)?"
            r"(or more\s*)?(times|episodes?|exacerbations?|hospitali[sz]ations?|admissions?|visits?|"
            r"courses?|attacks?|events?|bursts?|flares?|infections?)")
HOSP_RE = (r"currently hospitali[sz]ed|currently (admitted|an inpatient|in hospital)|hospitali[sz]ed at (the time|screening)"
           r"|admitted (to (the )?hospital )?at (the time of )?(screening|enrol?ment|randomi[sz]ation)|inpatient at"
           r"|hospitali[sz]ation|hospitali[sz]ed|admission")


def cmd_select_a(args) -> None:
    """Scope A work list: every criterion of the five-disease trials (interventional, recruiting, strict
    matching of jobs/03) + 50 random trials per cancer; a ~300-criterion check set."""
    import re

    PILOT.mkdir(parents=True, exist_ok=True)
    trials = load_recruiting_trials(PROC / "trials")
    crit_all = load_criteria(PROC / "criteria", trials.nct_id)
    five = trials[trials.diseases.map(lambda d: any(x in FIVE for x in d))].copy()
    five["disease"] = five.diseases.map(lambda d: next(x for x in FIVE if x in d))
    rows5 = crit_all[crit_all.nct_id.isin(five.nct_id)].copy()
    order = {n: i for i, n in enumerate(sorted(five.nct_id))}
    pol = {"inclusion": 0, "exclusion": 1, "unknown": 2}
    rows5["o1"], rows5["o2"] = rows5.nct_id.map(order), rows5.polarity.map(pol)
    rows5 = rows5.sort_values(["o1", "o2", "seq"]).drop(columns=["o1", "o2"])
    rows5.to_json(PILOT / "pilot_criteria.jsonl", orient="records", lines=True, force_ascii=False)
    cols = ["nct_id", "brief_title", "conditions", "diseases", "disease", "sex", "min_age_years", "max_age_years",
            "min_age_raw", "max_age_raw"]
    m5 = five[cols].copy()
    m5["conditions"] = m5.conditions.map(lambda c: [str(x) for x in (c if c is not None else [])])
    m5["diseases"] = m5.diseases.map(list)
    m5.to_json(PILOT / "pilot_trials_meta.jsonl", orient="records", lines=True, force_ascii=False)
    summary = {"five": {}, "cancer_sample": {}}
    with_rows = set(rows5.nct_id)
    for d in FIVE:
        ids = set(five.nct_id[five.diseases.map(lambda x: d in x)])
        r = rows5[rows5.nct_id.isin(ids)]
        summary["five"][d] = {"trials": len(ids), "trials_with_criteria": len(ids & with_rows), "rows": len(r),
                              "distinct": int(r.text_hash.nunique())}
    summary["five"]["union"] = {"trials": len(five), "trials_with_criteria": len(with_rows), "rows": len(rows5),
                                "distinct": int(rows5.text_hash.nunique())}
    # cancer sample: 50 trials per cancer, not in the five-disease set, no trial twice
    rng = random.Random(SEED)
    taken = set(five.nct_id)
    picks = []
    counts = crit_all.groupby("nct_id").size().to_dict()
    for c in CANCERS:
        pool = sorted(n for n, ds_ in zip(trials.nct_id, trials.diseases)
                      if c in ds_ and n not in taken and counts.get(n, 0) > 0)
        pick = sorted(rng.sample(pool, 50))
        picks += [(n, c) for n in pick]
        taken |= set(pick)
    tag = dict(picks)
    canc = trials[trials.nct_id.isin(tag)].copy()
    canc["disease"] = canc.nct_id.map(tag)
    rowsc = crit_all[crit_all.nct_id.isin(tag)].sort_values(["nct_id", "polarity", "seq"])
    rowsc.to_json(PILOT / "cancer_sample.jsonl", orient="records", lines=True, force_ascii=False)
    mc = canc[cols].copy()
    mc["conditions"] = mc.conditions.map(lambda c: [str(x) for x in (c if c is not None else [])])
    mc["diseases"] = mc.diseases.map(list)
    mc.to_json(PILOT / "cancer_trials_meta.jsonl", orient="records", lines=True, force_ascii=False)
    h5 = set(rows5.text_hash)
    for c in CANCERS:
        r = rowsc[rowsc.nct_id.isin([n for n, cc in picks if cc == c])]
        summary["cancer_sample"][c] = {"trials": 50, "rows": len(r), "distinct": int(r.text_hash.nunique())}
    summary["cancer_sample"]["union"] = {"trials": len(tag), "rows": len(rowsc),
                                         "distinct": int(rowsc.text_hash.nunique()),
                                         "distinct_not_in_five": int(len(set(rowsc.text_hash) - h5))}
    allh = h5 | set(rowsc.text_hash)
    summary["work_list_distinct_texts"] = len(allh)
    tinfo = trials.set_index("nct_id")
    ctx = {n: {"title": tinfo.at[n, "brief_title"],
               "conditions": [str(x) for x in (tinfo.at[n, "conditions"] if tinfo.at[n, "conditions"] is not None else [])],
               "diseases": list(tinfo.at[n, "diseases"])} for n in set(rows5.nct_id) | set(rowsc.nct_id)}
    (PILOT / "trial_context.json").write_text(json.dumps(ctx, ensure_ascii=False), encoding="utf-8")
    # check set: pilot overlap (60) + every count-limit / hospitalisation text + random fill to 300
    first = rows5.drop_duplicates("text_hash")
    pv2 = {json.loads(x)["text_hash"]: 1 for x in (RULES / "pilot_v2" / "converted.jsonl").read_text(
        encoding="utf-8").splitlines() if x.strip()}
    cre, hre = re.compile(COUNT_RE, re.I), re.compile(HOSP_RE, re.I)
    special = first[first.text.map(lambda t: bool(cre.search(t) or hre.search(t)))]
    summary["check_special_matches"] = len(special)
    over = first[first.text_hash.isin(pv2)]
    chk = list(rng.sample(sorted(over.text_hash), min(60, len(over))))
    sp = sorted(special.text_hash)
    chk += rng.sample(sp, min(args.special_cap, len(sp)))
    rest = sorted(set(first.text_hash) - set(chk))
    chk += rng.sample(rest, max(0, args.check_n - len(set(chk))))
    chk = list(dict.fromkeys(chk))
    first[first.text_hash.isin(chk)].to_json(PILOT / "check_set.jsonl", orient="records", lines=True,
                                             force_ascii=False)
    summary["check_set"] = {"n": len(chk), "pilot_overlap": len(set(chk) & set(pv2)),
                            "count_or_hospital": len(set(chk) & set(sp))}
    (PILOT / "selection.json").write_text(json.dumps(summary, indent=1), encoding="utf-8")
    log(json.dumps(summary, indent=1))


def _read_jsonl(p: Path) -> list[dict]:
    return [json.loads(x) for x in p.read_text(encoding="utf-8").splitlines() if x.strip()]


def work_items(which: str) -> list[WorkItem]:
    ctx = json.loads(CONTEXT.read_text(encoding="utf-8"))
    rows = {"pilot": PILOT / "pilot_criteria.jsonl", "cancer": PILOT / "cancer_sample.jsonl",
            "dev": DEV / "dev_set.jsonl", "stability": PILOT / "stability_set.jsonl",
            "check": PILOT / "check_set.jsonl"}[which]
    seen, out = set(), []
    for r in _read_jsonl(rows):
        if r["text_hash"] in seen:
            continue
        seen.add(r["text_hash"])
        c = ctx[r["nct_id"]]
        tags = [which] + ([d for d in c["diseases"]] if which not in ("pilot", "stability") else [])
        out.append(WorkItem(r["text_hash"], r["text"], r["polarity"], r["nct_id"], c["title"] or "",
                            c["conditions"], tags))
    return out


def run_config(args, sys_text: str) -> RunConfig:
    st = json.loads(CAT_STATS.read_text(encoding="utf-8"))
    return RunConfig(model=args.model, system_text=sys_text, prefix_tokens=st.get("system_prompt_tokens", 20000),
                     per_request=args.per_request, max_tokens=args.max_tokens, thinking=args.thinking,
                     effort=args.effort, ttl=args.ttl, workers=args.workers,
                     purpose=f"convert{'3' if V3 else '2' if V2 else ''}:{args.set}", v2=V2, prompt_version=PROMPT_V)


# ---------------------------------------------------------------------------------------------- convert
def cmd_convert(args) -> None:
    cat = Catalogue.load(CAT_JSON)
    sys_text = SYSTEM_PROMPT(cat.render(RENDER))
    items = work_items(args.set)
    if args.limit:
        items = items[: args.limit]
    out = Path(args.out) if args.out else (
        DEV / f"converted_{PROMPT_V}_{args.thinking}.jsonl" if args.set == "dev" else
        PILOT / "stability_rerun.jsonl" if args.set == "stability" else
        PILOT / "check_converted.jsonl" if args.set == "check" else PILOT / "converted.jsonl")
    guard = SpendGuard(LEDGER, args.max_usd)
    log(f"set={args.set} items={len(items)} mode={args.mode} out={out} ledger_total=${guard.total():.4f} "
        f"limit=${args.max_usd}")
    conv = Converter(cat, run_config(args, sys_text), guard, out, make_client, log=log)
    try:
        if args.mode == "ordinary":
            conv.run_ordinary(items)
        elif args.mode == "pipelined":
            conv.run_batch_pipelined(items, PILOT / f"batches_{args.set}.json", poll_s=args.poll,
                                     max_requests=args.max_requests_per_batch, max_inflight=args.max_inflight)
        else:
            conv.run_batch(items, PILOT / "batches.json" if args.set != "dev" else DEV / "batches.json",
                           poll_s=args.poll)
    finally:
        log(f"stats {conv.stats}; ledger total ${guard.total():.4f}")


# ---------------------------------------------------------------------------------------------- assemble
def cmd_assemble(args) -> None:
    """criteria_rules.jsonl (+ trials.json). Written to a temporary name and renamed only when every
    record of the 100 trials is converted and passes the validator (the replay reads the file)."""
    import os

    from ctm.rules import has_opaque, parse_criterion, validate_criterion

    conv = read_done(PILOT / "converted.jsonl")
    cancer = getattr(args, "sample", "five") == "cancer"
    crit = _read_jsonl(PILOT / ("cancer_sample.jsonl" if cancer else "pilot_criteria.jsonl"))
    meta = {m["nct_id"]: m for m in _read_jsonl(PILOT / ("cancer_trials_meta.jsonl" if cancer else "pilot_trials_meta.jsonl"))}
    rules_name = "criteria_rules_cancer_sample" if cancer else "criteria_rules"
    trials_name = "trials_cancer_sample" if cancer else "trials"
    statuses = ("rule", "text", "unobservable", "human", "not_patient")
    n_bad, missing = 0, 0
    by_trial: dict[str, Counter] = defaultdict(Counter)
    lines = []
    for r in crit:
        c = conv.get(r["text_hash"])
        if c is None:
            missing += 1
            continue
        rec = {"criterion_id": r["criterion_id"], "nct_id": r["nct_id"], "polarity": r["polarity"],
               "text": r["text"], "status": c["status"]}
        if c["status"] == "rule":
            rec["expr"] = c["expr"]
        elif c["status"] == "text":
            rec["text_depends_on"] = c["text_depends_on"] or ["*"]
        if V2:
            rec["format_version"] = "1.1"
        rec["meta"] = {"text_hash": r["text_hash"], "model": c["model"], "prompt_version": c["prompt_version"],
                       "catalogue_version": c["catalogue_version"], "reason": c["reason"],
                       "missing_concepts": c["missing_concepts"], "fallback": c["fallback"]}
        if V2:
            rec["meta"]["opaque"] = c.get("opaque", [])
        errs = validate_criterion(rec)
        if errs:
            n_bad += 1
            log(f"INVALID {r['criterion_id']}: {errs[:3]}")
            continue
        lines.append(json.dumps(rec, ensure_ascii=False))
        by_trial[r["nct_id"]][c["status"]] += 1
        if c["status"] == "rule" and has_opaque(parse_criterion(rec)):
            by_trial[r["nct_id"]]["partial_rule"] += 1
    if missing or n_bad:
        log(f"NOT written: {missing} rows not converted, {n_bad} invalid")
        raise SystemExit(1)
    out = PILOT / f"{rules_name}.jsonl"
    tmp = PILOT / f"{rules_name}.jsonl.tmp"
    tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    os.replace(tmp, out)
    trials = []
    for n, m in meta.items():
        cnt = by_trial[n]
        trials.append({"nct_id": n, "title": m["brief_title"], "conditions": m["conditions"],
                       "disease": m["disease"], "diseases": m["diseases"], "min_age_years": m["min_age_years"],
                       "max_age_years": m["max_age_years"], "sex": m["sex"],
                       "n_criteria": sum(cnt[s] for s in statuses),
                       "n_by_status": {s: cnt.get(s, 0) for s in statuses if V2 or s != "human"},
                       **({"n_partial_rules": cnt.get("partial_rule", 0)} if V2 else {})})
    trials.sort(key=lambda t: (t["disease"], t["nct_id"]))
    tmp = PILOT / f"{trials_name}.json.tmp"
    tmp.write_text(json.dumps(trials, indent=1, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, PILOT / f"{trials_name}.json")
    log(f"{rules_name}.jsonl written atomically: {len(lines)} records, all valid; {trials_name}.json {len(trials)} trials")


# ---------------------------------------------------------------------------------------------- stats
def cmd_stats(args) -> None:
    from ctm.convert.checks import conversion_stats, v2_extras
    if V3:
        cs = json.loads(CAT_STATS.read_text(encoding="utf-8"))
        st = conversion_stats(PILOT, LEDGER, since=args.since, prefix="convert3:",
                              prefix_tokens=cs.get("system_prompt_tokens", 21901))
        st["v2"] = v2_extras(PILOT, RULES / "pilot_v2")
    elif V2:
        cs = json.loads(CAT_STATS.read_text(encoding="utf-8"))
        st = conversion_stats(PILOT, LEDGER, since=args.since, prefix="convert2:",
                              prefix_tokens=cs.get("system_prompt_tokens", 20000))
        st["v2"] = v2_extras(PILOT, RULES / "pilot")
    else:
        st = conversion_stats(PILOT, LEDGER)
    (PILOT / "stats.json").write_text(json.dumps(st, indent=1, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(st, indent=1, ensure_ascii=False)[:6000])


def cmd_sanity(args) -> None:
    from ctm.convert.checks import execution_sanity
    st = execution_sanity(PILOT, PROC, n_patients=args.n, seed=SEED, as_of=args.as_of)
    (PILOT / "sanity.json").write_text(json.dumps(st, indent=1, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(st["summary"], indent=1))


def cmd_second_look(args) -> None:
    from ctm.convert.checks import second_look
    guard = SpendGuard(LEDGER, args.max_usd)
    st = second_look(PILOT, args.n, SEED, guard, make_client, args.model, log, v2=V2)
    (PILOT / "second_look.json").write_text(json.dumps(st, indent=1, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(st["summary"], indent=1))


def cmd_local_status(args) -> None:
    from ctm.convert.checks import local_status
    st = local_status(PILOT, args.ollama_url, args.ollama_model, log, limit=args.limit)
    (PILOT / "local_status.json").write_text(json.dumps(st, indent=1, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(st["summary"], indent=1))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", default=DEFAULT_MODEL)
    ap.add_argument("--v2", action="store_true", help="converter v2 / rule format v1.1 (writes rules/pilot_v2)")
    ap.add_argument("--v3", action="store_true", help="converter v3, full scope A (writes rules/full_a)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("catalogue")
    p.add_argument("--no-count", action="store_true", help="skip the (free) count_tokens call")
    sub.add_parser("select")
    sub.add_parser("select-v2")
    p = sub.add_parser("select-a")
    p.add_argument("--check-n", type=int, default=300)
    p.add_argument("--special-cap", type=int, default=150)
    p = sub.add_parser("convert")
    p.add_argument("--set", choices=["dev", "pilot", "cancer", "stability", "check"], required=True)
    p.add_argument("--mode", choices=["ordinary", "batch", "pipelined"], default="ordinary")
    p.add_argument("--max-requests-per-batch", type=int, default=400)
    p.add_argument("--max-inflight", type=int, default=4)
    p.add_argument("--max-usd", type=float, required=True)
    p.add_argument("--per-request", type=int, default=10)
    p.add_argument("--max-tokens", type=int, default=8000)
    p.add_argument("--thinking", choices=["off", "adaptive"], default="off")
    p.add_argument("--effort", default="low")
    p.add_argument("--ttl", choices=["5m", "1h"], default="5m")
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--limit", type=int, default=0)
    p.add_argument("--poll", type=float, default=30.0)
    p.add_argument("--out", default=None)
    pa = sub.add_parser("assemble")
    pa.add_argument("--sample", choices=("five", "cancer"), default="five",
                    help="v3: five-disease rows (default) or the cancer sample (separate files)")
    p = sub.add_parser("stats")
    p.add_argument("--since", default="2026-11-24T17:10:30", help="ledger rows of the final prompt start here")
    p = sub.add_parser("sanity")
    p.add_argument("--n", type=int, default=2000)
    p.add_argument("--as-of", default="2026-11-01T00:00:00Z")
    p = sub.add_parser("second-look")
    p.add_argument("--n", type=int, default=100)
    p.add_argument("--max-usd", type=float, required=True)
    p = sub.add_parser("local-status")
    p.add_argument("--ollama-url", default="http://localhost:11434/v1")
    p.add_argument("--ollama-model", default="qwen3-8b-ctm")
    p.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()
    if args.v2:
        use_v2()
    if args.v3:
        use_v3()
    {"catalogue": cmd_catalogue, "select": cmd_select, "select-v2": cmd_select_v2, "select-a": cmd_select_a, "convert": cmd_convert, "assemble": cmd_assemble,
     "stats": cmd_stats, "sanity": cmd_sanity, "second-look": cmd_second_look,
     "local-status": cmd_local_status}[args.cmd](args)


if __name__ == "__main__":
    main()
