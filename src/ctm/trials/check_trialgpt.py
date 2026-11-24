"""Compare our criterion splits with the TrialGPT / TREC criterion texts (host-side, no Spark).

    .venv\\Scripts\\python -m ctm.trials.check_trialgpt          (with PYTHONPATH=src)

Inputs
  data/processed/trials/                                    (job 01 output: current registry text)
  data/raw/eval/trialgpt_criterion_annotations/*.parquet    (1,015 expert-annotated criteria, 103 trials)
  data/raw/eval/trialgpt_github/dataset/trec_202{1,2}/corpus.jsonl  (2021-era trial texts)
Output
  data/processed/stats/splitter_vs_trialgpt.json

How TrialGPT made its criteria: the 2021 corpus text has one item per "\\n\\n" block (the old
XML export flattened nested bullets into separate blocks); TrialGPT split on "\\n\\n" and
dropped blocks that are headings or shorter than 5 characters. We rebuild those lists with the
same rule and match them to our rows after normalisation (normalize_for_hash):
  exact      their item == one of our rows (same trial)
  contained  their item is inside one of our rows (we kept it with its parent / joined lines)
  finer      one or more of our rows are inside their item (we split it further)
  none       no overlap (usually the registry text changed since 2021)
"""
from __future__ import annotations

import json
import re
import random
from collections import Counter
from pathlib import Path

import pandas as pd

from ctm.trials.split import normalize_for_hash, split_study

ROOT = Path(__file__).resolve().parents[3]
EVAL = ROOT / "data" / "raw" / "eval"
OUT = ROOT / "data" / "processed" / "stats" / "splitter_vs_trialgpt.json"


def trialgpt_items(block: str) -> list[str]:
    out = []
    for c in (block or "").split("\n\n"):
        c = c.strip()
        low = c.lower()
        if "inclusion criteria" in low or "exclusion criteria" in low:
            continue
        if len(c) < 5:
            continue
        out.append(c)
    return out


def norm_item(item: str) -> str:
    item = re.sub(r"^\s*(?:\d{1,3}[.)]|[*\-•])\s+", "", item)  # their items keep list numbers
    return normalize_for_hash(item)


def classify(item: str, ours_norm: list[str]) -> str:
    if not isinstance(item, str):
        return "empty"
    n = norm_item(item)
    if not n:
        return "empty"
    if n in ours_norm:
        return "exact"
    padded = [f" {o} " for o in ours_norm]
    if any(f" {n} " in o for o in padded):
        return "contained"
    if any(o and f" {o} " in f" {n} " for o in ours_norm):
        return "finer"
    return "none"


def load_registry(ids: set[str]) -> pd.DataFrame:
    df = pd.read_parquet(
        ROOT / "data" / "processed" / "trials",
        columns=["nct_id", "eligibility_text", "last_update_post_date"],
        filters=[("nct_id", "in", sorted(ids))],
    )
    return df.set_index("nct_id")


def main() -> None:
    res: dict = {}

    # ---------------------------------------------------------------- 1) expert annotations
    ann = pd.read_parquet(next((EVAL / "trialgpt_criterion_annotations").glob("*.parquet")))
    reg = load_registry(set(ann.trial_id))
    ours = {n: split_study(n, reg.at[n, "eligibility_text"]) for n in reg.index}
    kinds, pol_ok, examples = Counter(), Counter(), {"contained": [], "finer": [], "none": []}
    uniq = ann.drop_duplicates(["trial_id", "criterion_type", "criterion_text"])
    for r in uniq.itertuples():
        rows = ours.get(r.trial_id, [])
        norm = [normalize_for_hash(x["text"]) for x in rows]
        k = classify(r.criterion_text, norm)
        kinds[k] += 1
        if k in ("exact", "contained") and isinstance(r.criterion_text, str):
            n = norm_item(r.criterion_text)
            hit = next(x for x, o in zip(rows, norm) if (o == n if k == "exact" else f" {n} " in f" {o} "))
            pol_ok[hit["polarity"] == r.criterion_type] += 1
        if k in examples and len(examples[k]) < 8:
            examples[k].append({"nct": r.trial_id, "theirs": r.criterion_text[:200]})
    total = sum(kinds.values())
    res["annotations"] = {
        "annotation_rows": len(ann),
        "distinct_criteria": total,
        "trials": int(ann.trial_id.nunique()),
        "trials_found_in_registry": len(reg),
        "match_kinds": dict(kinds),
        "share_exact": round(kinds["exact"] / total, 4),
        "share_exact_or_contained": round((kinds["exact"] + kinds["contained"]) / total, 4),
        "polarity_agrees_when_matched": dict((str(k), v) for k, v in pol_ok.items()),
        "examples": examples,
    }
    # weighted by annotation rows (several patients per criterion)
    w = Counter()
    for r in ann.itertuples():
        rows = ours.get(r.trial_id, [])
        w[classify(r.criterion_text, [normalize_for_hash(x["text"]) for x in rows])] += 1
    res["annotations"]["match_kinds_weighted_by_annotation_rows"] = dict(w)

    # ---------------------------------------------------------------- 2) TREC corpus (2021-era texts)
    corpus = {}
    for year in ("2021", "2022"):
        for line in open(EVAL / "trialgpt_github" / "dataset" / f"trec_{year}" / "corpus.jsonl", encoding="utf-8"):
            d = json.loads(line)
            corpus[d["_id"]] = d["metadata"]
    random.seed(6893)
    sample_ids = sorted(random.sample(sorted(corpus), 3000))
    reg2 = load_registry(set(sample_ids))
    stable_cut = pd.Timestamp("2021-01-01").date()

    def run(ids, label):
        kinds, per_trial_equal, n_theirs, n_ours, ours_exact = Counter(), 0, 0, 0, 0
        for n in ids:
            if n not in reg2.index:
                continue
            md = corpus[n]
            theirs = [("inclusion", t) for t in trialgpt_items(md.get("inclusion_criteria"))] + [
                ("exclusion", t) for t in trialgpt_items(md.get("exclusion_criteria"))]
            rows = split_study(n, reg2.at[n, "eligibility_text"])
            norm = [normalize_for_hash(x["text"]) for x in rows]
            theirs_norm = {normalize_for_hash(t) for _, t in theirs}
            for _, t in theirs:
                kinds[classify(t, norm)] += 1
            ours_exact += sum(1 for o in norm if o in theirs_norm)
            n_theirs += len(theirs)
            n_ours += len(rows)
            per_trial_equal += len(theirs) == len(rows)
        tot = sum(kinds.values()) or 1
        trials = sum(1 for n in ids if n in reg2.index)
        return {
            "subset": label,
            "trials": trials,
            "their_items": n_theirs,
            "our_rows": n_ours,
            "their_items_by_match": dict(kinds),
            "share_their_items_exact": round(kinds["exact"] / tot, 4),
            "share_their_items_exact_or_contained": round((kinds["exact"] + kinds["contained"]) / tot, 4),
            "share_our_rows_exactly_theirs": round(ours_exact / max(n_ours, 1), 4),
            "share_trials_same_count": round(per_trial_equal / max(trials, 1), 4),
        }

    stable = [n for n in sample_ids if n in reg2.index and reg2.at[n, "last_update_post_date"] is not None
              and reg2.at[n, "last_update_post_date"] < stable_cut]
    res["trec_corpus_sample"] = [run(sample_ids, "random 3,000 TREC corpus trials"),
                                 run(stable, "same sample, registry record not updated since 2020")]
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(res, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps({k: (v if k != "annotations" else {kk: vv for kk, vv in v.items() if kk != "examples"})
                      for k, v in res.items()}, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
