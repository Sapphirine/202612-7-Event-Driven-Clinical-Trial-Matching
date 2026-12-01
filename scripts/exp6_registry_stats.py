"""Experiment 6, aggregation pass: who is excluded, registry-wide (host Python, streamed; no Spark).

    .venv\\Scripts\\python.exe scripts\\run_capped.py --max-gb 6 -- .venv\\Scripts\\python.exe scripts\\exp6_registry_stats.py

Inputs : data/processed/trials/ (613,368 trials), data/processed/criteria/ (7,464,625 rows, read in batches),
         data/processed/stats/job03_stats.json (focus-disease rule), data/processed/rules/full_a/criteria_rules.jsonl
Outputs: data/processed/stats/exp6/*.csv, exp6_summary.json, and the two hand-check samples
         (handcheck_populations_sample.csv, handcheck_thresholds_sample.csv; seed 6893).

Definitions (also written into exp6_summary.json):
* Year = ``first_post_year`` (first posting on ClinicalTrials.gov). 2026 is a partial year (snapshot 2026-11-24).
* Age: interventional trials minus purely paediatric ones (upper age limit < 18), as in jobs/03_registry_stats.py.
* Populations: interventional trials with at least one exclusion-polarity criterion row are the denominator; a
  trial counts for a population when at least one of its exclusion rows matches the keyword rule in
  ``ctm.analysis.populations``.
* Thresholds: lab atoms with numeric bounds in the converted rules of the five chronic diseases (``ctm.analysis
  .thresholds``); counted once per (trial, lab, side, value).
"""

from __future__ import annotations

import argparse
import heapq
import json
import os
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

for _v in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ.setdefault(_v, "8")

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.compute as pc  # noqa: E402
import pyarrow.dataset as ds  # noqa: E402

from ctm.analysis.conditions import PERIODS, focus_matcher, period_of  # noqa: E402
from ctm.analysis.populations import POPULATIONS, arrow_match, sample_key  # noqa: E402
from ctm.analysis.thresholds import lab_limits  # noqa: E402
from ctm.analysis.translatable import iter_jsonl  # noqa: E402

PROC = REPO / "data" / "processed"
OUT = PROC / "stats" / "exp6"
SEED = 6893
N_SAMPLE_PER_POP = 30
N_SAMPLE_THRESH = 100


def load_trials() -> pd.DataFrame:
    d = ds.dataset(PROC / "trials", format="parquet")
    n = d.count_rows()
    cols = ["nct_id", "study_type", "first_post_year", "max_age_years", "conditions", "condition_mesh_terms"]
    parts = []
    for b in d.to_batches(columns=cols, batch_size=100_000):
        parts.append(b.to_pandas())
    t = pd.concat(parts, ignore_index=True)
    assert len(t) == n, (len(t), n)
    focus_rule = json.loads((PROC / "stats" / "job03_stats.json").read_text(encoding="utf-8"))["focus_rule"]
    f = focus_matcher(focus_rule)
    hits = [f(c, m) for c, m in zip(t["conditions"], t["condition_mesh_terms"])]
    for name in focus_rule:
        t[name] = [name in h for h in hits]
    t = t.drop(columns=["conditions", "condition_mesh_terms"])
    t["period"] = [period_of(y) if pd.notna(y) else None for y in t["first_post_year"]]
    return t, list(focus_rule)


def age_tables(t: pd.DataFrame, diseases: list[str]) -> dict:
    iv = t[t["study_type"] == "INTERVENTIONAL"]
    adult = iv[iv["max_age_years"].isna() | (iv["max_age_years"] >= 18)].copy()
    adult["has_upper"] = adult["max_age_years"].notna()
    adult["le65"] = adult["max_age_years"] <= 65
    adult["le75"] = adult["max_age_years"] <= 75

    def agg(df, keys):
        g = df.groupby(keys, dropna=True).agg(trials=("nct_id", "size"), n_upper=("has_upper", "sum"),
                                              n_le65=("le65", "sum"), n_le75=("le75", "sum")).reset_index()
        for c in ("upper", "le65", "le75"):
            g[f"share_{c}"] = (g[f"n_{c}"] / g["trials"]).round(4)
        return g

    by_year = agg(adult, ["first_post_year"])
    by_year.to_csv(OUT / "age_by_year_adult.csv", index=False)
    rows_y, rows_p = [], []
    for d in diseases:
        sub = adult[adult[d]]
        a = agg(sub, ["first_post_year"]); a.insert(0, "disease", d); rows_y.append(a)
        b = agg(sub, ["period"]); b.insert(0, "disease", d); rows_p.append(b)
    allp = agg(adult, ["period"]); allp.insert(0, "disease", "all_adult_interventional")
    pd.concat(rows_y).to_csv(OUT / "age_by_disease_year_adult.csv", index=False)
    pd.concat([allp] + rows_p).to_csv(OUT / "age_by_disease_period_adult.csv", index=False)
    vals = adult[adult["has_upper"]].copy()
    vals["limit_years"] = vals["max_age_years"].round().astype(int)
    vc = vals.groupby(["period", "limit_years"]).size().rename("trials").reset_index()
    vc.to_csv(OUT / "age_limit_values_adult.csv", index=False)
    # cross-check against the Spark job's table
    old = pd.read_csv(PROC / "stats" / "age_upper_limit_by_year_adult_trials.csv")
    m = old.merge(by_year, on="first_post_year", suffixes=("_spark", "_host"))
    check = {
        "years_compared": int(len(m)),
        "trials_equal": bool((m["trials_spark"] == m["trials_host"]).all()),
        "max_abs_diff_share_any_upper": float((m["share_any_upper"] - m["share_upper"]).abs().max()),
        "max_abs_diff_share_le_75": float((m["share_upper_le_75"] - m["share_le75"]).abs().max()),
    }
    return {"adult_trials": int(len(adult)), "adult_trials_with_year": int(adult["first_post_year"].notna().sum()),
            "check_vs_job03": check}


def population_pass(t: pd.DataFrame, batch_size: int) -> dict:
    iv = t[(t["study_type"] == "INTERVENTIONAL") & t["first_post_year"].notna()]
    iv_ids = pa.array(iv["nct_id"].tolist())
    d = ds.dataset(PROC / "criteria", format="parquet")
    n_total = d.count_rows()
    exc_trials: list[np.ndarray] = []
    hit_trials: dict[str, list[np.ndarray]] = {p: [] for p in POPULATIONS}
    hit_rows = Counter()
    heaps: dict[str, list] = {p: [] for p in POPULATIONS}
    n_seen = n_exc = 0
    for b in d.to_batches(columns=["criterion_id", "nct_id", "polarity", "text"], batch_size=batch_size):
        n_seen += b.num_rows
        mask = pc.and_(pc.equal(b.column("polarity"), "exclusion"), pc.is_in(b.column("nct_id"), value_set=iv_ids))
        e = b.filter(mask)
        if e.num_rows == 0:
            continue
        n_exc += e.num_rows
        exc_trials.append(np.unique(e.column("nct_id").to_numpy(zero_copy_only=False)))
        for name, pop in POPULATIONS.items():
            m = arrow_match(e.column("text"), pop)
            h = e.filter(m)
            if h.num_rows == 0:
                continue
            hit_rows[name] += h.num_rows
            hit_trials[name].append(np.unique(h.column("nct_id").to_numpy(zero_copy_only=False)))
            heap = heaps[name]
            for cid, nid, txt in zip(h.column("criterion_id").to_pylist(), h.column("nct_id").to_pylist(),
                                     h.column("text").to_pylist()):
                k = sample_key(SEED, name, cid)
                item = (-k, cid, nid, txt)
                if len(heap) < N_SAMPLE_PER_POP:
                    heapq.heappush(heap, item)
                elif item > heap[0]:
                    heapq.heapreplace(heap, item)
    assert n_seen == n_total, (n_seen, n_total)
    exc_set = set(np.unique(np.concatenate(exc_trials)).tolist())
    pop_sets = {p: set(np.unique(np.concatenate(v)).tolist()) if v else set() for p, v in hit_trials.items()}

    den = iv[iv["nct_id"].isin(exc_set)].copy()
    for p, s in pop_sets.items():
        den[p] = den["nct_id"].isin(s)
    pops = list(POPULATIONS)
    by_year = den.groupby("first_post_year").agg(trials=("nct_id", "size"), **{f"n_{p}": (p, "sum") for p in pops})
    all_iv_year = iv.groupby("first_post_year").size().rename("interventional_trials")
    by_year = by_year.join(all_iv_year).reset_index()
    for p in pops:
        by_year[f"share_{p}"] = (by_year[f"n_{p}"] / by_year["trials"]).round(4)
    by_year.to_csv(OUT / "populations_by_year.csv", index=False)
    diseases = [c for c in t.columns if c not in ("nct_id", "study_type", "first_post_year", "max_age_years", "period")]
    rows = []
    for dname in ["all"] + diseases:
        sub = den if dname == "all" else den[den[dname]]
        for key, g in [("period", sub.groupby("period")), ("year", sub.groupby("first_post_year"))]:
            for val, gg in g:
                r = {"disease": dname, "by": key, "value": val, "trials": len(gg)}
                for p in pops:
                    r[f"n_{p}"] = int(gg[p].sum())
                rows.append(r)
    pd.DataFrame(rows).to_csv(OUT / "populations_by_disease.csv", index=False)

    sample = []
    for name, heap in heaps.items():
        for negk, cid, nid, txt in sorted(heap, reverse=True):
            sample.append({"population": name, "criterion_id": cid, "nct_id": nid, "sample_key": -negk, "text": txt})
    pd.DataFrame(sample).to_csv(OUT / "handcheck_populations_sample.csv", index=False)
    return {
        "criteria_rows_read": n_seen, "exclusion_rows_in_denominator_trials": n_exc,
        "denominator_trials": int(len(den)), "interventional_trials_with_year": int(len(iv)),
        "matched_exclusion_rows": dict(hit_rows),
        "trials_excluding": {p: int(den[p].sum()) for p in pops},
        "share_trials_excluding": {p: round(float(den[p].mean()), 4) for p in pops},
        "rules": {p: {"match": POPULATIONS[p].match, "drop": POPULATIONS[p].drop} for p in pops},
    }


def thresholds_pass() -> dict:
    rows = []
    for r in iter_jsonl(PROC / "rules" / "full_a" / "criteria_rules.jsonl"):
        for lim in lab_limits(r):
            rows.append({"criterion_id": r["criterion_id"], "nct_id": r["nct_id"], "polarity": r["polarity"],
                         "lab": lim.lab, "side": lim.side, "value": lim.value, "kind": lim.kind,
                         "n_atoms": lim.n_atoms, "text": r["text"]})
    df = pd.DataFrame(rows)
    df.to_csv(OUT / "thresholds_atoms.csv", index=False)
    lim = df[df["kind"] == "limit"].drop_duplicates(["nct_id", "lab", "side", "value"])
    counts = lim.groupby(["lab", "side", "value"]).size().rename("trials").reset_index()
    counts.to_csv(OUT / "thresholds_counts.csv", index=False)
    cand = df[df["kind"] == "limit"].drop_duplicates(["criterion_id", "lab", "side", "value"]).copy()
    cand["sample_key"] = [sample_key(SEED, "threshold", c, l, s, str(v))
                          for c, l, s, v in zip(cand["criterion_id"], cand["lab"], cand["side"], cand["value"])]
    cand.nsmallest(N_SAMPLE_THRESH, "sample_key").to_csv(OUT / "handcheck_thresholds_sample.csv", index=False)
    return {"atoms": int(len(df)), "limits_dedup_trial": int(len(lim)), "band_halves": int((df["kind"] == "band").sum()),
            "trials_with_any_limit": int(lim["nct_id"].nunique()),
            "per_lab_side": {f"{k[0]}:{k[1]}": int(v) for k, v in lim.groupby(["lab", "side"]).size().items()}}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--batch-size", type=int, default=200_000)
    a = ap.parse_args(argv)
    OUT.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    summary: dict = {"seed": SEED, "definitions": __doc__.split("Definitions (also written into exp6_summary.json):")[1].strip()}
    t, diseases = load_trials()
    summary["trials_read"] = int(len(t))
    summary["timing_s"] = {"load_trials": round(time.time() - t0, 1)}
    summary["age"] = age_tables(t, diseases)
    summary["timing_s"]["age"] = round(time.time() - t0, 1)
    summary["thresholds"] = thresholds_pass()
    summary["timing_s"]["thresholds"] = round(time.time() - t0, 1)
    summary["populations"] = population_pass(t, a.batch_size)
    summary["timing_s"]["populations"] = round(time.time() - t0, 1)
    (OUT / "exp6_summary.json").write_text(json.dumps(summary, indent=1, default=str), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ("trials_read", "age", "thresholds", "timing_s")}, indent=1, default=str))
    print(json.dumps({k: v for k, v in summary["populations"].items() if k != "rules"}, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
