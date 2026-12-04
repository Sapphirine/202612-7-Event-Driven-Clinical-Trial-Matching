"""Experiment 4: what share of registry criteria our converter would turn into an executable rule.

    .venv\\Scripts\\python.exe scripts\\run_capped.py --max-gb 6 -- .venv\\Scripts\\python.exe scripts\\exp4_translatable.py train
    .venv\\Scripts\\python.exe scripts\\run_capped.py --max-gb 6 -- .venv\\Scripts\\python.exe scripts\\exp4_translatable.py apply
    .venv\\Scripts\\python.exe scripts\\run_capped.py --max-gb 4 -- .venv\\Scripts\\python.exe scripts\\exp4_translatable.py cost
    .venv\\Scripts\\python.exe scripts\\exp4_translatable.py charts

* train : labels = the converter's six-way output for the five chronic diseases (27,331 rows) and the cancer sample
          (2,812 rows) in data/processed/rules/full_a/. TF-IDF (words 1-2 + characters 3-5) + multinomial logistic
          regression. Validation: (A) 5-fold cross-validation on the five diseases with folds by trial
          (StratifiedGroupKFold, groups = nct_id; training texts de-duplicated; test rows reported both in full and
          restricted to texts not seen in training); (B) transfer: trained on all five diseases, tested on the cancer
          rows whose text is not among the five-disease texts; (C) the same cross-validation on five diseases +
          cancer, whose out-of-fold confusion matrix corrects the registry estimate of the final model (trained on
          all labelled rows).
* apply : streams all 7,464,625 criterion rows (pyarrow batches) through both models (final, five-disease-only),
          and aggregates predicted-label counts and mean probabilities overall, per distinct text, per year of first
          posting and per broad MeSH condition group.
* cost  : counted estimate of a paid validation sample (no API call): prices fitted from the measured ledger rows,
          tokens from the measured conversion requests and the registry's real text lengths.
* charts: two figures into docs/figures/ and the corrected estimates with intervals.

Outputs: data/processed/stats/exp4/ (git-ignored, with the figure captions captions_exp4.txt) and
docs/figures/exp4_*.png/svg.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

for _v in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ.setdefault(_v, "8")

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from ctm.analysis.translatable import (  # noqa: E402
    LABELS, adjusted_shares, bootstrap_groups, brier, calibration_table, confusion_rates,
    expected_calibration_error, iter_jsonl, label_of, model_text,
)

PROC = REPO / "data" / "processed"
RULES = PROC / "rules" / "full_a"
OUT = PROC / "stats" / "exp4"
FIG = REPO / "docs" / "figures"
CAPTIONS = OUT / "captions_exp4.txt"    # figure captions (git-ignored); the figures go to docs/figures/
SEED = 6893
K = len(LABELS)
RULE_IDX = [LABELS.index("rule_full"), LABELS.index("rule_partial")]
FULL_IDX = LABELS.index("rule_full")


# ------------------------------------------------------------------------------------------------ data + model
def load_labelled() -> pd.DataFrame:
    rows = []
    for src, path in (("five", RULES / "criteria_rules.jsonl"), ("cancer", RULES / "criteria_rules_cancer_sample.jsonl")):
        for r in iter_jsonl(path):
            rows.append({"source": src, "criterion_id": r["criterion_id"], "nct_id": r["nct_id"],
                         "polarity": r["polarity"], "text": r["text"], "text_hash": r["meta"]["text_hash"],
                         "label": LABELS.index(label_of(r))})
    return pd.DataFrame(rows)


def make_model():
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import FeatureUnion, Pipeline

    feats = FeatureUnion([
        ("word", TfidfVectorizer(ngram_range=(1, 2), min_df=2, sublinear_tf=True, dtype=np.float32,
                                 token_pattern=r"(?u)\b\w+\b|[<>=\u2264\u2265%]+")),
        ("char", TfidfVectorizer(analyzer="char_wb", ngram_range=(3, 5), min_df=3, sublinear_tf=True,
                                 max_features=200_000, dtype=np.float32)),
    ])
    return Pipeline([("tfidf", feats), ("lr", LogisticRegression(C=4.0, max_iter=3000))])


def fit_dedup(df: pd.DataFrame):
    """Fit on one row per (text_hash, polarity): repeated texts are not counted twice."""
    d = df.drop_duplicates(["text_hash", "polarity"])
    m = make_model()
    m.fit([model_text(t, p) for t, p in zip(d["text"], d["polarity"])], d["label"].to_numpy())
    return m


def proba(m, df: pd.DataFrame) -> np.ndarray:
    p = m.predict_proba([model_text(t, pp) for t, pp in zip(df["text"], df["polarity"])])
    out = np.zeros((len(df), K), dtype=np.float64)
    out[:, m.classes_] = p          # classes_ are label indices
    return out


def metrics(y: np.ndarray, p: np.ndarray) -> dict:
    from sklearn.metrics import accuracy_score, f1_score, precision_recall_fscore_support, roc_auc_score

    pred = p.argmax(1)
    pr, rc, f1, sup = precision_recall_fscore_support(y, pred, labels=list(range(K)), zero_division=0)
    yr = np.isin(y, RULE_IDX).astype(int)
    prr = p[:, RULE_IDX].sum(1)
    predr = (prr >= 0.5).astype(int)
    yf = (y == FULL_IDX).astype(int)
    out = {
        "rows": int(len(y)), "accuracy_6class": round(float(accuracy_score(y, pred)), 4),
        "macro_f1_6class": round(float(f1_score(y, pred, average="macro", labels=list(range(K)), zero_division=0)), 4),
        "majority_baseline_accuracy": round(float(np.bincount(y, minlength=K).max() / len(y)), 4),
        "per_class": {LABELS[i]: {"precision": round(float(pr[i]), 3), "recall": round(float(rc[i]), 3),
                                  "f1": round(float(f1[i]), 3), "support": int(sup[i])} for i in range(K)},
        "confusion_counts": np.bincount(y * K + pred, minlength=K * K).reshape(K, K).tolist(),
        "rule_any": {
            "true_share": round(float(yr.mean()), 4), "mean_prob": round(float(prr.mean()), 4),
            "pred_share": round(float(predr.mean()), 4),
            "accuracy": round(float((predr == yr).mean()), 4),
            "precision": round(float(yr[predr == 1].mean()) if predr.sum() else float("nan"), 4),
            "recall": round(float(predr[yr == 1].mean()) if yr.sum() else float("nan"), 4),
            "auroc": round(float(roc_auc_score(yr, prr)), 4) if 0 < yr.sum() < len(yr) else None,
            "brier": round(brier(prr, yr), 4), "ece_10bins": round(expected_calibration_error(prr, yr), 4),
            "calibration": calibration_table(prr, yr),
        },
        "rule_full": {"true_share": round(float(yf.mean()), 4), "mean_prob": round(float(p[:, FULL_IDX].mean()), 4),
                      "auroc": round(float(roc_auc_score(yf, p[:, FULL_IDX])), 4) if 0 < yf.sum() < len(yf) else None,
                      "ece_10bins": round(expected_calibration_error(p[:, FULL_IDX], yf), 4)},
    }
    return out


def grouped_cv(df: pd.DataFrame, tag: str) -> tuple[pd.DataFrame, dict]:
    from sklearn.model_selection import StratifiedGroupKFold

    cv = StratifiedGroupKFold(n_splits=5, shuffle=True, random_state=SEED)
    oof = np.zeros((len(df), K))
    seen = np.zeros(len(df), dtype=bool)
    fold = np.zeros(len(df), dtype=int)
    for f, (tr, te) in enumerate(cv.split(df, df["label"], groups=df["nct_id"])):
        t0 = time.time()
        m = fit_dedup(df.iloc[tr])
        oof[te] = proba(m, df.iloc[te])
        seen[te] = df["text_hash"].iloc[te].isin(set(df["text_hash"].iloc[tr])).to_numpy()
        fold[te] = f
        assert not set(df["nct_id"].iloc[tr]) & set(df["nct_id"].iloc[te])
        print(f"[{tag}] fold {f}: train {len(tr)} test {len(te)} ({time.time() - t0:.0f} s)", flush=True)
    res = df[["source", "criterion_id", "nct_id", "text_hash", "polarity", "label"]].copy()
    res["fold"] = fold
    res["seen_in_train"] = seen
    for i, lab in enumerate(LABELS):
        res[f"p_{lab}"] = oof[:, i]
    y = df["label"].to_numpy()
    rep = {"all_test_rows": metrics(y, oof), "unseen_text_rows": metrics(y[~seen], oof[~seen]),
           "share_test_rows_seen_in_train": round(float(seen.mean()), 4)}
    return res, rep


def cmd_train(a) -> int:
    import joblib

    OUT.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    df = load_labelled()
    five = df[df["source"] == "five"].reset_index(drop=True)
    canc = df[df["source"] == "cancer"].reset_index(drop=True)
    report: dict = {"seed": SEED, "labels": LABELS,
                    "training_set": {
                        "five_rows": int(len(five)), "five_trials": int(five["nct_id"].nunique()),
                        "five_distinct_texts": int(five["text_hash"].nunique()),
                        "cancer_rows": int(len(canc)), "cancer_trials": int(canc["nct_id"].nunique()),
                        "cancer_distinct_texts": int(canc["text_hash"].nunique()),
                        "five_label_shares": {LABELS[i]: round(float(v), 4) for i, v in
                                              enumerate(np.bincount(five["label"], minlength=K) / len(five))},
                        "cancer_label_shares": {LABELS[i]: round(float(v), 4) for i, v in
                                                enumerate(np.bincount(canc["label"], minlength=K) / len(canc))}}}
    # consistency: one label per distinct (text, polarity)
    nlab = df.groupby(["text_hash", "polarity"])["label"].nunique()
    report["training_set"]["texts_with_conflicting_labels"] = int((nlab > 1).sum())

    oof_a, report["A_cv_five"] = grouped_cv(five, "A")
    oof_a.to_parquet(OUT / "oof_A_five.parquet", index=False)

    m_five = fit_dedup(five)
    unseen = ~canc["text_hash"].isin(set(five["text_hash"]))
    pc_ = proba(m_five, canc)
    report["B_transfer_cancer"] = {"all_cancer_rows": metrics(canc["label"].to_numpy(), pc_),
                                   "unseen_text_rows": metrics(canc["label"].to_numpy()[unseen.to_numpy()],
                                                               pc_[unseen.to_numpy()])}
    tb = canc[["criterion_id", "nct_id", "text_hash", "polarity", "label"]].copy()
    tb["unseen"] = unseen.to_numpy()
    for i, lab in enumerate(LABELS):
        tb[f"p_{lab}"] = pc_[:, i]
    tb.to_parquet(OUT / "pred_B_cancer.parquet", index=False)

    allx = pd.concat([five, canc], ignore_index=True)
    oof_c, report["C_cv_all"] = grouped_cv(allx, "C")
    oof_c.to_parquet(OUT / "oof_C_all.parquet", index=False)
    m_all = fit_dedup(allx)
    (OUT / "models").mkdir(exist_ok=True)
    joblib.dump(m_all, OUT / "models" / "final_all.joblib")
    joblib.dump(m_five, OUT / "models" / "five_only.joblib")
    report["train_wall_s"] = round(time.time() - t0, 1)
    (OUT / "validation.json").write_text(json.dumps(report, indent=1), encoding="utf-8")
    for k in ("A_cv_five", "C_cv_all"):
        r = report[k]
        print(k, {kk: r["unseen_text_rows"][kk] for kk in ("rows", "accuracy_6class", "macro_f1_6class",
                                                           "majority_baseline_accuracy")},
              {kk: r["unseen_text_rows"]["rule_any"][kk] for kk in ("accuracy", "precision", "recall", "auroc",
                                                                   "ece_10bins", "true_share", "mean_prob")})
    r = report["B_transfer_cancer"]["unseen_text_rows"]
    print("B", r["accuracy_6class"], r["macro_f1_6class"], {kk: r["rule_any"][kk] for kk in
                                                         ("accuracy", "precision", "recall", "auroc", "ece_10bins",
                                                          "true_share", "mean_prob")})
    return 0


# ------------------------------------------------------------------------------------------------ apply
def trial_table():
    import pyarrow.dataset as ds

    from ctm.analysis.conditions import BROAD_GROUPS, NO_MESH, broad_groups

    d = ds.dataset(PROC / "trials", format="parquet")
    cols = ["nct_id", "study_type", "first_post_year", "condition_mesh_terms", "condition_mesh_ancestors"]
    parts = [b.to_pandas() for b in d.to_batches(columns=cols, batch_size=100_000)]
    t = pd.concat(parts, ignore_index=True)
    assert len(t) == d.count_rows()
    groups = list(BROAD_GROUPS.values()) + [NO_MESH]
    bit = {g: 1 << i for i, g in enumerate(groups)}
    t["gmask"] = [sum(bit[g] for g in broad_groups(m, a)) for m, a in
                  zip(t["condition_mesh_terms"], t["condition_mesh_ancestors"])]
    t = t.drop(columns=["condition_mesh_terms", "condition_mesh_ancestors"])
    t["year"] = t["first_post_year"].fillna(0).astype(int)
    t["interventional"] = t["study_type"] == "INTERVENTIONAL"
    return t.set_index("nct_id"), groups


def cmd_apply(a) -> int:
    import joblib
    import pyarrow.dataset as ds

    t0 = time.time()
    models = {"final": joblib.load(OUT / "models" / "final_all.joblib"),
              "five": joblib.load(OUT / "models" / "five_only.joblib")}
    trials, groups = trial_table()
    d = ds.dataset(PROC / "criteria", format="parquet")
    n_total = d.count_rows()
    years = list(range(1999, 2027))
    agg = {name: {"count": {}, "prob": {}} for name in models}   # key -> length-K arrays

    def add(name, key, pred, prob):
        c = agg[name]["count"].setdefault(key, np.zeros(K))
        c += np.bincount(pred, minlength=K)
        s = agg[name]["prob"].setdefault(key, np.zeros(K))
        s += prob.sum(0)

    hash64 = np.empty(n_total, dtype=np.uint64)
    pred_final = np.empty(n_total, dtype=np.int8)
    pred_five = np.empty(n_total, dtype=np.int8)
    nchars = np.empty(n_total, dtype=np.int32)
    pos = 0
    for b in d.to_batches(columns=["nct_id", "polarity", "text", "text_hash", "n_chars"], batch_size=a.batch_size):
        bt = time.time()
        df = b.to_pandas()
        n = len(df)
        texts = [model_text(t, p) for t, p in zip(df["text"], df["polarity"])]
        idx = trials.index.get_indexer(df["nct_id"])
        assert (idx >= 0).all()
        yr = trials["year"].to_numpy()[idx]
        iv = trials["interventional"].to_numpy()[idx]
        gm = trials["gmask"].to_numpy()[idx]
        hash64[pos:pos + n] = np.array([int(h[:16], 16) for h in df["text_hash"]], dtype=np.uint64)
        nchars[pos:pos + n] = df["n_chars"].to_numpy()
        for name, m in models.items():
            pr = np.zeros((n, K))
            pr[:, m.classes_] = m.predict_proba(texts)
            pred = pr.argmax(1)
            (pred_final if name == "final" else pred_five)[pos:pos + n] = pred
            add(name, ("all",), pred, pr)
            add(name, ("interventional",), pred[iv], pr[iv])
            for pol in ("inclusion", "exclusion"):
                mk = (df["polarity"] == pol).to_numpy()
                add(name, ("polarity", pol), pred[mk], pr[mk])
            for y in np.unique(yr):
                mk = yr == y
                add(name, ("year", int(y)), pred[mk], pr[mk])
            for gi, g in enumerate(groups):
                mk = (gm & (1 << gi)) != 0
                if mk.any():
                    add(name, ("group", g), pred[mk], pr[mk])
        pos += n
        print(f"rows {pos:,}/{n_total:,}  batch {time.time() - bt:.0f} s  total {time.time() - t0:.0f} s", flush=True)
    assert pos == n_total
    _, first = np.unique(hash64, return_index=True)
    for name, pred in (("final", pred_final), ("five", pred_five)):
        agg[name]["count"][("distinct_text",)] = np.bincount(pred[first].astype(int), minlength=K).astype(float)
    rows = []
    for name in models:
        for key, c in agg[name]["count"].items():
            p = agg[name]["prob"].get(key)
            r = {"model": name, "key": "|".join(str(k) for k in key), "rows": int(c.sum())}
            for i, lab in enumerate(LABELS):
                r[f"n_pred_{lab}"] = int(c[i])
                r[f"sum_prob_{lab}"] = None if p is None else float(p[i])
            rows.append(r)
    pd.DataFrame(rows).to_csv(OUT / "registry_predictions.csv", index=False)
    # distinct-text length distribution, used by the cost model
    lens = nchars[first]
    np.save(OUT / "distinct_text_chars.npy", lens)
    meta = {"rows": int(n_total), "distinct_hash64": int(len(first)), "wall_s": round(time.time() - t0, 1),
            "groups": groups, "years": years,
            "distinct_text_chars": {"mean": float(lens.mean()), "median": float(np.median(lens)),
                                    "p90": float(np.percentile(lens, 90)), "p99": float(np.percentile(lens, 99))}}
    (OUT / "apply_meta.json").write_text(json.dumps(meta, indent=1), encoding="utf-8")
    print(json.dumps(meta, indent=1))
    return 0


# ------------------------------------------------------------------------------------------------ estimates
def corrected(counts: np.ndarray, conf: np.ndarray) -> np.ndarray:
    return adjusted_shares(counts / counts.sum(), conf)


def estimates(n_boot: int = 1000) -> dict:
    """Corrected shares with cluster-bootstrap intervals (resampling trials of the validation predictions)."""
    reg = pd.read_csv(OUT / "registry_predictions.csv")
    val = {"final": pd.read_parquet(OUT / "oof_C_all.parquet"),
           "five": pd.read_parquet(OUT / "pred_B_cancer.parquet")}
    # almost every registry text is absent from the labelled data, so the error rates come from unseen texts only
    val["final"] = val["final"][~val["final"]["seen_in_train"]].reset_index(drop=True)
    val["five"] = val["five"][val["five"]["unseen"]].reset_index(drop=True)
    out = {}
    for name, v in val.items():
        y = v["label"].to_numpy()
        pred = v[[f"p_{lab}" for lab in LABELS]].to_numpy().argmax(1)
        conf = confusion_rates(y, pred, K)
        boots = [confusion_rates(y[i], pred[i], K) for i in bootstrap_groups(v["nct_id"].to_numpy(), n_boot, SEED)]
        sub = reg[reg["model"] == name]
        res = {}
        for _, r in sub.iterrows():
            c = np.array([r[f"n_pred_{lab}"] for lab in LABELS], dtype=float)
            if c.sum() < 1000:
                continue
            q = c / c.sum()
            est = adjusted_shares(q, conf)
            bs = np.array([adjusted_shares(q, cb) for cb in boots])
            ent = {"rows": int(c.sum()),
                   "raw_pred_share": {lab: round(float(q[i]), 4) for i, lab in enumerate(LABELS)},
                   "corrected_share": {lab: round(float(est[i]), 4) for i, lab in enumerate(LABELS)}}
            for nm, ix in (("rule_any", RULE_IDX), ("rule_full", [FULL_IDX])):
                b = bs[:, ix].sum(1)
                ent[nm] = {"raw": round(float(q[ix].sum()), 4), "corrected": round(float(est[ix].sum()), 4),
                           "ci95": [round(float(np.percentile(b, 2.5)), 4), round(float(np.percentile(b, 97.5)), 4)]}
                if r["sum_prob_rule_full"] == r["sum_prob_rule_full"]:     # not NaN
                    ent[nm]["mean_prob"] = round(float(sum(r[f"sum_prob_{LABELS[i]}"] for i in ix) / c.sum()), 4)
            res[r["key"]] = ent
        out[name] = {"validation": "C: 5-fold trial-grouped CV, five diseases + cancer" if name == "final"
                     else "B: five-disease model on unseen cancer texts", "n_boot": n_boot,
                     "validation_rows": int(len(v)), "validation_trials": int(v["nct_id"].nunique()),
                     "confusion_rates": conf.round(4).tolist(), "estimates": res}
    return out


# ------------------------------------------------------------------------------------------------ cost
def cmd_cost(a) -> int:
    from ctm.analysis.translatable import PriceAccumulator, batch_cost, binomial_half_width

    acc = PriceAccumulator()
    n_rows = 0
    for path in (PROC / "judge" / "spend_ledger.jsonl", PROC / "rules" / "spend_ledger.jsonl"):
        for r in iter_jsonl(path):
            acc.add(r)
            n_rows += 1
    fits = acc.fit()
    fit_by = {(f.model, f.mode): f for f in fits}
    haiku = fit_by.get(("claude-haiku-5-5", "batch"))
    sonnet = fit_by.get(("claude-sonnet-5-5", "batch"))
    spent = round(sum(f.usd_total for f in fits), 4)

    # token model from the measured conversion requests: uncached input tokens ~ request + items + characters
    batches = json.loads((RULES / "batches_pilot.json").read_text(encoding="utf-8"))["batches"]
    req_items = {}
    for b in batches:
        for cid, hashes in b["requests"].items():
            req_items[(b["id"], cid)] = hashes
    chars = {}
    for r in iter_jsonl(RULES / "converted.jsonl"):
        chars[r["text_hash"]] = len(r["text"])
    xs, ys, prefix = [], [], []
    for r in iter_jsonl(PROC / "rules" / "spend_ledger.jsonl"):
        if r.get("purpose") != "convert3:pilot:batch":
            continue
        items = req_items.get((r.get("batch_id"), r.get("custom_id")))
        if not items or any(h not in chars for h in items):
            continue
        u = r["usage"]
        xs.append([1.0, len(items), sum(chars[h] for h in items)])
        ys.append(float(u["input_tokens"]))
        prefix.append(float(u.get("cache_read_input_tokens", 0) + u.get("cache_creation_input_tokens", 0)))
    x, y = np.array(xs), np.array(ys)
    coef = np.linalg.lstsq(x, y, rcond=None)[0]
    r2 = 1 - ((y - x @ coef) ** 2).sum() / ((y - y.mean()) ** 2).sum()
    prefix_tokens = float(np.median(prefix))
    lens = np.load(OUT / "distinct_text_chars.npy")
    mean_chars = float(lens.mean())
    per_req, per_item, per_char = (float(c) for c in coef)
    mean_item_tokens = per_item + per_char * mean_chars

    options = []
    for n in (1000, 3000, 30000):
        for scen, ipr, out_item, cached in (("cached prefix, 20 per request, 12 output tokens per item", 20, 12, True),
                                            ("no cache hits, 20 per request, 30 output tokens per item", 20, 30, False)):
            c = batch_cost(n, mean_item_tokens, ipr, prefix_tokens, per_req, out_item, 10, haiku.usd_per_mtok, cached)
            c.update({"scenario": scen, "half_width_95_at_p0.36": round(binomial_half_width(0.36, n), 4)})
            options.append(c)
    res = {
        "ledger_rows_read": n_rows, "spent_usd_total_in_ledgers": spent,
        "price_fits": [f.__dict__ for f in fits],
        "token_model": {"requests_used": int(len(y)), "tokens_per_request": round(per_req, 2),
                        "tokens_per_item": round(per_item, 2), "tokens_per_char": round(per_char, 4), "r2": round(float(r2), 4),
                        "prefix_tokens_median": prefix_tokens},
        "registry_distinct_text_mean_chars": round(mean_chars, 1),
        "mean_item_tokens": round(mean_item_tokens, 1),
        "assumptions": ["Haiku 5.5 batch prices = least-squares fit of the recorded usd on token counts of the measured "
                        "Haiku batch rows",
                        "uncached input tokens per item and per character from the conversion requests (same tokenizer "
                        "family assumed); prefix = the conversion's cached prefix (instructions + data catalogue), "
                        "needed to tell rule from unobservable",
                        "output tokens per item are assumed (12: id + label; 30: with a short reason), not measured",
                        "items drawn uniformly from the 5,098,129 distinct registry texts; mean length measured"],
        "options": options,
        "sonnet_batch_fit": sonnet.__dict__ if sonnet else None,
    }
    (OUT / "cost_estimate.json").write_text(json.dumps(res, indent=1, default=str), encoding="utf-8")
    print(json.dumps({k: res[k] for k in ("ledger_rows_read", "spent_usd_total_in_ledgers", "token_model",
                                           "registry_distinct_text_mean_chars", "mean_item_tokens", "options")},
                     indent=1))
    print("haiku batch fit:", haiku.__dict__ if haiku else None)
    return 0


# ------------------------------------------------------------------------------------------------ charts
def cmd_charts(a) -> int:
    from ctm.analysis.figstyle import GREY, LINESTYLES, MARKERS, OKABE_ITO, apply_style, save

    apply_style()
    import matplotlib.pyplot as plt

    val = json.loads((OUT / "validation.json").read_text(encoding="utf-8"))
    est = estimates(a.n_boot)
    (OUT / "estimates.json").write_text(json.dumps(est, indent=1), encoding="utf-8")

    # Figure 1: reliability of P(rule) on held-out data
    fig, (ax, bx) = plt.subplots(1, 2, figsize=(6.5, 4.0))
    curves = [("C_cv_all", "unseen_text_rows", "CV, five diseases + cancer"),
              ("A_cv_five", "unseen_text_rows", "CV, five diseases"),
              ("B_transfer_cancer", "unseen_text_rows", "Five-disease model on cancer")]
    for i, (k, part, lab) in enumerate(curves):
        r = val[k][part]["rule_any"]
        cal = [c for c in r["calibration"] if c["n"] >= 20]
        ax.plot([c["mean_pred"] for c in cal], [c["observed"] for c in cal], color=OKABE_ITO[i], marker=MARKERS[i],
                ls=LINESTYLES[i], label=f"{lab} (n = {val[k][part]['rows']:,}, ECE {r['ece_10bins']:.3f})")
    ax.plot([0, 1], [0, 1], color=GREY, lw=0.8, ls=":")
    ax.set_xlabel("Predicted P(rule, full or partial)")
    ax.set_ylabel("Observed share labelled rule")
    ax.set_xlim(0, 1); ax.set_ylim(0, 1)
    ax.set_title("Calibration (bins with \u2265 20 rows)", fontsize=9)
    ax.legend(fontsize=6.5, loc="upper left", bbox_to_anchor=(0.0, -0.22))
    names =["rule_full", "rule_partial", "text", "unobservable", "human", "not_patient"]
    short = ["Full rule", "Partial rule", "Text", "Unobserv.", "Human", "Not patient"]
    xx = np.arange(len(names))
    for i, (k, part, lab) in enumerate(curves[:1] + curves[2:]):
        pc = val[k][part]["per_class"]
        bx.bar(xx + (i - 0.5) * 0.38, [pc[n]["recall"] for n in names], width=0.36, color=OKABE_ITO[2 * i],
               hatch=None if i == 0 else "///", edgecolor="white", label=lab)
    bx.set_xticks(xx, short, rotation=35, ha="right")
    bx.set_ylim(0, 1)
    bx.set_ylabel("Recall per class")
    bx.set_title("Per-class recall on held-out texts", fontsize=9)
    bx.legend(fontsize=6.5, loc="upper left", bbox_to_anchor=(0.0, -0.3))
    fig.suptitle("Translatable-or-not classifier: held-out validation (trial-level folds)", fontsize=10)
    fig.tight_layout()
    save(fig, FIG, "exp4_classifier_validation")
    plt.close(fig)

    # Figure 2: corrected registry share by year and by condition group
    fin = est["final"]["estimates"]
    five = est["five"]["estimates"]
    fig = plt.figure(figsize=(6.5, 4.6))
    gs = fig.add_gridspec(2, 2, width_ratios=[1.25, 1], height_ratios=[2.4, 1])
    ax = fig.add_subplot(gs[0, 0])
    cx = fig.add_subplot(gs[1, 0], sharex=ax)
    bx = fig.add_subplot(gs[:, 1])
    yrs = [y for y in range(2000, 2027) if f"year|{y}" in fin]
    cx.bar(yrs, [fin[f"year|{y}"]["rows"] / 1e3 for y in yrs], color=GREY, width=0.8)
    cx.set_ylabel("Rows (thousands)")
    cx.set_xlabel("Year of first posting of the trial")
    for j, (nm, lab) in enumerate((("rule_any", "Rule (full or partial)"), ("rule_full", "Full rule only"))):
        c = np.array([fin[f"year|{y}"][nm]["corrected"] for y in yrs]) * 100
        lo = np.array([fin[f"year|{y}"][nm]["ci95"][0] for y in yrs]) * 100
        hi = np.array([fin[f"year|{y}"][nm]["ci95"][1] for y in yrs]) * 100
        ax.plot(yrs, c, color=OKABE_ITO[j], marker=MARKERS[j], ls=LINESTYLES[j], label=lab)
        ax.fill_between(yrs, lo, hi, color=OKABE_ITO[j], alpha=0.18, lw=0)
    ax.set_ylim(0, 50)
    ax.tick_params(labelbottom=False)
    ax.set_ylabel("Share of rows (%)")
    ax.set_title("By year (bands: 95% bootstrap interval)", fontsize=9)
    ax.legend(fontsize=7, loc="lower right")
    grp = [k.split("|", 1)[1] for k in fin if k.startswith("group|")]
    grp = sorted(grp, key=lambda g: fin[f"group|{g}"]["rule_any"]["corrected"])
    yy = np.arange(len(grp))
    c = np.array([fin[f"group|{g}"]["rule_any"]["corrected"] for g in grp]) * 100
    lo = np.array([fin[f"group|{g}"]["rule_any"]["ci95"][0] for g in grp]) * 100
    hi = np.array([fin[f"group|{g}"]["rule_any"]["ci95"][1] for g in grp]) * 100
    bx.errorbar(c, yy, xerr=[c - lo, hi - c], fmt="o", color=OKABE_ITO[0], ms=4, capsize=2,
                label="Final model, CV correction")
    c5 = np.array([five[f"group|{g}"]["rule_any"]["corrected"] for g in grp]) * 100
    bx.plot(c5, yy, "s", color=OKABE_ITO[1], ms=4, mfc="none", label="Five-disease model,\ncancer-transfer correction")
    bx.set_yticks(yy, [f"{g} ({fin[f'group|{g}']['rows'] / 1e6:.2f} M)" for g in grp], fontsize=7)
    bx.set_xlim(0, 50)
    bx.set_xlabel("Estimated rule share (%)")
    bx.set_title("By condition group (rows in millions)", fontsize=9)
    bx.legend(fontsize=6.5, loc="upper left", bbox_to_anchor=(-0.05, -0.12))
    allr = fin["all"]["rule_any"]
    fig.suptitle(f"Registry criteria our converter would turn into a rule: {100 * allr['corrected']:.1f}% "
                 f"(95% {100 * allr['ci95'][0]:.1f}-{100 * allr['ci95'][1]:.1f}%) of {fin['all']['rows']:,} rows",
                 fontsize=10)
    fig.tight_layout()
    save(fig, FIG, "exp4_registry_rule_share")
    plt.close(fig)

    cost = json.loads((OUT / "cost_estimate.json").read_text(encoding="utf-8")) if (OUT / "cost_estimate.json").exists() else None
    cap = (
        "Experiment 4 figures (generated by scripts/exp4_translatable.py charts; numbers in data/processed/stats/exp4/)\n\n"
        "exp4_classifier_validation: TF-IDF (word 1-2-grams + character 3-5-grams) + multinomial logistic regression "
        "trained on the converter's six-way labels (data/processed/rules/full_a). Left: reliability of the summed "
        "probability of 'rule' (full + partial) on held-out rows whose text was not in the training fold; folds are by "
        "trial (StratifiedGroupKFold, 5 folds, seed 6893). Right: recall per class for the pooled CV and for the "
        "five-disease model applied to the cancer sample. Labels are our converter's output, not ground truth.\n\n"
        "exp4_registry_rule_share: all 7,464,625 criterion rows of the registry (every study type) classified by the "
        "final model (trained on five diseases + cancer sample); shares corrected for the classifier's confusion "
        "matrix (adjusted classify-and-count) estimated by trial-grouped CV; 95% intervals from 1,000 cluster-bootstrap "
        "resamples of validation trials (they do not include the uncertainty of the converter itself or the shift "
        "between the training diseases and the rest of the registry). Open squares: the same estimate from the "
        "five-disease-only model corrected with its error on the cancer sample, as a domain-shift sensitivity check. "
        "Year = first posting of the trial; the lower-left panel gives the criterion rows per year (before 2005 few "
        "trials, many in the old cancer format, so those points are noisy); per-year counts are in "
        "registry_predictions.csv and estimates.json. Condition groups from the trial's MeSH terms and ancestors (a trial can "
        "belong to several groups).\n")
    CAPTIONS.parent.mkdir(parents=True, exist_ok=True)
    CAPTIONS.write_text(cap, encoding="utf-8", newline="\n")
    keys = ["all", "interventional", "distinct_text", "polarity|inclusion", "polarity|exclusion"]
    for name in ("final", "five"):
        print(name, {k: est[name]["estimates"][k]["rule_any"] for k in keys if k in est[name]["estimates"]})
        print(name, {k: est[name]["estimates"][k]["rule_full"] for k in keys if k in est[name]["estimates"]})
    if cost:
        print([(o["n_items"], o["scenario"][:12], o["usd"]) for o in cost["options"]])
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("train")
    p = sub.add_parser("apply")
    p.add_argument("--batch-size", type=int, default=100_000)
    sub.add_parser("cost")
    p = sub.add_parser("charts")
    p.add_argument("--n-boot", type=int, default=1000)
    a = ap.parse_args(argv)
    return {"train": cmd_train, "apply": cmd_apply, "cost": cmd_cost, "charts": cmd_charts}[a.cmd](a)


if __name__ == "__main__":
    raise SystemExit(main())
