"""Experiment 4, paid validation sample: registry criteria labelled by Haiku 5.5 (Batch API, classification-only
prompt ``ctm.analysis.label_prompt``), on the judge's batch and ledger machinery (``ctm.analysis.label_batch``).

Steps (all outputs under data/processed/stats/exp4/label/; the judge ledger books every paid result):

    sample-check      400 converter-labelled texts, stratified by the converter's label (seed 6893)
    run --set check   label them (purpose exp4:label:check)
    check-report      agreement with the converter: accuracy, binary rule-vs-not with Wilson interval, kappa,
                      confusion matrix; exit code 3 when the binary agreement is below the gate (0.85)
    sample-registry   30,000 criterion rows drawn uniformly from all 7,464,625 rows (seed 6893); each distinct
                      (text, polarity) is labelled once and its label applies to every sampled row carrying it
    run --set registry  label them (purpose exp4:label:registry), at most --batch-requests requests per batch
    analyze           direct estimate of the row-level rule share, corrected for Haiku-vs-converter disagreement
    retrain           classifier retrained on the registry sample + the converter labels, trial-grouped CV
    apply-retrained   the retrained classifier over all 7,464,625 rows (streamed)
    final             corrected estimates of the retrained classifier, figures, captions
    verify            spend and result accounting from the ledger and ALL batch files

Every paid step takes ``--max-usd``: the limit on the judge ledger TOTAL handed to the spend guard. It must not be
above the ledger total at the start of this step + US$2.00 (``START_LEDGER_USD`` + ``STEP_CAP_USD``).
"""

from __future__ import annotations

import argparse
import importlib.util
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

from ctm.analysis.populations import sample_key, wilson  # noqa: E402
from ctm.analysis.translatable import (  # noqa: E402
    LABELS, adjusted_shares, bootstrap_groups, confusion_rates, iter_jsonl, rogan_gladen,
)

PROC = REPO / "data" / "processed"
EXP4 = PROC / "stats" / "exp4"
OUT = EXP4 / "label"
LEDGER = PROC / "judge" / "spend_ledger.jsonl"
CATALOGUE = PROC / "rules" / "catalogue_v3.txt"
SEED = 6893
K = len(LABELS)
RULE = {"rule_full", "rule_partial"}
START_LEDGER_USD = 26.068436     # judge ledger total before this step (summed from the ledger)
STEP_CAP_USD = 2.00
JUDGE_LEDGER_CAP_USD = 35.0
GATE_BINARY = 0.85
ITEMS_PER_REQUEST = 40
EST_USD_PER_REQUEST = 0.0012     # admission estimate per 40-item request (x1.5 safety in the guard)


def _exp4():
    spec = importlib.util.spec_from_file_location("exp4_translatable", REPO / "scripts" / "exp4_translatable.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def ledger_total(path: Path = LEDGER) -> float:
    t = 0.0
    with open(path, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                t += json.loads(line).get("usd", 0.0)
    return t


# ------------------------------------------------------------------------------------------------ samples
def cmd_sample_check(a) -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    df = _exp4().load_labelled()
    df["label_name"] = [LABELS[i] for i in df["label"]]
    d = df.drop_duplicates("text_hash").reset_index(drop=True)
    d["key"] = [sample_key(SEED, "check", h) for h in d["text_hash"]]
    share = d["label_name"].value_counts() / len(d)
    alloc = (share * a.n).round().astype(int)
    alloc[alloc.idxmax()] += a.n - alloc.sum()
    parts = [d[d["label_name"] == lab].nsmallest(int(n), "key") for lab, n in alloc.items()]
    s = pd.concat(parts).sort_values("key").reset_index(drop=True)
    s[["text_hash", "polarity", "text", "label_name", "nct_id", "source", "key"]].to_csv(OUT / "check_sample.csv", index=False)
    print(f"check sample: {len(s)} texts; allocation {alloc.to_dict()} (proportional to the {len(d)} distinct labelled texts)")
    return 0


def cmd_sample_registry(a) -> int:
    import pyarrow.dataset as ds

    OUT.mkdir(parents=True, exist_ok=True)
    d = ds.dataset(PROC / "criteria", format="parquet")
    n = d.count_rows()
    rng = np.random.default_rng(SEED)
    pick = np.sort(rng.choice(n, size=a.n, replace=False))
    rows, pos = [], 0
    for b in d.to_batches(columns=["criterion_id", "nct_id", "polarity", "text", "text_hash"], batch_size=200_000):
        lo, hi = np.searchsorted(pick, [pos, pos + b.num_rows])
        if hi > lo:
            sub = b.take(pick[lo:hi] - pos).to_pandas()
            sub.insert(0, "row_pos", pick[lo:hi])
            rows.append(sub)
        pos += b.num_rows
    assert pos == n
    s = pd.concat(rows, ignore_index=True)
    assert len(s) == a.n
    trials, groups = _exp4().trial_table()
    idx = trials.index.get_indexer(s["nct_id"])
    s["year"] = trials["year"].to_numpy()[idx]
    s["gmask"] = trials["gmask"].to_numpy()[idx]
    s["interventional"] = trials["interventional"].to_numpy()[idx]
    s.to_parquet(OUT / "registry_sample.parquet", index=False)
    labelled = set(_exp4().load_labelled()["text_hash"])
    items = s.drop_duplicates(["text_hash", "polarity"])
    meta = {"rows_total": int(n), "rows_sampled": int(len(s)), "trials_sampled": int(s["nct_id"].nunique()),
            "distinct_items": int(len(items)), "rows_whose_text_is_converter_labelled": int(s["text_hash"].isin(labelled).sum()),
            "groups": groups}
    (OUT / "registry_sample_meta.json").write_text(json.dumps(meta, indent=1), encoding="utf-8")
    print(json.dumps(meta, indent=1))
    return 0


# ------------------------------------------------------------------------------------------------ paid run
def build_groups(items: pd.DataFrame):
    from ctm.analysis.label_batch import group_id, group_request

    reqs, members = [], {}
    for i in range(0, len(items), ITEMS_PER_REQUEST):
        chunk = items.iloc[i:i + ITEMS_PER_REQUEST]
        it = list(zip(chunk["polarity"], chunk["text"]))
        gid = group_id(it)
        reqs.append(group_request(gid, it))
        members[gid] = list(zip(chunk["text_hash"], chunk["polarity"]))
    return reqs, members


def set_items(name: str) -> pd.DataFrame:
    if name == "check":
        return pd.read_csv(OUT / "check_sample.csv")
    s = pd.read_parquet(OUT / "registry_sample.parquet")
    return s.drop_duplicates(["text_hash", "polarity"]).sort_values("row_pos").reset_index(drop=True)


def cmd_run(a) -> int:
    from ctm.analysis.label_batch import LabelBatchRunner
    from ctm.judge.batch_judge import BatchJudgeConfig, qkey

    limit = START_LEDGER_USD + STEP_CAP_USD
    if a.max_usd > limit + 1e-9 or a.max_usd > JUDGE_LEDGER_CAP_USD:
        raise SystemExit(f"--max-usd {a.max_usd} above the limit for this step (${limit:.6f})")
    items = set_items(a.set)
    reqs, members = build_groups(items)
    cfg = BatchJudgeConfig(max_usd=a.max_usd, ledger=LEDGER, batch_dir=OUT / "batches" / a.set, cache_path=None,
                           model="claude-haiku-5-5", thinking="off", effort="low", chunk=a.batch_requests,
                           poll_s=30.0, max_wait_s=a.max_wait_h * 3600, purpose=f"exp4:label:{a.set}",
                           est_usd_per_request=EST_USD_PER_REQUEST)
    log_path = OUT / f"run_{a.set}.log"

    def log(s: str) -> None:
        line = f"{time.strftime('%Y-%m-%dT%H:%M:%S')} {s}"
        print(line, flush=True)
        with open(log_path, "a", encoding="utf-8") as f:
            f.write(line + "\n")

    before = ledger_total()
    log(f"start {a.set}: {len(items)} items in {len(reqs)} requests; ledger ${before:.6f}; limit ${a.max_usd:.6f}")
    runner = LabelBatchRunner(cfg, CATALOGUE.read_text(encoding="utf-8"), log=log)
    got = runner.run(reqs)
    after = ledger_total()
    log(f"done {a.set}: answered {len(got)}/{len(reqs)} requests; ledger ${after:.6f} (+${after - before:.6f}); "
        f"stats {json.dumps(runner.stats)}")
    write_labels(a.set, reqs, members)
    return 0


def write_labels(name: str, reqs=None, members=None) -> pd.DataFrame:
    """Item labels from ALL batch files of a set (answers matched through the question key of each request)."""
    from ctm.judge.batch_judge import qkey

    if reqs is None:
        reqs, members = build_groups(set_items(name))
    by_q = {qkey(r): r.request_id for r in reqs}
    rows = []
    for p in sorted((OUT / "batches" / name).glob("msgbatch_*.json")):
        st = json.loads(p.read_text(encoding="utf-8"))
        for cid, info in st["requests"].items():
            gid = by_q.get(info["qkey"])
            if gid is None or cid not in st.get("answers", {}):
                continue
            labs = st["answers"][cid]["labels"]
            for i, (h, pol) in enumerate(members[gid], 1):
                rows.append({"text_hash": h, "polarity": pol, "label": labs.get(str(i)), "batch_id": st["batch_id"],
                             "custom_id": cid})
    lab = pd.DataFrame(rows, columns=["text_hash", "polarity", "label", "batch_id", "custom_id"])
    lab = lab.drop_duplicates(["text_hash", "polarity"], keep="first")
    lab.to_csv(OUT / f"labels_{name}.csv", index=False)
    return lab


# ------------------------------------------------------------------------------------------------ agreement
def agreement(conv: np.ndarray, haiku: np.ndarray) -> dict:
    from sklearn.metrics import cohen_kappa_score

    yb, hb = np.isin(conv, list(RULE)), np.isin(haiku, list(RULE))
    kb = int((yb == hb).sum())
    lo, hi = wilson(kb, len(yb))
    cm = pd.crosstab(pd.Categorical(conv, LABELS), pd.Categorical(haiku, LABELS), dropna=False)
    return {"n": int(len(conv)), "accuracy_6class": round(float((conv == haiku).mean()), 4),
            "kappa_6class": round(float(cohen_kappa_score(conv, haiku, labels=LABELS)), 4),
            "binary_rule_agreement": round(kb / len(yb), 4), "binary_wilson95": [round(lo, 4), round(hi, 4)],
            "kappa_binary": round(float(cohen_kappa_score(yb, hb)), 4),
            "haiku_rule_given_converter_rule": round(float(hb[yb].mean()), 4),
            "haiku_rule_given_converter_not": round(float(hb[~yb].mean()), 4),
            "converter_rule_share": round(float(yb.mean()), 4), "haiku_rule_share": round(float(hb.mean()), 4),
            "confusion_rows_converter_cols_haiku": {r: {c: int(cm.loc[r, c]) for c in LABELS} for r in LABELS}}


def cmd_check_report(a) -> int:
    s = pd.read_csv(OUT / "check_sample.csv")
    lab = write_labels("check")
    m = s.merge(lab[["text_hash", "polarity", "label"]], on=["text_hash", "polarity"], how="left")
    usable = m["label"].notna()
    rep = {"sample": int(len(s)), "usable_labels": int(usable.sum()),
           **agreement(m.loc[usable, "label_name"].to_numpy(), m.loc[usable, "label"].to_numpy())}
    rep["gate_binary"] = GATE_BINARY
    rep["gate_passed"] = bool(rep["binary_rule_agreement"] >= GATE_BINARY)
    (OUT / "agreement.json").write_text(json.dumps(rep, indent=1), encoding="utf-8")
    m.to_csv(OUT / "check_merged.csv", index=False)
    print(json.dumps(rep, indent=1))
    return 0 if rep["gate_passed"] else 3


# ------------------------------------------------------------------------------------------------ estimates
def sample_with_labels() -> pd.DataFrame:
    s = pd.read_parquet(OUT / "registry_sample.parquet")
    lab = pd.read_csv(OUT / "labels_registry.csv")
    return s.merge(lab[["text_hash", "polarity", "label"]], on=["text_hash", "polarity"], how="left")


def check_pairs() -> tuple[np.ndarray, np.ndarray]:
    m = pd.read_csv(OUT / "check_merged.csv")
    m = m[m["label"].notna()]
    return m["label_name"].to_numpy(), m["label"].to_numpy()


def corrected_rule_share(hb: np.ndarray, conv: np.ndarray, haiku: np.ndarray, n_boot: int, seed: int) -> dict:
    """Rogan-Gladen correction of a Haiku rule share to the converter's scale, with a bootstrap over BOTH the
    labelled registry rows and the agreement-check items."""
    yb, cb = np.isin(conv, list(RULE)), np.isin(haiku, list(RULE))
    q = float(hb.mean())
    tpr, fpr = float(cb[yb].mean()), float(cb[~yb].mean())
    est = rogan_gladen(q, tpr, fpr)
    rng = np.random.default_rng(seed)
    bs, raw = [], []
    for _ in range(n_boot):
        qb = float(hb[rng.integers(0, len(hb), len(hb))].mean())
        i = rng.integers(0, len(yb), len(yb))
        y2, c2 = yb[i], cb[i]
        bs.append(rogan_gladen(qb, float(c2[y2].mean()), float(c2[~y2].mean())))
        raw.append(qb)
    return {"rows": int(len(hb)), "haiku_share": round(q, 4),
            "haiku_share_ci95": [round(float(np.percentile(raw, 2.5)), 4), round(float(np.percentile(raw, 97.5)), 4)],
            "converter_scale": round(est, 4),
            "converter_scale_ci95": [round(float(np.nanpercentile(bs, 2.5)), 4), round(float(np.nanpercentile(bs, 97.5)), 4)],
            "tpr": round(tpr, 4), "fpr": round(fpr, 4)}


def cmd_analyze(a) -> int:
    s = sample_with_labels()
    conv, haiku = check_pairs()
    ok = s["label"].notna()
    lab = s[ok]
    hb = lab["label"].isin(RULE).to_numpy()
    hf = (lab["label"] == "rule_full").to_numpy()
    meta = json.loads((OUT / "registry_sample_meta.json").read_text(encoding="utf-8"))
    res = {"rows_sampled": int(len(s)), "rows_with_usable_label": int(ok.sum()),
           "method": "row-level share of Haiku labels in a uniform random sample of criterion rows; converted to the "
                     "converter's scale with the Rogan-Gladen correction (sensitivity = P(Haiku rule | converter rule), "
                     "false-positive rate = P(Haiku rule | converter not rule), both from the agreement check); 95% "
                     "percentile interval from 2,000 bootstrap resamples of sample rows and check items together",
           "rule_any": corrected_rule_share(hb, conv, haiku, a.n_boot, SEED)}
    # full rule: same correction with 'full' as the positive class
    yf_c = conv == "rule_full"
    hf_c = haiku == "rule_full"
    res["rule_full"] = {"haiku_share": round(float(hf.mean()), 4),
                        "converter_scale": round(rogan_gladen(float(hf.mean()), float(hf_c[yf_c].mean()),
                                                              float(hf_c[~yf_c].mean())), 4)}
    q6 = np.array([(lab["label"] == l).mean() for l in LABELS])
    conf6 = confusion_rates(np.array([LABELS.index(x) for x in conv]), np.array([LABELS.index(x) for x in haiku]), K)
    adj = adjusted_shares(q6, conf6)
    res["six_class"] = {"haiku_share": {l: round(float(q6[i]), 4) for i, l in enumerate(LABELS)},
                        "converter_scale_adjusted": {l: round(float(adj[i]), 4) for i, l in enumerate(LABELS)}}
    res["interventional"] = corrected_rule_share(lab["label"][lab["interventional"]].isin(RULE).to_numpy(), conv,
                                                 haiku, a.n_boot, SEED + 1)
    d = lab.drop_duplicates(["text_hash"])
    res["distinct_texts_in_sample"] = corrected_rule_share(d["label"].isin(RULE).to_numpy(), conv, haiku, a.n_boot, SEED + 2)
    by = {}
    for y in sorted(lab["year"].unique()):
        sub = lab[lab["year"] == y]
        if len(sub) >= 300:
            by[f"year|{int(y)}"] = corrected_rule_share(sub["label"].isin(RULE).to_numpy(), conv, haiku, a.n_boot, SEED + 10 + int(y))
    for gi, g in enumerate(meta["groups"]):
        sub = lab[(lab["gmask"] & (1 << gi)) != 0]
        if len(sub) >= 300:
            by[f"group|{g}"] = corrected_rule_share(sub["label"].isin(RULE).to_numpy(), conv, haiku, a.n_boot, SEED + 100 + gi)
    res["by"] = by
    (OUT / "direct_estimate.json").write_text(json.dumps(res, indent=1), encoding="utf-8")
    print(json.dumps({k: v for k, v in res.items() if k != "by"}, indent=1))
    print({k: (v["rows"], v["converter_scale"], v["converter_scale_ci95"]) for k, v in by.items()})
    return 0


# ------------------------------------------------------------------------------------------------ retrain
def cmd_retrain(a) -> int:
    import joblib
    from sklearn.model_selection import GroupKFold

    from ctm.analysis.translatable import model_text

    ex = _exp4()
    s = sample_with_labels()
    s = s[s["label"].notna()].copy()
    s["y"] = [LABELS.index(x) for x in s["label"]]
    old = ex.load_labelled()
    reg_items = s.drop_duplicates(["text_hash", "polarity"])
    reg_hashes = set(reg_items["text_hash"])
    old_items = old.drop_duplicates(["text_hash", "polarity"])
    old_items = old_items[~old_items["text_hash"].isin(reg_hashes)]

    def fit(reg_part: pd.DataFrame):
        X = [model_text(t, p) for t, p in zip(reg_part["text"], reg_part["polarity"])] + \
            [model_text(t, p) for t, p in zip(old_items["text"], old_items["polarity"])]
        y = np.concatenate([reg_part["y"].to_numpy(), old_items["label"].to_numpy()])
        w = np.concatenate([np.full(len(reg_part), 1.0), np.full(len(old_items), a.old_weight)])
        m = ex.make_model()
        m.fit(X, y, lr__sample_weight=w)
        return m

    # CV on the registry sample: folds by trial, every fold also trains on all old labels
    oof = np.zeros((len(s), K))
    seen = np.zeros(len(s), dtype=bool)
    for f, (tr, te) in enumerate(GroupKFold(n_splits=5).split(s, groups=s["nct_id"])):
        t0 = time.time()
        m = fit(s.iloc[tr].drop_duplicates(["text_hash", "polarity"]))
        te_df = s.iloc[te]
        oof[te] = ex.proba(m, te_df)
        seen[te] = te_df["text_hash"].isin(set(s["text_hash"].iloc[tr]) | set(old_items["text_hash"])).to_numpy()
        print(f"fold {f}: {len(tr)} / {len(te)} rows ({time.time() - t0:.0f} s)", flush=True)
    y = s["y"].to_numpy()
    rep = {"registry_rows": int(len(s)), "registry_items": int(len(reg_items)), "old_items_added": int(len(old_items)),
           "old_weight": a.old_weight, "cv": "GroupKFold(5) by trial on the labelled registry rows; old labels always "
                                            "in the training part",
           "all_rows": ex.metrics(y, oof), "unseen_text_rows": ex.metrics(y[~seen], oof[~seen]),
           "share_rows_seen": round(float(seen.mean()), 4)}
    o = s[["row_pos", "nct_id", "text_hash", "y"]].copy()
    o["seen"] = seen
    for i, lab in enumerate(LABELS):
        o[f"p_{lab}"] = oof[:, i]
    o.to_parquet(OUT / "retrain_oof.parquet", index=False)
    m = fit(reg_items)
    (OUT / "models").mkdir(exist_ok=True)
    joblib.dump(m, OUT / "models" / "retrained.joblib")
    (OUT / "retrain_validation.json").write_text(json.dumps(rep, indent=1), encoding="utf-8")
    r = rep["all_rows"]
    print(r["accuracy_6class"], r["macro_f1_6class"], {k: r["rule_any"][k] for k in
                                                       ("accuracy", "precision", "recall", "auroc", "ece_10bins",
                                                        "true_share", "mean_prob")})
    return 0


def cmd_apply_retrained(a) -> int:
    import joblib
    import pyarrow.dataset as ds

    from ctm.analysis.translatable import model_text

    ex = _exp4()
    t0 = time.time()
    m = joblib.load(OUT / "models" / "retrained.joblib")
    trials, groups = ex.trial_table()
    d = ds.dataset(PROC / "criteria", format="parquet")
    n_total = d.count_rows()
    counts: dict = {}

    def add(key, pred):
        c = counts.setdefault(key, np.zeros(K))
        c += np.bincount(pred, minlength=K)

    pos = 0
    for b in d.to_batches(columns=["nct_id", "polarity", "text"], batch_size=a.batch_size):
        df = b.to_pandas()
        pr = np.zeros((len(df), K))
        pr[:, m.classes_] = m.predict_proba([model_text(t, p) for t, p in zip(df["text"], df["polarity"])])
        pred = pr.argmax(1)
        idx = trials.index.get_indexer(df["nct_id"])
        yr = trials["year"].to_numpy()[idx]
        iv = trials["interventional"].to_numpy()[idx]
        gm = trials["gmask"].to_numpy()[idx]
        add("all", pred)
        add("interventional", pred[iv])
        for y in np.unique(yr):
            add(f"year|{int(y)}", pred[yr == y])
        for gi, g in enumerate(groups):
            mk = (gm & (1 << gi)) != 0
            if mk.any():
                add(f"group|{g}", pred[mk])
        pos += len(df)
        print(f"rows {pos:,}/{n_total:,}  total {time.time() - t0:.0f} s", flush=True)
    assert pos == n_total
    rows = [{"key": k, "rows": int(c.sum()), **{f"n_pred_{l}": int(c[i]) for i, l in enumerate(LABELS)}}
            for k, c in counts.items()]
    pd.DataFrame(rows).to_csv(OUT / "retrained_registry_predictions.csv", index=False)
    print(f"done in {time.time() - t0:.0f} s")
    return 0


def cmd_final(a) -> int:
    """Retrained classifier: counts corrected to Haiku-label scale (CV confusion, unseen texts) and then to the
    converter's scale (agreement check); intervals from a joint bootstrap (CV trials x check items)."""
    oof = pd.read_parquet(OUT / "retrain_oof.parquet")
    oof = oof[~oof["seen"]].reset_index(drop=True)
    y = oof["y"].to_numpy()
    pred = oof[[f"p_{l}" for l in LABELS]].to_numpy().argmax(1)
    conv, haiku = check_pairs()
    yb, cb = np.isin(conv, list(RULE)), np.isin(haiku, list(RULE))
    reg = pd.read_csv(OUT / "retrained_registry_predictions.csv")
    conf = confusion_rates(y, pred, K)
    boots = [confusion_rates(y[i], pred[i], K) for i in bootstrap_groups(oof["nct_id"].to_numpy(), a.n_boot, SEED)]
    rng = np.random.default_rng(SEED)
    chk = []
    for _ in range(a.n_boot):
        i = rng.integers(0, len(yb), len(yb))
        chk.append((float(cb[i][yb[i]].mean()), float(cb[i][~yb[i]].mean())))
    tpr, fpr = float(cb[yb].mean()), float(cb[~yb].mean())
    ri = [LABELS.index("rule_full"), LABELS.index("rule_partial")]
    out = {}
    for _, r in reg.iterrows():
        c = np.array([r[f"n_pred_{l}"] for l in LABELS], dtype=float)
        q = c / c.sum()
        h = adjusted_shares(q, conf)[ri].sum()
        hs = np.array([adjusted_shares(q, cb_)[ri].sum() for cb_ in boots])
        cs = np.array([rogan_gladen(hh, t, f_) for hh, (t, f_) in zip(hs, chk)])
        out[r["key"]] = {"rows": int(r["rows"]), "raw_pred": round(float(q[ri].sum()), 4),
                         "haiku_scale": round(float(h), 4),
                         "haiku_scale_ci95": [round(float(np.percentile(hs, 2.5)), 4), round(float(np.percentile(hs, 97.5)), 4)],
                         "converter_scale": round(rogan_gladen(h, tpr, fpr), 4),
                         "converter_scale_ci95": [round(float(np.nanpercentile(cs, 2.5)), 4),
                                                  round(float(np.nanpercentile(cs, 97.5)), 4)]}
    (OUT / "retrained_estimate.json").write_text(json.dumps(out, indent=1), encoding="utf-8")
    print({k: out[k] for k in ("all", "interventional")})
    figures()
    return 0


# ------------------------------------------------------------------------------------------------ figures
def figures() -> None:
    from ctm.analysis.figstyle import GREY, LINESTYLES, MARKERS, OKABE_ITO, apply_style, save

    apply_style()
    import matplotlib.pyplot as plt

    fig_dir = REPO / "docs" / "figures"
    val = json.loads((EXP4 / "validation.json").read_text(encoding="utf-8"))
    rv = json.loads((OUT / "retrain_validation.json").read_text(encoding="utf-8"))
    ag = json.loads((OUT / "agreement.json").read_text(encoding="utf-8"))
    de = json.loads((OUT / "direct_estimate.json").read_text(encoding="utf-8"))
    re_ = json.loads((OUT / "retrained_estimate.json").read_text(encoding="utf-8"))
    old = json.loads((EXP4 / "estimates.json").read_text(encoding="utf-8"))

    # Figure 1: validation
    fig, (ax, bx) = plt.subplots(1, 2, figsize=(6.5, 4.0))
    curves = [(val["C_cv_all"]["unseen_text_rows"], "Converter labels: CV, five diseases + cancer"),
              (val["B_transfer_cancer"]["unseen_text_rows"], "Converter labels: five-disease model on cancer"),
              (rv["unseen_text_rows"], "Registry sample (Haiku labels): CV by trial")]
    for i, (r, lab) in enumerate(curves):
        cal = [c for c in r["rule_any"]["calibration"] if c["n"] >= 20]
        ax.plot([c["mean_pred"] for c in cal], [c["observed"] for c in cal], color=OKABE_ITO[i], marker=MARKERS[i],
                ls=LINESTYLES[i], label=f"{lab} (n = {r['rows']:,}, ECE {r['rule_any']['ece_10bins']:.3f})")
    ax.plot([0, 1], [0, 1], color=GREY, lw=0.8, ls=":")
    ax.set_xlim(0, 1); ax.set_ylim(0, 1)
    ax.set_xlabel("Predicted P(rule, full or partial)")
    ax.set_ylabel("Observed share labelled rule")
    ax.set_title("Classifier calibration, held-out texts", fontsize=9)
    ax.legend(fontsize=6.3, loc="upper left", bbox_to_anchor=(0.0, -0.2))
    cm = ag["confusion_rows_converter_cols_haiku"]
    mat = np.array([[cm[r][c] for c in LABELS] for r in LABELS], dtype=float)
    rown = mat / np.maximum(mat.sum(1, keepdims=True), 1)
    im = bx.imshow(rown * 100, cmap="cividis", vmin=0, vmax=100)
    short = ["Full", "Partial", "Text", "Unobs.", "Human", "Not pt."]
    for i in range(K):
        for j in range(K):
            bx.text(j, i, f"{int(mat[i, j])}", ha="center", va="center", fontsize=7,
                    color="white" if rown[i, j] < 0.55 else "black")
    bx.set_xticks(range(K), short, rotation=35, ha="right", fontsize=7)
    bx.set_yticks(range(K), [f"{s} ({int(mat[i].sum())})" for i, s in enumerate(short)], fontsize=7)
    bx.set_xlabel("Haiku 5.5 label")
    bx.set_ylabel("Converter label")
    bx.grid(False)
    bx.set_title(f"Agreement check, n = {ag['n']}: rule vs not {100 * ag['binary_rule_agreement']:.1f}%\n"
                 f"(95% {100 * ag['binary_wilson95'][0]:.1f}-{100 * ag['binary_wilson95'][1]:.1f}%), "
                 f"6-class {100 * ag['accuracy_6class']:.1f}%, kappa {ag['kappa_6class']:.2f}", fontsize=8)
    cbar = fig.colorbar(im, ax=bx, fraction=0.046, pad=0.03)
    cbar.set_label("Row share (%)", fontsize=7)
    fig.suptitle("Translatable-or-not: classifier validation and model-vs-converter agreement", fontsize=10)
    fig.tight_layout()
    save(fig, fig_dir, "exp4_classifier_validation")
    plt.close(fig)

    # Figure 2: estimates
    fig = plt.figure(figsize=(6.5, 4.8))
    gs = fig.add_gridspec(2, 2, width_ratios=[1.2, 1], height_ratios=[2.4, 1])
    ax = fig.add_subplot(gs[0, 0])
    cx = fig.add_subplot(gs[1, 0], sharex=ax)
    bx = fig.add_subplot(gs[:, 1])
    yrs = [y for y in range(2005, 2027) if f"year|{y}" in re_]
    c = np.array([re_[f"year|{y}"]["converter_scale"] for y in yrs]) * 100
    lo = np.array([re_[f"year|{y}"]["converter_scale_ci95"][0] for y in yrs]) * 100
    hi = np.array([re_[f"year|{y}"]["converter_scale_ci95"][1] for y in yrs]) * 100
    ax.plot(yrs, c, color=OKABE_ITO[0], marker=MARKERS[0], label="Retrained classifier, all rows")
    ax.fill_between(yrs, lo, hi, color=OKABE_ITO[0], alpha=0.18, lw=0)
    dy = [y for y in yrs if f"year|{y}" in de["by"]]
    dc = np.array([de["by"][f"year|{y}"]["converter_scale"] for y in dy]) * 100
    dlo = np.array([de["by"][f"year|{y}"]["converter_scale_ci95"][0] for y in dy]) * 100
    dhi = np.array([de["by"][f"year|{y}"]["converter_scale_ci95"][1] for y in dy]) * 100
    ax.errorbar(dy, dc, yerr=[dc - dlo, dhi - dc], fmt="s", color=OKABE_ITO[1], ms=3.5, capsize=2, mfc="none",
                label="Direct: labelled sample")
    oy = [y for y in yrs if f"year|{y}" in old["final"]["estimates"]]
    ax.plot(oy, [old["final"]["estimates"][f"year|{y}"]["rule_any"]["corrected"] * 100 for y in oy], color=GREY,
            ls="--", lw=1, label="Earlier classifier (converter labels only)")
    ax.set_ylim(0, 50)
    ax.set_ylabel("Rule share of rows (%)")
    ax.tick_params(labelbottom=False)
    ax.legend(fontsize=6.5, loc="lower left")
    ax.set_title("By year (95% intervals)", fontsize=9)
    cx.bar(yrs, [re_[f"year|{y}"]["rows"] / 1e3 for y in yrs], color=GREY, width=0.8)
    cx.set_ylabel("Rows (thousands)")
    cx.set_xlabel("Year of first posting of the trial")
    grp = sorted([k.split("|", 1)[1] for k in re_ if k.startswith("group|")], key=lambda g: re_[f"group|{g}"]["converter_scale"])
    yy = np.arange(len(grp))
    gc = np.array([re_[f"group|{g}"]["converter_scale"] for g in grp]) * 100
    glo = np.array([re_[f"group|{g}"]["converter_scale_ci95"][0] for g in grp]) * 100
    ghi = np.array([re_[f"group|{g}"]["converter_scale_ci95"][1] for g in grp]) * 100
    bx.errorbar(gc, yy, xerr=[gc - glo, ghi - gc], fmt="o", color=OKABE_ITO[0], ms=4, capsize=2, label="Retrained classifier")
    dg = [g for g in grp if f"group|{g}" in de["by"]]
    dgy = [grp.index(g) + 0.25 for g in dg]
    dgc = np.array([de["by"][f"group|{g}"]["converter_scale"] for g in dg]) * 100
    dglo = np.array([de["by"][f"group|{g}"]["converter_scale_ci95"][0] for g in dg]) * 100
    dghi = np.array([de["by"][f"group|{g}"]["converter_scale_ci95"][1] for g in dg]) * 100
    bx.errorbar(dgc, dgy, xerr=[dgc - dglo, dghi - dgc], fmt="s", color=OKABE_ITO[1], ms=3.5, capsize=2, mfc="none",
                label="Direct: labelled sample")
    bx.set_yticks(yy, [f"{g} ({re_[f'group|{g}']['rows'] / 1e6:.2f} M)" for g in grp], fontsize=7)
    bx.set_xlim(0, 60)
    bx.set_xlabel("Rule share of rows (%)")
    bx.set_title("By condition group (rows in millions)", fontsize=9)
    bx.legend(fontsize=6.5, loc="upper left", bbox_to_anchor=(-0.05, -0.12))
    d = de["rule_any"]
    fig.suptitle(f"Registry rows our converter would turn into a rule: direct estimate {100 * d['converter_scale']:.1f}% "
                 f"(95% {100 * d['converter_scale_ci95'][0]:.1f}-{100 * d['converter_scale_ci95'][1]:.1f}%, "
                 f"n = {d['rows']:,} labelled rows)", fontsize=9.5)
    fig.tight_layout()
    save(fig, fig_dir, "exp4_registry_rule_share")
    plt.close(fig)

    r = re_["all"]
    cap = (
        "Experiment 4 figures (generated by scripts/exp4_label_sample.py final; numbers in data/processed/stats/exp4/)\n\n"
        "exp4_classifier_validation: left, reliability of the summed probability of 'rule' (full + partial) on held-out "
        "rows whose text was not in the training part; folds by trial. Two curves use the converter's labels "
        "(data/processed/rules/full_a); the third is the classifier retrained on the registry sample labelled by "
        "Haiku 5.5 (classification-only prompt, src/ctm/analysis/label_prompt.py) plus the converter labels, "
        "cross-validated on the registry sample against the Haiku labels. Right: agreement check, "
        f"{ag['n']} converter-labelled texts drawn at random with seed 6893, stratified by the converter's label; "
        "cell numbers are counts, colour is the share of the row.\n\n"
        "exp4_registry_rule_share: share of criterion rows our converter would turn into a rule (full or partial). "
        f"Direct estimate: {d['rows']:,} labelled rows of a uniform random sample of 30,000 of the 7,464,625 rows "
        "(seed 6893), Haiku labels converted to the converter's scale with the Rogan-Gladen correction from the "
        "agreement check; 95% interval from a joint bootstrap of sample rows and check items. Retrained classifier: "
        "all 7,464,625 rows, predicted-label counts corrected with the classifier's cross-validated confusion matrix "
        "(Haiku scale) and then with the agreement check (converter scale); 95% interval from a joint bootstrap "
        f"(CV trials x check items). Overall retrained estimate {100 * r['converter_scale']:.1f}% "
        f"(95% {100 * r['converter_scale_ci95'][0]:.1f}-{100 * r['converter_scale_ci95'][1]:.1f}%). Dashed grey: the "
        "earlier classifier trained on converter labels only. Year = first posting of the trial (only years with at "
        "least 300 sampled rows get a direct point); condition groups from the trial's MeSH terms and ancestors. "
        "Both labellers are models: the converter's own output and a second model's reading of it, not ground "
        "truth.\n")
    (fig_dir / "captions_exp4.txt").write_text(cap, encoding="utf-8", newline="\n")


# ------------------------------------------------------------------------------------------------ verify
def cmd_verify(a) -> int:
    rows = {"exp4:label:check": [], "exp4:label:registry": []}
    total = 0.0
    with open(LEDGER, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                r = json.loads(line)
                total += r.get("usd", 0.0)
                if r.get("purpose") in rows:
                    rows[r["purpose"]].append(r)
    res = {"ledger_total": round(total, 6), "ledger_start": START_LEDGER_USD,
           "delta": round(total - START_LEDGER_USD, 6)}
    for p, rr in rows.items():
        keys = [(r.get("batch_id"), r.get("custom_id")) for r in rr]
        u = {k: sum(int(r["usage"].get(k, 0) or 0) for r in rr) for k in
             ("input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens")}
        res[p] = {"paid_rows": len(rr), "usd": round(sum(r["usd"] for r in rr), 6),
                  "duplicate_paid_rows": len(keys) - len(set(keys)),
                  "rows_with_cache_read": sum(1 for r in rr if r["usage"].get("cache_read_input_tokens", 0) > 0),
                  "rows_with_cache_write": sum(1 for r in rr if r["usage"].get("cache_creation_input_tokens", 0) > 0),
                  "usd_per_request": round(sum(r["usd"] for r in rr) / max(len(rr), 1), 7), "tokens": u,
                  "by_batch": {}}
        for r in rr:
            b = res[p]["by_batch"].setdefault(r["batch_id"], {"rows": 0, "usd": 0.0})
            b["rows"] += 1
            b["usd"] = round(b["usd"] + r["usd"], 6)
    for name in ("check", "registry"):
        files = sorted((OUT / "batches" / name).glob("*.json"))
        st = {"batch_files": len([p for p in files if p.name.startswith("msgbatch_")]),
              "intent_files": len([p for p in files if p.name.startswith(("intent-", "abandoned-intent-"))]),
              "requests": 0, "answered": 0, "failed": {}, "items_in_answers": 0, "items_without_label": 0}
        for p in files:
            if not p.name.startswith("msgbatch_"):
                continue
            s = json.loads(p.read_text(encoding="utf-8"))
            st["requests"] += len(s["requests"])
            st["answered"] += len(s.get("answers", {}))
            for v in s.get("failed", {}).values():
                st["failed"][v] = st["failed"].get(v, 0) + 1
        items = set_items(name) if (OUT / ("check_sample.csv" if name == "check" else "registry_sample.parquet")).exists() else None
        if items is not None and (OUT / f"labels_{name}.csv").exists():
            lab = pd.read_csv(OUT / f"labels_{name}.csv")
            m = items.merge(lab[["text_hash", "polarity", "label"]], on=["text_hash", "polarity"], how="left")
            st["items"] = int(len(items))
            st["items_with_usable_label"] = int(m["label"].notna().sum())
            if name == "registry":
                s_ = sample_with_labels()
                st["sampled_rows_with_usable_label"] = int(s_["label"].notna().sum())
        res[name] = st
    (OUT / "verify.json").write_text(json.dumps(res, indent=1), encoding="utf-8")
    print(json.dumps(res, indent=1))
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("sample-check"); p.add_argument("--n", type=int, default=400)
    p = sub.add_parser("sample-registry"); p.add_argument("--n", type=int, default=30_000)
    p = sub.add_parser("run")
    p.add_argument("--set", choices=["check", "registry"], required=True)
    p.add_argument("--max-usd", type=float, required=True)
    p.add_argument("--batch-requests", type=int, default=250)
    p.add_argument("--max-wait-h", type=float, default=12.0)
    sub.add_parser("check-report")
    p = sub.add_parser("analyze"); p.add_argument("--n-boot", type=int, default=2000)
    p = sub.add_parser("retrain"); p.add_argument("--old-weight", type=float, default=1.0)
    p = sub.add_parser("apply-retrained"); p.add_argument("--batch-size", type=int, default=100_000)
    p = sub.add_parser("final"); p.add_argument("--n-boot", type=int, default=1000)
    sub.add_parser("verify")
    a = ap.parse_args(argv)
    if a.cmd == "run" and a.batch_requests > 10_000:
        raise SystemExit("--batch-requests is at most 10,000")
    return {"sample-check": cmd_sample_check, "sample-registry": cmd_sample_registry, "run": cmd_run,
            "check-report": cmd_check_report, "analyze": cmd_analyze, "retrain": cmd_retrain,
            "apply-retrained": cmd_apply_retrained, "final": cmd_final, "verify": cmd_verify}[a.cmd](a)


if __name__ == "__main__":
    raise SystemExit(main())
