"""Experiment 4, paid validation sample: registry criteria labelled by Haiku 5.5 (Batch API, classification-only
prompt ``ctm.analysis.label_prompt``), on the judge's batch and ledger machinery (``ctm.analysis.label_batch``).

Steps (all outputs under data/processed/stats/exp4/label/; the judge ledger books every paid result):

    sample-check      400 converter-labelled texts, stratified by the converter's label (seed 6893)
    run --set check   label them (purpose exp4:label:check)
    check-report      agreement with the converter: accuracy, binary rule-vs-not with Wilson interval, kappa,
                      confusion matrix; exit code 3 when the binary agreement is below the gate (0.85)
    sample-check2     a second 400-text check set, same stratification, seed 20261202, none of the first 400 texts
    run --set check2 --prompt-version v2   label it with exp4-label-v2 (purpose exp4:label:check2_v2)
    check-report --set check2 --prompt-version v2   the same report and the same 0.85 gate
    sample-registry   30,000 criterion rows drawn uniformly from all 7,464,625 rows (seed 6893); each distinct
                      (text, polarity) is labelled once and its label applies to every sampled row carrying it
    run --set registry  label them (purpose exp4:label:registry[_v2]), at most --batch-requests requests per
                      batch; refused unless the check set of the same prompt version passed the gate
    sample-registry-sub   simple random subsample of the 30,000 registry rows: the first --rows rows in the order of
                      a seeded hash key of the row position (seed 6893, name "registry_sub"), so a larger --rows
                      extends the same subsample; items are ordered by their first row in that order
    plan --prompt-version v2   writes the fixed analysis plan of the subsample (analysis_plan_registry_sub_v2.json)
                      BEFORE any registry label exists
    run --set registry_sub --prompt-version v2   label the subsample (purpose exp4:label:registry_sub_v2); the same
                      two guards as the registry set, and refused unless EVERY pending request is admitted at the
                      admission estimate inside the limit (nothing may be left unsent at the tail); --dry-run does
                      the same with a fake Batch API, a copy of the ledger and a temporary batch folder
    analyze           direct estimate of the row-level rule share, corrected for Haiku-vs-converter disagreement
    analyze --set registry_sub --prompt-version v2   the planned analysis of the subsample, as fixed by ``plan``
    retrain           classifier retrained on the registry sample + the converter labels, trial-grouped CV
    apply-retrained   the retrained classifier over all 7,464,625 rows (streamed)
    final             corrected estimates of the retrained classifier, figures, captions
    verify            spend and result accounting from the ledger and ALL batch files

Every paid step takes ``--max-usd``: the limit on the judge ledger TOTAL handed to the spend guard. It must not be
above the ledger total at the start of this step + US$2.00 (``START_LEDGER_USD`` + ``STEP_CAP_USD``).

``--prompt-version`` (v1 default, v2) selects the prompt. v1 files keep their original names (batches/check,
labels_check.csv, agreement.json, check_merged.csv); v2 files carry the suffix ``_v2`` (batches/check2_v2,
labels_check2_v2.csv, agreement_check2_v2.json, merged_check2_v2.csv, labels_registry_v2.csv).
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
    LABELS, adjusted_shares, bootstrap_groups, confusion_rates, rogan_gladen,
)

PROC = REPO / "data" / "processed"
EXP4 = PROC / "stats" / "exp4"
OUT = EXP4 / "label"
CAPTIONS = EXP4 / "captions_exp4.txt"   # figure captions (git-ignored); the figures go to docs/figures/
LEDGER = PROC / "judge" / "spend_ledger.jsonl"
CATALOGUE = PROC / "rules" / "catalogue_v3.txt"
SEED = 6893
K = len(LABELS)
RULE = {"rule_full", "rule_partial"}
START_LEDGER_USD = 26.068436     # judge ledger total before this step (summed from the ledger)
STEP_CAP_USD = 2.00
JUDGE_LEDGER_CAP_USD = 35.0
GATE_BINARY = 0.85
SEED_CHECK2 = 20261202           # second check set: a different fixed seed, the first 400 texts excluded
PROMPTS = {"v1": "exp4-label-v1", "v2": "exp4-label-v2"}
ITEMS_PER_REQUEST = {"v1": 40, "v2": 10}
MAX_TOKENS = {"v1": 400, "v2": 1000}
# admission estimate per request (x1.5 safety in the guard). v1: 40 items. v2: 10 items; a request that misses the
# prompt cache pays the ~23,100-token prefix as a 5-minute cache write (US$0.00144) plus ~US$0.0002 of input/output.
EST_USD_PER_REQUEST = {"v1": 0.0012, "v2": 0.0016}
GATE_SET = {"v1": "check", "v2": "check2"}   # the check set whose gate a prompt version must pass
REGISTRY_SETS = ("registry", "registry_sub")  # sets that need a passed gate and full admission
SUB_NAME = "registry_sub"                     # name part of the subsample's hash key
SUB_ROWS = 8_200                              # default subsample size in rows (7,950 items, 795 v2 requests)
PV = "v1"                                     # prompt version of this invocation (set in main)


def tag(name: str, pv: str | None = None) -> str:
    """File / purpose tag of a set: v1 keeps the plain set name (original files), other versions add a suffix."""
    pv = pv or PV
    return name if pv == "v1" else f"{name}_{pv}"


def agreement_path(name: str, pv: str | None = None) -> Path:
    t = tag(name, pv)
    return OUT / ("agreement.json" if t == "check" else f"agreement_{t}.json")


def merged_path(name: str, pv: str | None = None) -> Path:
    t = tag(name, pv)
    return OUT / ("check_merged.csv" if t == "check" else f"merged_{t}.csv")


def _exp4():
    spec = importlib.util.spec_from_file_location("exp4_translatable", REPO / "scripts" / "exp4_translatable.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def ledger_total(path: Path | None = None) -> float:
    path = path or LEDGER                     # read at call time (the module constant can be replaced in tests)
    t = 0.0
    with open(path, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                t += json.loads(line).get("usd", 0.0)
    return t


# ------------------------------------------------------------------------------------------------ samples
CHECK_COLS = ["text_hash", "polarity", "text", "label_name", "nct_id", "source", "key"]


def draw_stratified(d: pd.DataFrame, seed: int, name: str, n: int, exclude: set | None = None):
    """``n`` distinct texts stratified by the converter's label, allocation proportional to the label shares of the
    candidate texts; inside a label the texts with the smallest seeded hash key. ``exclude``: text hashes that may
    not be drawn (they are removed before the allocation)."""
    d = d.drop_duplicates("text_hash")
    if exclude:
        d = d[~d["text_hash"].isin(exclude)]
    d = d.reset_index(drop=True).copy()
    d["key"] = [sample_key(seed, name, h) for h in d["text_hash"]]
    share = d["label_name"].value_counts() / len(d)
    alloc = (share * n).round().astype(int)
    alloc[alloc.idxmax()] += n - alloc.sum()
    parts = [d[d["label_name"] == lab].nsmallest(int(k), "key") for lab, k in alloc.items()]
    s = pd.concat(parts).sort_values("key").reset_index(drop=True)
    return s, alloc, len(d)


def _labelled_names() -> pd.DataFrame:
    df = _exp4().load_labelled()
    df["label_name"] = [LABELS[i] for i in df["label"]]
    return df


def cmd_sample_check(a) -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    s, alloc, nd = draw_stratified(_labelled_names(), SEED, "check", a.n)
    s[CHECK_COLS].to_csv(OUT / "check_sample.csv", index=False)
    print(f"check sample: {len(s)} texts; allocation {alloc.to_dict()} (proportional to the {nd} distinct labelled texts)")
    return 0


def cmd_sample_check2(a) -> int:
    """Second check set for a revised prompt: seed SEED_CHECK2 and none of the texts of the first check set, so a
    prompt written after reading the first set is not validated on the same items."""
    OUT.mkdir(parents=True, exist_ok=True)
    first = set(pd.read_csv(OUT / "check_sample.csv")["text_hash"])
    s, alloc, nd = draw_stratified(_labelled_names(), SEED_CHECK2, "check2", a.n, exclude=first)
    assert not set(s["text_hash"]) & first
    s[CHECK_COLS].to_csv(OUT / "check2_sample.csv", index=False)
    print(f"check2 sample: {len(s)} texts (seed {SEED_CHECK2}, {len(first)} first-check texts excluded); allocation "
          f"{alloc.to_dict()} (proportional to the {nd} remaining distinct labelled texts)")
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


def draw_registry_sub(s: pd.DataFrame, n_rows: int) -> pd.DataFrame:
    """Simple random subsample of the registry sample rows: the ``n_rows`` rows with the smallest seeded hash key of
    their row position. A subsample of a uniform random sample of rows is itself a uniform random sample of rows,
    and the key order makes the subsamples nested (more rows = the same rows plus more)."""
    if n_rows > len(s):
        raise SystemExit(f"--rows {n_rows} is larger than the registry sample ({len(s)} rows)")
    s = s.copy()
    s["key"] = [sample_key(SEED, SUB_NAME, str(int(p))) for p in s["row_pos"]]
    s = s.sort_values("key", kind="stable").reset_index(drop=True)
    s["rank"] = np.arange(1, len(s) + 1)
    return s.iloc[:n_rows].reset_index(drop=True)


def sub_items(rows: pd.DataFrame) -> pd.DataFrame:
    """Distinct (text, polarity) items in the order of their first row in key order: a larger subsample keeps
    these items in front and only appends new ones."""
    return rows.sort_values("key", kind="stable").drop_duplicates(["text_hash", "polarity"]).reset_index(drop=True)


def measured_usd_per_request(purpose: str = "exp4:label:check2_v2") -> tuple[float, int]:
    """Mean booked cost per request of a finished labelling run (from the judge ledger)."""
    usd, n = 0.0, 0
    with open(LEDGER, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                r = json.loads(line)
                if r.get("purpose") == purpose:
                    usd += r.get("usd", 0.0)
                    n += 1
    return (usd / n if n else float("nan")), n


def cost_summary(reqs, pv: str | None = None) -> dict:
    """Admission total (what the spend guard reserves), expected cost (tonight's measured mean per request) and the
    max_tokens worst case (the guard's own bound, summed over the requests)."""
    from ctm.analysis.label_batch import ClassifyClient
    from ctm.judge.batch_judge import SAFETY

    pv = pv or PV
    cl = ClassifyClient(CATALOGUE.read_text(encoding="utf-8"), max_tokens=MAX_TOKENS[pv], prompt_version=PROMPTS[pv])
    per = EST_USD_PER_REQUEST[pv] * SAFETY
    mean, n_meas = measured_usd_per_request()
    led = ledger_total()
    limit = START_LEDGER_USD + STEP_CAP_USD
    return {"requests": len(reqs), "admission_usd_per_request": round(per, 6),
            "admission_total_usd": round(len(reqs) * per, 6),
            "measured_usd_per_request": round(mean, 7), "measured_from_requests": n_meas,
            "expected_usd": round(len(reqs) * mean, 6),
            "max_tokens_worst_case_usd": round(sum(cl._worst(r, True) for r in reqs), 6),
            "ledger_now_usd": round(led, 6), "limit_usd": round(limit, 6), "room_usd": round(limit - led, 6),
            "fits_at_admission_estimate": bool(len(reqs) * per <= limit - led + 1e-12)}


def year_group(y) -> str:
    for lo, hi, name in YEAR_GROUPS:
        if lo <= int(y) <= hi:
            return name
    return "other"


def cmd_sample_registry_sub(a) -> int:
    """Draw the subsample (free). It carries each item's trial line (title and conditions), so the request text
    is fixed on disk. Refused when it would shrink a subsample that already has batch files."""
    global PV
    PV = "v2"
    dst = OUT / "registry_sub.parquet"
    if dst.exists() and any((OUT / "batches" / tag(SUB_NAME)).glob("msgbatch_*.json")):
        old = len(pd.read_parquet(dst, columns=["row_pos"]))
        if a.rows < old:
            raise SystemExit(f"registry_sub already has batch files for {old} rows; it can only be extended")
    rows = draw_registry_sub(pd.read_parquet(OUT / "registry_sample.parquet"), a.rows)
    ctx = trial_contexts(rows["nct_id"])
    rows["context"] = [ctx.get(n, "") for n in rows["nct_id"]]
    rows.to_parquet(dst, index=False)
    items = sub_items(rows)
    reqs, _ = build_groups(items, "v2")
    no_trial = int((items["context"] == "").sum())
    no_title = int(items["context"].str.startswith(" | ").sum())
    no_cond = int(items["context"].str.endswith("conditions: ").sum())
    meta = {"created": time.strftime("%Y-%m-%dT%H:%M:%S"), "rows": int(len(rows)),
            "of_registry_sample_rows": int(len(pd.read_parquet(OUT / "registry_sample.parquet", columns=["row_pos"]))),
            "draw": f"the {len(rows)} rows with the smallest sample_key({SEED}, '{SUB_NAME}', row_pos)",
            "trials": int(rows["nct_id"].nunique()), "items": int(len(items)),
            "items_per_request": ITEMS_PER_REQUEST["v2"],
            "items_without_trial_row": no_trial, "items_with_empty_title": no_title,
            "items_with_empty_conditions": no_cond,
            "rows_interventional": int(rows["interventional"].sum()),
            "rows_by_year_group": {g: int(c) for g, c in rows["year"].map(year_group).value_counts().sort_index().items()},
            "cost": cost_summary(reqs, "v2")}
    (OUT / "registry_sub_meta.json").write_text(json.dumps(meta, indent=1), encoding="utf-8")
    print(json.dumps(meta, indent=1))
    return 0


# ------------------------------------------------------------------------------------------------ paid run
def trial_contexts(nct_ids) -> dict[str, str]:
    """Trial line (title and conditions, as in the converter's requests) for each trial id, read from the registry
    trials table with a filter (only the needed rows are loaded)."""
    import pyarrow.dataset as ds

    from ctm.analysis.label_prompt import trial_context

    ids = sorted(set(nct_ids))
    d = ds.dataset(PROC / "trials", format="parquet")
    t = d.to_table(columns=["nct_id", "brief_title", "conditions"], filter=ds.field("nct_id").isin(ids)).to_pandas()
    return {n: trial_context(ti, c) for n, ti, c in zip(t["nct_id"], t["brief_title"], t["conditions"])}


def build_groups(items: pd.DataFrame, pv: str | None = None):
    """Requests of ITEMS_PER_REQUEST[pv] consecutive items. v2 items carry their trial line (column ``context``,
    added here when missing)."""
    from ctm.analysis.label_batch import group_id, group_request

    pv = pv or PV
    per = ITEMS_PER_REQUEST[pv]
    if pv != "v1" and "context" not in items:
        ctx = trial_contexts(items["nct_id"])
        items = items.assign(context=[ctx.get(n, "") for n in items["nct_id"]])
    reqs, members = [], {}
    for i in range(0, len(items), per):
        chunk = items.iloc[i:i + per]
        if pv == "v1":
            it = list(zip(chunk["polarity"], chunk["text"]))
        else:
            it = list(zip(chunk["polarity"], chunk["text"], chunk["context"]))
        gid = group_id(it, PROMPTS[pv])
        reqs.append(group_request(gid, it))
        members[gid] = list(zip(chunk["text_hash"], chunk["polarity"]))
    return reqs, members


def set_items(name: str) -> pd.DataFrame:
    if name in ("check", "check2"):
        return pd.read_csv(OUT / f"{name}_sample.csv")
    if name == SUB_NAME:
        return sub_items(pd.read_parquet(OUT / "registry_sub.parquet"))
    s = pd.read_parquet(OUT / "registry_sample.parquet")
    return s.drop_duplicates(["text_hash", "polarity"]).sort_values("row_pos").reset_index(drop=True)


def check_spend_limit(max_usd: float) -> None:
    limit = START_LEDGER_USD + STEP_CAP_USD
    if max_usd > limit + 1e-9 or max_usd > JUDGE_LEDGER_CAP_USD:
        raise SystemExit(f"--max-usd {max_usd} above the limit for this step (${limit:.6f})")


def check_gate_for_registry(pv: str) -> None:
    """The registry sample is labelled only with a prompt version whose own check set passed the gate."""
    p = agreement_path(GATE_SET[pv], pv)
    if not p.exists():
        raise SystemExit(f"registry run refused: no agreement report for prompt {PROMPTS[pv]} ({p.name}); run its "
                         f"check set first")
    rep = json.loads(p.read_text(encoding="utf-8"))
    if not rep.get("gate_passed") or rep.get("binary_rule_agreement", 0.0) < GATE_BINARY:
        raise SystemExit(f"registry run refused: prompt {PROMPTS[pv]} did not pass the gate on its check set "
                         f"(binary agreement {rep.get('binary_rule_agreement')} < {GATE_BINARY})")


def answered_qkeys(batch_dir: Path) -> set[str]:
    """Question keys that already have an answer in a collected batch file of this set."""
    done = set()
    for p in sorted(Path(batch_dir).glob("msgbatch_*.json")):
        st = json.loads(p.read_text(encoding="utf-8"))
        for cid, info in st.get("requests", {}).items():
            if cid in st.get("answers", {}):
                done.add(info["qkey"])
    return done


def check_full_admission(n_pending: int, max_usd: float, ledger_usd: float, pv: str | None = None) -> float:
    """A registry set is labelled only if EVERY pending request fits inside the limit at the admission estimate:
    the spend guard would otherwise send the first requests and leave the rest unsent, and the rest is not a random
    part of the set. Returns the admission total."""
    from ctm.judge.batch_judge import SAFETY

    per = EST_USD_PER_REQUEST[pv or PV] * SAFETY
    need, room = n_pending * per, max_usd - ledger_usd
    if need > room + 1e-12:
        raise SystemExit(f"run refused: {n_pending} pending requests need ${need:.6f} at the admission estimate "
                         f"(${per:.6f} each) but the room under the limit is ${room:.6f}; a partial run would leave "
                         f"the tail of the set unsent. Use a smaller subsample.")
    return need


class DryRunAPI:
    """Fake Batch API for ``run --dry-run``: no network; every item is answered 'T' with zero tokens."""

    def __init__(self):
        from types import SimpleNamespace as NS

        self.NS = NS
        self.created: list[tuple[str, int]] = []
        self.store: dict[str, list] = {}
        self.messages = NS(batches=NS(create=self.create, retrieve=self.retrieve, results=self.results,
                                      list=lambda limit=20: iter([])))

    def create(self, requests):
        bid = f"msgbatch_dryrun{len(self.created):03d}"
        self.created.append((bid, len(requests)))
        self.store[bid] = requests
        return self.NS(id=bid)

    def retrieve(self, bid):
        return self.NS(processing_status="ended")

    def results(self, bid):
        import re

        NS = self.NS
        out = []
        for r in self.store[bid]:
            text = r["params"]["messages"][0]["content"]
            ids = re.findall(r"^(\d+)\. \[", text, re.M)
            msg = NS(content=[NS(type="text", text="\n".join(f"{i} | dry run | T" for i in ids))],
                     stop_reason="end_turn", usage={"input_tokens": 0, "output_tokens": 0})
            out.append(NS(custom_id=r["custom_id"], result=NS(type="succeeded", message=msg)))
        return out


def _sha256(p: Path) -> str:
    import hashlib

    return hashlib.sha256(p.read_bytes()).hexdigest()


def cmd_run(a) -> int:
    from ctm.analysis.label_batch import LabelBatchRunner
    from ctm.judge.batch_judge import BatchJudgeConfig, qkey

    check_spend_limit(a.max_usd)
    if a.set in REGISTRY_SETS:
        check_gate_for_registry(PV)
    t = tag(a.set)
    items = set_items(a.set)
    reqs, members = build_groups(items)
    batch_dir = OUT / "batches" / t
    if a.set in REGISTRY_SETS:
        done = answered_qkeys(batch_dir)
        pending = [r for r in reqs if qkey(r) not in done]
        need = check_full_admission(len(pending), a.max_usd, ledger_total())
        print(f"full admission: {len(pending)} pending of {len(reqs)} requests, ${need:.6f} at the admission "
              f"estimate, inside the limit", flush=True)
    if a.dry_run:
        return dry_run(a, t, items, reqs)
    cfg = BatchJudgeConfig(max_usd=a.max_usd, ledger=LEDGER, batch_dir=batch_dir, cache_path=None,
                           model="claude-haiku-5-5", thinking="off", effort="low", chunk=a.batch_requests,
                           poll_s=30.0, max_wait_s=a.max_wait_h * 3600, purpose=f"exp4:label:{t}",
                           est_usd_per_request=EST_USD_PER_REQUEST[PV])
    log_path = OUT / f"run_{t}.log"

    def log(s: str) -> None:
        line = f"{time.strftime('%Y-%m-%dT%H:%M:%S')} {s}"
        print(line, flush=True)
        with open(log_path, "a", encoding="utf-8") as f:
            f.write(line + "\n")

    before = ledger_total()
    log(f"start {t} ({PROMPTS[PV]}): {len(items)} items in {len(reqs)} requests; ledger ${before:.6f}; "
        f"limit ${a.max_usd:.6f}")
    runner = LabelBatchRunner(cfg, CATALOGUE.read_text(encoding="utf-8"), max_tokens=MAX_TOKENS[PV],
                              prompt_version=PROMPTS[PV], log=log)
    got = runner.run(reqs)
    after = ledger_total()
    log(f"done {t}: answered {len(got)}/{len(reqs)} requests; ledger ${after:.6f} (+${after - before:.6f}); "
        f"stats {json.dumps(runner.stats)}")
    if runner.stats["not_sent_budget"]:
        log(f"WARNING: {runner.stats['not_sent_budget']} requests were not sent (spend guard)")
    write_labels(a.set, reqs, members)
    return 0


def dry_run(a, t: str, items: pd.DataFrame, reqs) -> int:
    """The same runner with a fake Batch API, a temporary copy of the judge ledger (so admission sees the real
    total) and a temporary batch folder. The real ledger and batch folder are checked to be untouched."""
    import shutil
    import tempfile

    from ctm.analysis.label_batch import LabelBatchRunner
    from ctm.judge.batch_judge import BatchJudgeConfig

    real_dir = OUT / "batches" / t
    files_before = sorted(p.name for p in real_dir.glob("*")) if real_dir.exists() else []
    sha_before, total_before = _sha256(LEDGER), ledger_total()
    tmp = Path(tempfile.mkdtemp(prefix="exp4_dryrun_"))
    try:
        shutil.copyfile(LEDGER, tmp / "ledger.jsonl")
        cfg = BatchJudgeConfig(max_usd=a.max_usd, ledger=tmp / "ledger.jsonl", batch_dir=tmp / "batches",
                               cache_path=None, model="claude-haiku-5-5", thinking="off", effort="low",
                               chunk=a.batch_requests, poll_s=0.0, max_wait_s=60, purpose=f"exp4:label:{t}",
                               est_usd_per_request=EST_USD_PER_REQUEST[PV])
        api = DryRunAPI()
        runner = LabelBatchRunner(cfg, CATALOGUE.read_text(encoding="utf-8"), max_tokens=MAX_TOKENS[PV],
                                  prompt_version=PROMPTS[PV], client_factory=lambda: api,
                                  log=lambda s: print("[dry run] " + s, flush=True))
        got = runner.run(reqs)
        n_items = sum(len(v["labels"]) for v in got.values())
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    files_after = sorted(p.name for p in real_dir.glob("*")) if real_dir.exists() else []
    res = {"set": t, "prompt": PROMPTS[PV], "items": int(len(items)), "requests_built": len(reqs),
           "batches_created": [n for _, n in api.created], "requests_sent": sum(n for _, n in api.created),
           "requests_answered": len(got), "items_answered": n_items,
           "not_sent_budget": runner.stats["not_sent_budget"],
           "ledger_unchanged": bool(_sha256(LEDGER) == sha_before and abs(ledger_total() - total_before) < 1e-12),
           "batch_folder_unchanged": files_before == files_after,
           "items_without_trial_line": int((items["context"].fillna("") == "").sum()) if "context" in items else None,
           "cost": cost_summary(reqs)}
    print(json.dumps(res, indent=1))
    ok = (res["requests_sent"] == len(reqs) and res["not_sent_budget"] == 0 and res["ledger_unchanged"]
          and res["batch_folder_unchanged"])
    return 0 if ok else 4


def write_labels(name: str, reqs=None, members=None) -> pd.DataFrame:
    """Item labels from ALL batch files of a set (answers matched through the question key of each request)."""
    from ctm.judge.batch_judge import qkey

    t = tag(name)
    if reqs is None:
        reqs, members = build_groups(set_items(name))
    by_q = {qkey(r): r.request_id for r in reqs}
    rows = []
    for p in sorted((OUT / "batches" / t).glob("msgbatch_*.json")):
        st = json.loads(p.read_text(encoding="utf-8"))
        for cid, info in st["requests"].items():
            gid = by_q.get(info["qkey"])
            if gid is None or cid not in st.get("answers", {}):
                continue
            labs = st["answers"][cid]["labels"]
            ev = st["answers"][cid].get("evidence", {})
            for i, (h, pol) in enumerate(members[gid], 1):
                row = {"text_hash": h, "polarity": pol, "label": labs.get(str(i)), "batch_id": st["batch_id"],
                       "custom_id": cid}
                if PV != "v1":
                    row["evidence"] = ev.get(str(i))
                rows.append(row)
    cols = ["text_hash", "polarity", "label", "batch_id", "custom_id"] + (["evidence"] if PV != "v1" else [])
    lab = pd.DataFrame(rows, columns=cols)
    lab = lab.drop_duplicates(["text_hash", "polarity"], keep="first")
    lab.to_csv(OUT / f"labels_{t}.csv", index=False)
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
    s = set_items(a.set)
    lab = write_labels(a.set)
    extra = ["evidence"] if "evidence" in lab else []
    m = s.merge(lab[["text_hash", "polarity", "label"] + extra], on=["text_hash", "polarity"], how="left")
    usable = m["label"].notna()
    rep = {"sample": int(len(s)), "usable_labels": int(usable.sum()),
           **agreement(m.loc[usable, "label_name"].to_numpy(), m.loc[usable, "label"].to_numpy())}
    rep["gate_binary"] = GATE_BINARY
    rep["gate_passed"] = bool(rep["binary_rule_agreement"] >= GATE_BINARY)
    if tag(a.set) != "check":                  # the v1 report keeps its original fields
        rep["set"], rep["prompt_version"] = a.set, PROMPTS[PV]
        if extra:
            rep["evidence_checks"] = evidence_checks(m[usable])
    agreement_path(a.set).write_text(json.dumps(rep, indent=1), encoding="utf-8")
    m.to_csv(merged_path(a.set), index=False)
    print(json.dumps(rep, indent=1))
    return 0 if rep["gate_passed"] else 3


def evidence_checks(m: pd.DataFrame) -> dict:
    """Descriptive only (labels are used as given): how many rule answers cite at least one catalogue id that
    exists, and how many cite an id that does not."""
    from ctm.analysis.label_prompt import cited_ids

    known = {line.split(" ", 1)[0] for line in CATALOGUE.read_text(encoding="utf-8").splitlines()
             if line[:1] in "CLMPE" and line.split(" ", 1)[0][1:].isdigit()}
    r = m[m["label"].isin(RULE)]
    ids = [cited_ids(e if isinstance(e, str) else "") for e in r["evidence"]]
    return {"rule_answers": int(len(r)),
            "citing_a_known_id": int(sum(any(i in known for i in x) for x in ids)),
            "citing_an_unknown_id": int(sum(any(i not in known for i in x) for x in ids)),
            "citing_no_id": int(sum(not x for x in ids))}


# ------------------------------------------------------------------------------------------------ planned analysis
# Fixed on 2026-12-02, after check2 passed and BEFORE any registry label existed (``plan`` writes it to disk with a
# timestamp; ``analyze --set registry_sub`` reads the file and refuses to run without it).
YEAR_GROUPS = [(1900, 2009, "1999-2009"), (2010, 2014, "2010-2014"), (2015, 2019, "2015-2019"),
               (2020, 2022, "2020-2022"), (2023, 2100, "2023-2026")]
CHECK2_SENS = (96, 133)        # labeller rule | converter rule, check2 (exp4-label-v2)
CHECK2_FPR = (22, 267)         # labeller rule | converter not rule, check2
CLASSIFIER_ESTIMATE = 0.257    # section 4 of doc 17: registry-wide rule share, converter scale
CLASSIFIER_RANGE = (0.25, 0.32)
PLAN_DRAWS = 10_000
PLAN_SEED = 6893
WIDE_HALF_WIDTH = 0.05         # a corrected interval wider than +/- 5 points does not sharpen the estimate
MIN_GROUP_ROWS = 300


def plan_path(pv: str | None = None) -> Path:
    return OUT / f"analysis_plan_{tag(SUB_NAME, pv)}.json"


def corrected_share(k: int, n: int, sens: tuple[int, int] = CHECK2_SENS, fpr: tuple[int, int] = CHECK2_FPR,
                    draws: int = PLAN_DRAWS, seed: int = PLAN_SEED) -> dict:
    """Raw labeller rule share k/n with its Wilson interval, and the misclassification-corrected share on the
    converter's scale, p = (q - fpr) / (sens - fpr), truncated to [0, 1]. Interval: parametric bootstrap that
    redraws q, sens and fpr as independent binomial proportions (n, 133 and 267 trials) from their observed values;
    draws with sens <= fpr have no estimate and are counted; percentiles over the rest."""
    q = k / n
    se, fp = sens[0] / sens[1], fpr[0] / fpr[1]
    lo, hi = wilson(k, n)
    point = float(min(1.0, max(0.0, (q - fp) / (se - fp)))) if se > fp else float("nan")
    rng = np.random.default_rng(seed)
    qd = rng.binomial(n, q, draws) / n
    sd = rng.binomial(sens[1], se, draws) / sens[1]
    fd = rng.binomial(fpr[1], fp, draws) / fpr[1]
    den = sd - fd
    ok = den > 0
    est = np.clip((qd[ok] - fd[ok]) / den[ok], 0.0, 1.0)
    clo, chi = (float(np.percentile(est, 2.5)), float(np.percentile(est, 97.5))) if ok.any() else (np.nan, np.nan)
    half = (chi - clo) / 2
    return {"rows": int(n), "labeller_rule_rows": int(k), "raw_share": round(q, 4),
            "raw_wilson95": [round(lo, 4), round(hi, 4)],
            "sensitivity": f"{sens[0]}/{sens[1]}", "false_positive_rate": f"{fpr[0]}/{fpr[1]}",
            "corrected_share": round(point, 4), "corrected_ci95": [round(clo, 4), round(chi, 4)],
            "corrected_half_width": round(half, 4), "draws": int(draws), "draws_without_estimate": int((~ok).sum()),
            "wide": bool(half > WIDE_HALF_WIDTH),
            "contains_classifier_estimate": bool(clo <= CLASSIFIER_ESTIMATE <= chi),
            "overlaps_classifier_range": bool(clo <= CLASSIFIER_RANGE[1] and chi >= CLASSIFIER_RANGE[0])}


def statement(r: dict) -> str:
    """The sentence fixed in advance for each possible outcome."""
    c, (lo, hi) = r["corrected_share"], r["corrected_ci95"]
    s = (f"corrected rule share {100 * c:.1f}% (95% {100 * lo:.1f}-{100 * hi:.1f}%), against the classifier's "
         f"{100 * CLASSIFIER_ESTIMATE:.1f}% and its plausible range {100 * CLASSIFIER_RANGE[0]:.0f}-"
         f"{100 * CLASSIFIER_RANGE[1]:.0f}%: ")
    if r["wide"]:
        return s + ("the interval is wider than +/-5 points, so the labelled sample does not sharpen the estimate; "
                    + ("it is consistent with the classifier's estimate." if r["contains_classifier_estimate"] else
                       "it does not contain the classifier's estimate."))
    if r["contains_classifier_estimate"]:
        return s + "consistent with the classifier's estimate."
    if r["overlaps_classifier_range"]:
        return s + "does not contain 25.7% but overlaps the 25-32% range."
    return s + "outside the classifier's range; the two estimates disagree."


def analysis_plan(pv: str = "v2") -> dict:
    """The plan as a dict (written by ``plan``). Includes a design-stage width under a HYPOTHETICAL labeller share
    (the share that maps exactly onto the classifier's 25.7%), not a result."""
    se, fp = CHECK2_SENS[0] / CHECK2_SENS[1], CHECK2_FPR[0] / CHECK2_FPR[1]
    q_h = fp + CLASSIFIER_ESTIMATE * (se - fp)
    design = {}
    for n in (1000, 8000, 100_000):
        r = corrected_share(round(q_h * n), n)
        design[str(n)] = {"corrected_ci95": r["corrected_ci95"], "half_width": r["corrected_half_width"]}
    return {
        "created": time.strftime("%Y-%m-%dT%H:%M:%S"), "fixed_before_registry_labels": True,
        "set": tag(SUB_NAME, pv), "prompt": PROMPTS[pv],
        "unit": "criterion row of the registry subsample (uniform random sample of rows); a row takes the label of "
                "its (text, polarity) item",
        "primary": "share of subsample rows the labeller calls rule (rule_full or rule_partial), Wilson 95% interval",
        "corrected": "p = (q - fpr) / (sens - fpr), truncated to [0, 1]; sens and fpr from check2 (converter vs "
                     "labeller, binary)",
        "check2_counts": {"sensitivity": list(CHECK2_SENS), "false_positive_rate": list(CHECK2_FPR)},
        "interval": f"parametric bootstrap, {PLAN_DRAWS} draws, seed {PLAN_SEED}: q ~ Bin(n, q)/n, sens ~ Bin(133, "
                    f"96/133)/133, fpr ~ Bin(267, 22/267)/267, independent; 2.5 and 97.5 percentiles of the truncated "
                    f"estimates; draws with sens <= fpr counted and left out",
        "groups": {"year_of_first_posting": [g for _, _, g in YEAR_GROUPS], "min_rows": MIN_GROUP_ROWS,
                   "same_correction_in_every_group": True},
        "missing_labels": "complete case; rows whose item has no usable label after the runner's retries are "
                          "dropped and counted; bounds with all of them counted as rule / as not rule are reported",
        "comparison": {"classifier_estimate": CLASSIFIER_ESTIMATE, "classifier_range": list(CLASSIFIER_RANGE)},
        "wide_if_half_width_above": WIDE_HALF_WIDTH,
        "if_wide": "the labelled sample does not sharpen the estimate",
        "assumptions": [
            "the two check2 rates, measured on 400 training-disease texts, hold for registry texts",
            "the converter scale is the target; by our own reading (doc 17, section 7.4) it is itself about 2-3 "
            "points low, which this correction does not remove",
            "the labeller's errors do not depend on the year group (the same rates correct every group)"],
        "design_stage_width_hypothetical": {"labeller_share_assumed": round(q_h, 4),
                                            "note": "labeller share that maps onto 25.7%; not a result",
                                            "by_rows": design},
    }


def cmd_plan(a) -> int:
    """Write the fixed analysis plan. Refused once registry labels exist, and refused if check2 on disk does not
    give the counts fixed in the code."""
    if PV == "v1":
        raise SystemExit("the plan is for prompt v2 (v1 failed its gate)")
    p = plan_path()
    if any((OUT / "batches" / tag(SUB_NAME)).glob("msgbatch_*.json")) or (OUT / f"labels_{tag(SUB_NAME)}.csv").exists():
        raise SystemExit("registry_sub labels already exist; the plan can no longer be written")
    conv, lab = check_pairs()
    yb, hb = np.isin(conv, list(RULE)), np.isin(lab, list(RULE))
    got = ((int(hb[yb].sum()), int(yb.sum())), (int(hb[~yb].sum()), int((~yb).sum())))
    if got != (CHECK2_SENS, CHECK2_FPR):
        raise SystemExit(f"check2 counts on disk {got} differ from the fixed counts {(CHECK2_SENS, CHECK2_FPR)}")
    plan = analysis_plan(PV)
    if p.exists():                                   # rewritten before any label: keep the first timestamp
        old = json.loads(p.read_text(encoding="utf-8"))
        plan["created_first"] = old.get("created_first", old["created"])
    p.write_text(json.dumps(plan, indent=1), encoding="utf-8")
    print(json.dumps(plan, indent=1))
    return 0


def first_batch_created(name: str) -> str | None:
    ts = []
    for p in (OUT / "batches" / tag(name)).glob("*.json"):
        try:
            ts.append(json.loads(p.read_text(encoding="utf-8")).get("created"))
        except (OSError, json.JSONDecodeError):
            continue
    ts = [x for x in ts if x]
    return min(ts) if ts else None


def planned_analysis(rows: pd.DataFrame) -> dict:
    """``rows``: subsample rows with columns ``label`` (NaN when unusable) and ``year``. Pure function of the rows
    and the fixed constants (tested on synthetic numbers)."""
    ok = rows["label"].notna()
    lab = rows[ok]
    isr = lab["label"].isin(RULE).to_numpy()
    n, k, miss = int(len(lab)), int(isr.sum()), int((~ok).sum())
    res = {"rows_in_subsample": int(len(rows)), "rows_with_usable_label": n, "rows_without_label": miss,
           "all": corrected_share(k, n)}
    res["all"]["statement"] = statement(res["all"])
    if miss:
        res["missing_bounds"] = {"all_missing_not_rule": corrected_share(k, n + miss),
                                 "all_missing_rule": corrected_share(k + miss, n + miss)}
    grp = lab["year"].map(year_group).to_numpy()
    by = {}
    for gi, (_, _, g) in enumerate(YEAR_GROUPS):
        m = grp == g
        by[g] = (corrected_share(int(isr[m].sum()), int(m.sum()), seed=PLAN_SEED + 1 + gi)
                 if m.sum() >= MIN_GROUP_ROWS else {"rows": int(m.sum()), "reported": False})
    res["by_year_group"] = by
    return res


# ------------------------------------------------------------------------------------------------ estimates
def sample_with_labels() -> pd.DataFrame:
    s = pd.read_parquet(OUT / "registry_sample.parquet")
    lab = pd.read_csv(OUT / f"labels_{tag('registry')}.csv")
    return s.merge(lab[["text_hash", "polarity", "label"]], on=["text_hash", "polarity"], how="left")


def check_pairs() -> tuple[np.ndarray, np.ndarray]:
    """Converter and model labels of the check set that gates the prompt version in use."""
    m = pd.read_csv(merged_path(GATE_SET[PV]))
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


def cmd_analyze_sub(a) -> int:
    """The planned analysis of the registry subsample; refuses to run without the plan file written before the
    first registry_sub batch."""
    p = plan_path()
    if not p.exists():
        raise SystemExit(f"no analysis plan ({p.name}); it must be written before the labels")
    plan = json.loads(p.read_text(encoding="utf-8"))
    created = plan.get("created_first", plan["created"])
    first = first_batch_created(SUB_NAME)
    rows = pd.read_parquet(OUT / "registry_sub.parquet")
    lab = pd.read_csv(OUT / f"labels_{tag(SUB_NAME)}.csv")
    rows = rows.merge(lab[["text_hash", "polarity", "label"]], on=["text_hash", "polarity"], how="left")
    res = {"plan_file": p.name, "plan_created": created, "first_batch_created": first,
           "plan_before_first_batch": bool(first is None or created < first), **planned_analysis(rows)}
    out = OUT / f"direct_estimate_{tag(SUB_NAME)}.json"
    out.write_text(json.dumps(res, indent=1), encoding="utf-8")
    print(json.dumps(res, indent=1))
    return 0


def cmd_analyze(a) -> int:
    if a.set == SUB_NAME:
        return cmd_analyze_sub(a)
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
    ag = json.loads(agreement_path(GATE_SET[PV]).read_text(encoding="utf-8"))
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
        f"{ag['n']} converter-labelled texts drawn at random with seed {SEED if PV == 'v1' else SEED_CHECK2}, "
        f"stratified by the converter's label (prompt {PROMPTS[PV]}); "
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
    CAPTIONS.parent.mkdir(parents=True, exist_ok=True)
    CAPTIONS.write_text(cap, encoding="utf-8", newline="\n")


# ------------------------------------------------------------------------------------------------ verify
VERIFY_SETS = [("check", "v1"), ("check2", "v2"), ("registry", "v1"), ("registry", "v2"), (SUB_NAME, "v2")]
SET_SOURCE = {"check": "check_sample.csv", "check2": "check2_sample.csv", "registry": "registry_sample.parquet",
              SUB_NAME: "registry_sub.parquet"}


def cmd_verify(a) -> int:
    global PV
    rows ={f"exp4:label:{tag(n, pv)}": [] for n, pv in VERIFY_SETS}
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
    for name, pv in VERIFY_SETS:
        PV = pv
        t = tag(name)
        files = sorted((OUT / "batches" / t).glob("*.json"))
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
        src = OUT / SET_SOURCE[name]
        items = set_items(name) if src.exists() else None
        if items is not None and (OUT / f"labels_{t}.csv").exists():
            lab = pd.read_csv(OUT / f"labels_{t}.csv")
            m = items.merge(lab[["text_hash", "polarity", "label"]], on=["text_hash", "polarity"], how="left")
            st["items"] = int(len(items))
            st["items_with_usable_label"] = int(m["label"].notna().sum())
            if name in REGISTRY_SETS:
                s_ = pd.read_parquet(src).merge(lab[["text_hash", "polarity", "label"]],
                                                on=["text_hash", "polarity"], how="left")
                st["sampled_rows"] = int(len(s_))
                st["sampled_rows_with_usable_label"] = int(s_["label"].notna().sum())
        res[t] = st
    (OUT / "verify.json").write_text(json.dumps(res, indent=1), encoding="utf-8")
    print(json.dumps(res, indent=1))
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    global PV
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    def pv_arg(p):
        p.add_argument("--prompt-version", choices=sorted(PROMPTS), default="v1",
                       help="labelling prompt: v1 = exp4-label-v1 (default), v2 = exp4-label-v2")

    p = sub.add_parser("sample-check"); p.add_argument("--n", type=int, default=400)
    p = sub.add_parser("sample-check2"); p.add_argument("--n", type=int, default=400)
    p = sub.add_parser("sample-registry"); p.add_argument("--n", type=int, default=30_000)
    p = sub.add_parser("sample-registry-sub"); p.add_argument("--rows", type=int, default=SUB_ROWS)
    p = sub.add_parser("plan"); pv_arg(p)
    p = sub.add_parser("run")
    p.add_argument("--set", choices=["check", "check2", "registry", SUB_NAME], required=True)
    p.add_argument("--max-usd", type=float, required=True)
    p.add_argument("--batch-requests", type=int, default=250)
    p.add_argument("--max-wait-h", type=float, default=12.0)
    p.add_argument("--dry-run", action="store_true",
                   help="fake Batch API, temporary ledger copy and batch folder; nothing is sent or booked")
    pv_arg(p)
    p = sub.add_parser("check-report"); p.add_argument("--set", choices=["check", "check2"], default="check"); pv_arg(p)
    p = sub.add_parser("analyze"); p.add_argument("--n-boot", type=int, default=2000)
    p.add_argument("--set", choices=["registry", SUB_NAME], default="registry"); pv_arg(p)
    p = sub.add_parser("retrain"); p.add_argument("--old-weight", type=float, default=1.0); pv_arg(p)
    p = sub.add_parser("apply-retrained"); p.add_argument("--batch-size", type=int, default=100_000)
    p = sub.add_parser("final"); p.add_argument("--n-boot", type=int, default=1000); pv_arg(p)
    sub.add_parser("verify")
    a = ap.parse_args(argv)
    PV = getattr(a, "prompt_version", "v1")
    if a.cmd == "run" and a.batch_requests > 10_000:
        raise SystemExit("--batch-requests is at most 10,000")
    return {"sample-check": cmd_sample_check, "sample-check2": cmd_sample_check2,
            "sample-registry": cmd_sample_registry, "sample-registry-sub": cmd_sample_registry_sub,
            "plan": cmd_plan, "run": cmd_run,
            "check-report": cmd_check_report, "analyze": cmd_analyze, "retrain": cmd_retrain,
            "apply-retrained": cmd_apply_retrained, "final": cmd_final, "verify": cmd_verify}[a.cmd](a)


if __name__ == "__main__":
    raise SystemExit(main())
