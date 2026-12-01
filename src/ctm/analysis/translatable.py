"""Experiment 4 helpers: training labels from the converter's output, prevalence correction with an
interval, and a counted cost model for a paid validation sample.

Labels come from our own converter (``data/processed/rules/full_a/``), so every number derived from them means
"what our converter, with our data catalogue, would turn into a rule", not a ground truth.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Iterable, Iterator

import numpy as np

LABELS = ["rule_full", "rule_partial", "text", "unobservable", "human", "not_patient"]
RULE_LABELS = ("rule_full", "rule_partial")


def label_of(record: dict) -> str:
    """Six-way label of one converted criterion: ``rule`` is split by whether it carries opaque parts."""
    st = record["status"]
    if st == "rule":
        return "rule_partial" if record.get("meta", {}).get("opaque") else "rule_full"
    if st not in LABELS:
        raise ValueError(f"unknown status {st!r}")
    return st


def model_text(text: str, polarity: str) -> str:
    """Classifier input: the polarity as a token in front of the criterion text."""
    return f"__{polarity or 'unknown'}__ {text}"


def iter_jsonl(path) -> Iterator[dict]:
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                yield json.loads(line)


# --------------------------------------------------------------------------------------- prevalence correction
def confusion_rates(y_true: np.ndarray, y_pred: np.ndarray, k: int) -> np.ndarray:
    """Row-normalised confusion matrix C[i, j] = P(pred = j | true = i) for integer labels 0..k-1.

    A class absent from ``y_true`` gets the identity row (no information, no correction)."""
    c = np.zeros((k, k), dtype=float)
    np.add.at(c, (y_true, y_pred), 1.0)
    rows = c.sum(axis=1, keepdims=True)
    out = np.divide(c, rows, out=np.zeros_like(c), where=rows > 0)
    for i in np.where(rows[:, 0] == 0)[0]:
        out[i, i] = 1.0
    return out


def adjusted_shares(pred_shares: np.ndarray, conf: np.ndarray) -> np.ndarray:
    """Adjusted classify-and-count: find true shares p >= 0, sum 1, with conf.T @ p closest to the predicted
    shares q (non-negative least squares, then renormalised)."""
    from scipy.optimize import nnls

    q = np.asarray(pred_shares, dtype=float)
    k = len(q)
    # append a heavily weighted row that enforces sum(p) = 1
    a = np.vstack([conf.T, 1e3 * np.ones((1, k))])
    b = np.concatenate([q, [1e3]])
    p, _ = nnls(a, b)
    s = p.sum()
    return p / s if s > 0 else q


def rogan_gladen(q: float, tpr: float, fpr: float) -> float:
    """Binary corrected prevalence (q - fpr) / (tpr - fpr), clipped to [0, 1]."""
    d = tpr - fpr
    if d <= 0:
        return float("nan")
    return float(min(1.0, max(0.0, (q - fpr) / d)))


def bootstrap_groups(groups: np.ndarray, n_boot: int, seed: int) -> Iterator[np.ndarray]:
    """Yield row-index arrays of a cluster bootstrap that resamples whole groups (e.g. trials) with replacement."""
    rng = np.random.default_rng(seed)
    uniq, inv = np.unique(groups, return_inverse=True)
    order = np.argsort(inv, kind="stable")
    bounds = np.searchsorted(inv[order], np.arange(len(uniq) + 1))
    members = [order[bounds[i]:bounds[i + 1]] for i in range(len(uniq))]
    for _ in range(n_boot):
        pick = rng.integers(0, len(uniq), size=len(uniq))
        yield np.concatenate([members[i] for i in pick])


def calibration_table(prob: np.ndarray, y: np.ndarray, bins: int = 10) -> list[dict]:
    """Reliability table for a binary probability: per equal-width bin, mean predicted vs observed rate."""
    edges = np.linspace(0, 1, bins + 1)
    idx = np.clip(np.digitize(prob, edges[1:-1]), 0, bins - 1)
    out = []
    for b in range(bins):
        m = idx == b
        n = int(m.sum())
        out.append({"bin_lo": float(edges[b]), "bin_hi": float(edges[b + 1]), "n": n,
                    "mean_pred": float(prob[m].mean()) if n else None,
                    "observed": float(y[m].mean()) if n else None})
    return out


def brier(prob: np.ndarray, y: np.ndarray) -> float:
    return float(np.mean((prob - y) ** 2))


def expected_calibration_error(prob: np.ndarray, y: np.ndarray, bins: int = 10) -> float:
    tab = calibration_table(prob, y, bins)
    n = len(prob)
    return float(sum(t["n"] / n * abs(t["mean_pred"] - t["observed"]) for t in tab if t["n"]))


# --------------------------------------------------------------------------------------- cost model
USAGE_FIELDS = ("input_tokens", "output_tokens", "cache_read_input_tokens", "cache_write_5m", "cache_write_1h")


def usage_vector(usage: dict) -> list[float]:
    """Token counts of one ledger row in USAGE_FIELDS order. Older rows only have
    ``cache_creation_input_tokens``; that is counted as a 5-minute write."""
    w5 = usage.get("cache_write_5m")
    w1 = usage.get("cache_write_1h")
    if w5 is None and w1 is None:
        w5, w1 = usage.get("cache_creation_input_tokens", 0) or 0, 0
    return [float(usage.get("input_tokens", 0) or 0), float(usage.get("output_tokens", 0) or 0),
            float(usage.get("cache_read_input_tokens", 0) or 0), float(w5 or 0), float(w1 or 0)]


@dataclass
class PriceFit:
    model: str
    mode: str
    rows: int
    usd_total: float
    usd_per_mtok: dict          # field -> fitted US$ per million tokens (None when the field never occurs)
    max_abs_residual: float     # largest |fitted - recorded| over the rows, US$
    tokens_total: dict


class PriceAccumulator:
    """Streams ledger rows and fits recorded ``usd`` = sum(price_f * tokens_f) by least squares per
    (model, mode). Only 5x5 normal equations are kept, so the ledger never has to fit in memory."""

    def __init__(self) -> None:
        self._xtx: dict = {}
        self._xty: dict = {}
        self._n: dict = {}
        self._usd: dict = {}
        self._tok: dict = {}
        self._rows: dict = {}

    def add(self, row: dict) -> None:
        key = (row.get("model"), row.get("mode"))
        x = np.array(usage_vector(row.get("usage") or {}))
        y = float(row.get("usd") or 0.0)
        if key not in self._xtx:
            self._xtx[key] = np.zeros((5, 5))
            self._xty[key] = np.zeros(5)
            self._n[key] = 0
            self._usd[key] = 0.0
            self._tok[key] = np.zeros(5)
            self._rows[key] = []
        self._xtx[key] += np.outer(x, x)
        self._xty[key] += x * y
        self._n[key] += 1
        self._usd[key] += y
        self._tok[key] += x
        if len(self._rows[key]) < 5000:          # kept only to report the fit residual
            self._rows[key].append((x, y))

    def fit(self) -> list[PriceFit]:
        out = []
        for key in sorted(self._xtx, key=lambda k: (str(k[0]), str(k[1]))):
            used = self._tok[key] > 0
            beta = np.zeros(5)
            if used.any():
                a = self._xtx[key][np.ix_(used, used)]
                b = self._xty[key][used]
                beta[used] = np.linalg.lstsq(a, b, rcond=None)[0]
            res = max((abs(float(x @ beta) - y) for x, y in self._rows[key]), default=0.0)
            out.append(PriceFit(
                model=str(key[0]), mode=str(key[1]), rows=self._n[key], usd_total=round(self._usd[key], 6),
                usd_per_mtok={f: (round(float(beta[i]) * 1e6, 4) if used[i] else None)
                              for i, f in enumerate(USAGE_FIELDS)},
                max_abs_residual=round(res, 8),
                tokens_total={f: int(self._tok[key][i]) for i, f in enumerate(USAGE_FIELDS)}))
        return out


def batch_cost(n_items: int, mean_item_tokens: float, items_per_request: int, prefix_tokens: float,
               request_overhead_tokens: float, output_tokens_per_item: float, output_overhead_tokens: float,
               price_per_mtok: dict, prefix_cached: bool) -> dict:
    """Cost of labelling ``n_items`` criteria in requests of ``items_per_request``.

    Every request repeats a shared prefix (instructions + data catalogue). With ``prefix_cached`` the first
    request writes it to the 5-minute cache and the rest read it; otherwise every request pays it as input.
    """
    n_req = -(-n_items // items_per_request)
    var_in = n_items * mean_item_tokens + n_req * request_overhead_tokens
    out_tok = n_items * output_tokens_per_item + n_req * output_overhead_tokens
    p = {k: (v or 0.0) / 1e6 for k, v in price_per_mtok.items()}
    if prefix_cached:
        prefix_usd = prefix_tokens * p["cache_write_5m"] + (n_req - 1) * prefix_tokens * p["cache_read_input_tokens"]
    else:
        prefix_usd = n_req * prefix_tokens * p["input_tokens"]
    usd = var_in * p["input_tokens"] + out_tok * p["output_tokens"] + prefix_usd
    return {"n_items": n_items, "requests": n_req, "variable_input_tokens": round(var_in),
            "prefix_tokens_total": round(n_req * prefix_tokens), "output_tokens": round(out_tok),
            "usd": round(usd, 4)}


def binomial_half_width(p: float, n: int, z: float = 1.959964) -> float:
    """Half-width of a normal-approximation 95% interval for a share p estimated from n labels."""
    return float(z * np.sqrt(p * (1 - p) / n))


def shares(labels: Iterable[int], k: int, weights=None) -> np.ndarray:
    lab = np.asarray(list(labels) if not isinstance(labels, np.ndarray) else labels)
    w = np.ones(len(lab)) if weights is None else np.asarray(weights, dtype=float)
    s = np.bincount(lab, weights=w, minlength=k).astype(float)
    return s / s.sum() if s.sum() > 0 else s
