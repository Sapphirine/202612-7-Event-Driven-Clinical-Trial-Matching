import numpy as np
import pytest

from ctm.analysis.conditions import NO_MESH, broad_groups, focus_matcher, period_of
from ctm.analysis.translatable import (
    PriceAccumulator, adjusted_shares, batch_cost, binomial_half_width, bootstrap_groups, calibration_table,
    confusion_rates, expected_calibration_error, label_of, model_text, rogan_gladen, shares,
)


def test_label_of():
    assert label_of({"status": "rule", "meta": {"opaque": []}}) == "rule_full"
    assert label_of({"status": "rule", "meta": {"opaque": [{"why": "data"}]}}) == "rule_partial"
    assert label_of({"status": "human", "meta": {}}) == "human"
    with pytest.raises(ValueError):
        label_of({"status": "odd", "meta": {}})
    assert model_text("Age > 18", "inclusion") == "__inclusion__ Age > 18"


def test_confusion_and_adjusted_shares_recover_truth():
    conf = np.array([[0.8, 0.2], [0.1, 0.9]])
    true = np.array([0.3, 0.7])
    q = conf.T @ true
    np.testing.assert_allclose(adjusted_shares(q, conf), true, atol=1e-6)
    assert rogan_gladen(q[0], tpr=0.8, fpr=0.1) == pytest.approx(0.3)
    assert np.isnan(rogan_gladen(0.5, 0.4, 0.6))


def test_confusion_rates_missing_class_is_identity():
    c = confusion_rates(np.array([0, 0, 1]), np.array([0, 1, 1]), 3)
    np.testing.assert_allclose(c[0], [0.5, 0.5, 0])
    np.testing.assert_allclose(c[2], [0, 0, 1])


def test_bootstrap_keeps_groups_whole():
    groups = np.array(["a", "a", "b", "c", "c", "c"])
    for idx in bootstrap_groups(groups, 5, seed=1):
        g = groups[idx]
        for name, size in (("a", 2), ("c", 3)):
            assert (g == name).sum() % size == 0


def test_calibration():
    p = np.array([0.05, 0.15, 0.95, 0.85])
    y = np.array([0, 0, 1, 1])
    tab = calibration_table(p, y, bins=10)
    assert sum(t["n"] for t in tab) == 4
    assert expected_calibration_error(p, y) == pytest.approx(0.1)


def test_price_fit_recovers_prices():
    acc = PriceAccumulator()
    rng = np.random.default_rng(0)
    for _ in range(50):
        u = {"input_tokens": int(rng.integers(100, 2000)), "output_tokens": int(rng.integers(10, 500)),
             "cache_read_input_tokens": int(rng.integers(0, 5000)), "cache_write_5m": int(rng.integers(0, 3000)),
             "cache_write_1h": 0}
        usd = (u["input_tokens"] * 1 + u["output_tokens"] * 5 + u["cache_read_input_tokens"] * 0.1
               + u["cache_write_5m"] * 1.25) / 1e6
        acc.add({"model": "m", "mode": "batch", "usage": u, "usd": usd})
    (f,) = acc.fit()
    assert f.usd_per_mtok["input_tokens"] == pytest.approx(1.0, abs=1e-6)
    assert f.usd_per_mtok["output_tokens"] == pytest.approx(5.0, abs=1e-6)
    assert f.usd_per_mtok["cache_write_1h"] is None


def test_batch_cost_counts_requests_and_prefix():
    price = {"input_tokens": 1.0, "output_tokens": 5.0, "cache_read_input_tokens": 0.1, "cache_write_5m": 1.25}
    c = batch_cost(100, 30, 25, 1000, 50, 10, 20, price, prefix_cached=False)
    assert c["requests"] == 4
    assert c["usd"] == pytest.approx((100 * 30 + 4 * 50 + 4 * 1000) / 1e6 + (100 * 10 + 4 * 20) * 5 / 1e6)
    cached = batch_cost(100, 30, 25, 1000, 50, 10, 20, price, prefix_cached=True)
    assert cached["usd"] < c["usd"]
    assert binomial_half_width(0.5, 100) == pytest.approx(0.098, abs=1e-3)
    np.testing.assert_allclose(shares(np.array([0, 1, 1]), 3), [1 / 3, 2 / 3, 0])


def test_conditions_helpers():
    rule = {"asthma": {"cond": r"\basthma", "cond_not": None, "mesh": r"asthma.*|status asthmaticus"},
            "hypertension": {"cond": r"\bhypertensi(on|ve)\b", "cond_not": r"pulmonary", "mesh": r"hypertension"}}
    f = focus_matcher(rule)
    assert f(["Severe Asthma"], None) == ["asthma"]
    assert f(["Pulmonary Hypertension"], []) == []
    assert f([], ["Hypertension"]) == ["hypertension"]
    assert broad_groups([], None) == [NO_MESH]
    assert broad_groups(["Asthma"], ["Respiratory Tract Diseases", "Lung Diseases"]) == ["Respiratory"]
    assert period_of(2005) == "1999-2005" and period_of(2026) == "2021-2026"
