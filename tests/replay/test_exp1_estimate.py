"""scripts/exp1_segment_estimate.py: per-arm requests from a counting replay, cache hits, ledger prices."""

from __future__ import annotations

import importlib.util
import json
import sqlite3
from pathlib import Path

from ctm.replay.partition import Partition
from ctm.replay.rulesets import load_ruleset
from ctm.replay.runner import build_metrics, merge
from ctm.replay.source import load_patients

REPO = Path(__file__).resolve().parents[2]


def _script():
    spec = importlib.util.spec_from_file_location("exp1_segment_estimate",
                                                  REPO / "scripts" / "exp1_segment_estimate.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _cache(path: Path, keys, service: str, pv: str) -> None:
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE answers_v2 (text_hash TEXT, facts_hash TEXT, prompt_version TEXT, service TEXT, "
               "verdict TEXT, confidence REAL, tier TEXT, model TEXT, evidence TEXT, created TEXT, "
               "PRIMARY KEY (text_hash, facts_hash, prompt_version, service))")
    for th, h in keys:
        db.execute("INSERT INTO answers_v2 VALUES (?,?,?,?,?,?,?,?,?,?)", (th, h, pv, service, "met", 0.9,
                                                                           "cloud", "m", "", ""))
    db.commit()
    db.close()


def test_segment_estimate(make_cfg, dataset, tmp_path):
    mod = _script()
    cfg = make_cfg(lazy_text=True, judge="none", request_log="basic", out_dir=str(tmp_path / "run"))
    rs = load_ruleset(cfg.rules, cfg.trials, cfg.manifest)
    patients = load_patients(dataset / "patients")
    m = merge([Partition(cfg, rs, patients).run()])
    met = build_metrics(m, rs, cfg, run_name="t", n_patients=len(patients), workers=1, wall_s=1.0)
    th = mod.text_hashes(Path(cfg.rules))
    arms = mod.arm_requests(tmp_path / "run" / "_requests", th)

    # every baseline arm's requests equal its counted "cascade + dependency cache" LLM calls in replay
    # plus the common initial / admission calls (with the cascade)
    st = met["strategies"]["all"]
    common = st["initial_and_admission"]["llm_calls_cascade"]
    assert arms["_common_init"]["requests"] == common > 0
    for S in ("B1", "B2", "B3"):
        assert arms[S]["requests"] == st[S]["llm_calls"]["cascade"]["dep_cache"] + common, S
    assert arms["ours"]["requests"] > arms["_common_init"]["requests"] > 0
    assert arms["B3"]["requests"] <= arms["B2"]["requests"] <= arms["B1"]["requests"]
    for a in mod.ARMS:  # tasks never exceed requests with facts
        assert len(arms[a]["tasks"]) <= arms[a]["requests"] - arms[a]["no_facts"]

    # two tasks in the cache (one of them under another service, which must not count)
    some = sorted(arms["ours"]["tasks"])[:2]
    _cache(tmp_path / "c.sqlite", some[:1], mod.SERVICE, mod.PROMPT_VERSION)
    db = sqlite3.connect(tmp_path / "c.sqlite")
    db.execute("INSERT INTO answers_v2 VALUES (?,?,?,?,?,?,?,?,?,?)",
               (*some[1], mod.PROMPT_VERSION, "other", "met", 0.9, "cloud", "m", "", ""))
    db.commit()
    db.close()
    union = set().union(*(arms[a]["tasks"] for a in mod.ARMS))
    hits = mod.cached(union, tmp_path / "c.sqlite")
    assert hits == {some[0]}

    led = tmp_path / "ledger.jsonl"
    rows = [{"purpose": "judge:bridge", "usd": 0.0001, "batch_id": "a"}] * 100 + \
           [{"purpose": "judge:bridge", "usd": 0.0002, "batch_id": "b"}] * 100 + \
           [{"purpose": "judge:trec2021", "usd": 1.0, "batch_id": "c"}] * 100
    led.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
    p = mod.ledger_prices(led)
    assert p["paid_requests"] == 200 and abs(p["usd_per_request_mean"] - 0.00015) < 1e-12
    assert abs(p["usd_per_request_max_batch_mean"] - 0.0002) < 1e-12

    est = mod.estimate(arms, hits, p)
    u = est["paid_arms_shared_cache"]
    paid_union = set().union(*(arms[a]["tasks"] for a in mod.PAID_ARMS))
    assert u["paid"] == len(paid_union - hits)
    assert u["paid"] <= est["arms_run_separately"]["paid"]
    assert max(est[a]["paid"] for a in mod.PAID_ARMS) <= u["paid"]
    assert est["ours"]["usd_pessimistic"] >= est["ours"]["usd_expected"]
