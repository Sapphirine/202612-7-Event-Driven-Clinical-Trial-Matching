"""Job 10: regenerate the R4 judge requests (full population) with their fact views, and count
how many are really distinct.

    python jobs/10_judge_requests.py [--patients 0] [--workers 12] [--sample 300]

Reproduces exactly what the stream / replay R4 emits (``ctm.stream.session``:
``initial_blob`` at the window start from the history phase, then one ``burst`` per
patient-second of the replay phase, then ``advance`` to the window end; rules
``pilot_v2``, gate ``now``, cascade on, untrack at death) and, for every judge
request, also records (read-only, with :mod:`ctm.judge.facts`):

* ``facts_hash`` (the engine's, via the core ``FactHasher``),
* the number of facts in the view (0 = no recorded fact behind the dependencies),
* a patient-independent content hash of the view (facts without event ids, absolute
  times) and a "question" hash (content with times relative to the request time, plus
  age and sex: everything the model sees).

Outputs (``data/processed/judge/r4/``): ``counts.json``, ``per_criterion.csv``,
``sample_requests.jsonl`` (random requests in the contract shape, with fact views).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import random
import sys
import time
from collections import Counter, defaultdict
from itertools import groupby
from multiprocessing import Pool
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

OUT = ROOT / "data" / "processed" / "judge" / "r4"
EVENT_COLS = ["event_id", "patient_id", "ts", "kind", "system", "code", "display", "value_num", "value_text",
              "unit", "encounter_id", "phase"]


def _h64(s: str) -> int:
    return int.from_bytes(hashlib.sha1(s.encode()).digest()[:8], "big")


_CTX = None
_CRIT_TEXT = None


def _context(sample_rate: float = 0.0, seed: int = 6893):
    global _CTX, _CRIT_TEXT
    if _CTX is None:
        from ctm.replay.rulesets import load_ruleset
        from ctm.replay.step import StepContext
        from ctm.state import to_epoch
        from ctm.stream.config import EngineConfig, repo_path
        from ctm.stream.session import TracingStepContext

        from ctm.judge.trace import ViewTracer

        e = EngineConfig()
        rs = load_ruleset(repo_path(e.rules), repo_path(e.trials) if e.trials else None, repo_path(e.manifest))
        w = (to_epoch(e.window_start), to_epoch(e.window_end))
        base = StepContext.from_ruleset(rs, e.gate, w, e.use_timers, e.lazy_text, e.untrack_at_death)
        _CTX = (TracingStepContext(base.index, base.gate, base.use_timers, base.lazy_text, base.untrack_at_death,
                                   ViewTracer(True, sample_rate, seed)), w)
        _CRIT_TEXT = {c.criterion_id: c.text for c in rs.criteria}
    return _CTX


def _events_for(pids: list[str]) -> dict[str, list[dict]]:
    import pyarrow.compute as pc
    import pyarrow.dataset as ds

    from ctm.state import to_epoch

    d = ds.dataset(str(ROOT / "data/processed/events"), format="parquet", partitioning="hive")
    t = d.to_table(columns=EVENT_COLS, filter=pc.field("patient_id").isin(pids))
    by: dict[str, list[dict]] = defaultdict(list)
    for e in t.to_pylist():
        e["ts"] = to_epoch(e["ts"])
        by[e["patient_id"]].append(e)
    for v in by.values():
        v.sort(key=lambda e: (e["ts"], e["event_id"]))
    return by


def _work(args) -> dict:
    part, patients, sample_rate, seed = args
    from ctm.stream.session import finish_session, initial_blob, start_session

    (ctx, (w0, w1)) = _context(sample_rate, seed + part)
    tr = ctx.tracer
    evs = _events_for([p["patient_id"] for p in patients])
    agg = {"n": 0, "n_empty": 0, "by_trigger": Counter(), "fh": set(), "tfh": set(), "c_abs": set(),
           "t_abs": set(), "q": set(), "pc": set(), "pn": set(), "empty_cids": Counter(), "per_cid": defaultdict(lambda: [0, set()]),
           "sample": [], "secs": 0.0, "fh_pat": {}}
    t0 = time.perf_counter()
    for rec in patients:
        pid = rec["patient_id"]
        ev = evs.get(pid, [])
        hist = [e for e in ev if e["phase"] == "history"]
        rep = [e for e in ev if e["phase"] == "replay"]
        tr.records = []
        tr._memo = {}
        blob, out0 = initial_blob(ctx, rec, hist, w0)
        rows = list(tr.records)
        s = start_session(ctx, blob)
        tr.records = []
        for _, burst in groupby(rep, key=lambda e: e["ts"]):
            s.burst(list(burst))
        s.advance(w1)
        finish_session(s)
        rows += tr.records
        for r in rows:
            cid, fh, nf, cabs, q, trig, view, t, nct = r
            th = _h64(_CRIT_TEXT[cid])
            agg["n"] += 1
            agg["by_trigger"][trig] += 1
            agg["fh"].add(_h64(cid + "|" + fh))
            agg["tfh"].add(th ^ _h64(fh))
            agg["c_abs"].add(_h64(cid) ^ cabs)
            agg["t_abs"].add(th ^ cabs)
            agg["q"].add(th ^ q)
            agg["pc"].add(_h64(pid + "|" + cid))
            agg["pn"].add(_h64(pid + "|" + nct))
            k = _h64(fh)
            prev = agg["fh_pat"].get(k)
            if prev is None:
                agg["fh_pat"][k] = pid
            elif prev != pid:
                agg["fh_pat"][k] = "*"
            pc = agg["per_cid"][cid]
            pc[0] += 1
            pc[1].add(fh)
            if nf == 0:
                agg["n_empty"] += 1
                agg["empty_cids"][cid] += 1
            if view is not None:
                agg["sample"].append({"request_id": f"r4-{pid[:8]}-{cid}-{t}", "patient_id": pid, "trial_id": nct,
                                      "criterion_id": cid, "criterion_text": _CRIT_TEXT[cid],
                                      "criterion_kind": "exclusion" if ":exc:" in cid else "inclusion", "ts": t,
                                      "facts_hash": fh, "facts": view, "trigger": trig})
    agg["secs"] = time.perf_counter() - t0
    agg["per_cid"] = {k: (v[0], list(v[1])) for k, v in agg["per_cid"].items()}
    return agg


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--patients", type=int, default=0, help="0 = everyone")
    ap.add_argument("--workers", type=int, default=12)
    ap.add_argument("--parts", type=int, default=48)
    ap.add_argument("--sample", type=int, default=400, help="approximate number of sampled requests to keep")
    ap.add_argument("--seed", type=int, default=6893)
    args = ap.parse_args()
    from ctm.replay.source import load_patients, sample_patients

    OUT.mkdir(parents=True, exist_ok=True)
    pats = load_patients(ROOT / "data/processed/patients")
    if args.patients:
        pats = sample_patients(pats, args.patients, args.seed)
    parts = [pats[i::args.parts] for i in range(args.parts)]
    rate = args.sample / 3_726_197 * (22901 / max(1, len(pats)))
    t0 = time.perf_counter()
    tot = {"n": 0, "n_empty": 0, "by_trigger": Counter(), "fh": set(), "tfh": set(), "c_abs": set(), "t_abs": set(),
           "q": set(), "pc": set(), "pn": set(), "empty_cids": Counter(), "secs": 0.0}
    fh_pat: dict[int, str] = {}
    per_cid: dict[str, list] = defaultdict(lambda: [0, set()])
    sample = []
    with Pool(args.workers, initializer=_init_path) as pool:
        for i, a in enumerate(pool.imap_unordered(_work, [(k, p, rate, args.seed) for k, p in enumerate(parts)]), 1):
            for k, v in a["fh_pat"].items():
                prev = fh_pat.get(k)
                fh_pat[k] = v if prev is None else (prev if prev == v else "*")
            for k in ("n", "n_empty", "secs"):
                tot[k] += a[k]
            for k in ("by_trigger", "empty_cids"):
                tot[k].update(a[k])
            for k in ("fh", "tfh", "c_abs", "t_abs", "q", "pc", "pn"):
                tot[k] |= a[k]
            for cid, (n, hs) in a["per_cid"].items():
                per_cid[cid][0] += n
                per_cid[cid][1].update(hs)
            sample += a["sample"]
            print(f"part {i}/{len(parts)} done; requests so far {tot['n']:,}; {time.perf_counter() - t0:.0f}s", flush=True)
    counts = {
        "patients": len(pats), "requests": tot["n"], "by_trigger": dict(tot["by_trigger"]),
        "distinct_criterion_factshash": len(tot["fh"]),
        "distinct_criteriontext_factshash": len(tot["tfh"]),
        "distinct_criterion_content": len(tot["c_abs"]),
        "distinct_criteriontext_content": len(tot["t_abs"]),
        "distinct_questions_text_content_reltime_age_sex": len(tot["q"]),
        "distinct_facts_hash_values": len(fh_pat),
        "facts_hash_values_seen_for_more_than_one_patient": sum(1 for v in fh_pat.values() if v == "*"),
        "distinct_patient_criterion": len(tot["pc"]),
        "distinct_patient_trial": len(tot["pn"]),
        "requests_with_empty_view": tot["n_empty"],
        "criteria_with_empty_view_requests": len(tot["empty_cids"]),
        "top_empty_criteria": tot["empty_cids"].most_common(15),
        "wall_s": round(time.perf_counter() - t0, 1), "cpu_s_sum": round(tot["secs"], 1),
    }
    (OUT / "counts.json").write_text(json.dumps(counts, indent=1), encoding="utf-8")
    with (OUT / "per_criterion.csv").open("w", encoding="utf-8") as f:
        f.write("criterion_id,requests,distinct_facts_hash,empty_view_requests\n")
        for cid, (n, hs) in sorted(per_cid.items(), key=lambda x: -x[1][0]):
            f.write(f"{cid},{n},{len(hs)},{tot['empty_cids'].get(cid, 0)}\n")
    random.Random(args.seed).shuffle(sample)
    with (OUT / "sample_requests.jsonl").open("w", encoding="utf-8") as f:
        for r in sample:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(json.dumps({k: v for k, v in counts.items() if k != "top_empty_criteria"}, indent=1))


def _init_path() -> None:
    sys.path.insert(0, str(ROOT / "src"))
    sys.path.insert(0, str(Path(__file__).resolve().parent))


if __name__ == "__main__":
    main()
