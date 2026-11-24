"""Check the downloaded data. Run after download_data.py and ctgov_zip_to_ndjson.py.

    python scripts/verify_data.py

1. Re-counts lines in data/raw/ctgov/ndjson/ and compares with MANIFEST.json.
2. Spot-checks random studies for protocolSection.eligibilityModule.eligibilityCriteria.
3. Counts eval files (TrialGPT annotations, TREC CT 2021/2022 topics and qrels).
4. Checks how many TREC-judged NCT ids exist in the registry snapshot.
Writes data/raw/eval/COVERAGE.json.
"""
from __future__ import annotations

import collections
import json
import random
import re
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
CT = RAW / "ctgov"
EVAL = RAW / "eval"


def main() -> None:
    report: dict = {}
    manifest = json.loads((CT / "MANIFEST.json").read_text(encoding="utf-8"))
    shards = sorted((CT / "ndjson").glob("part-*.jsonl"))
    random.seed(6893)
    spot = set(random.sample(range(len(shards)), 5))
    ids, status = set(), {}
    n = 0
    spot_results = []
    for i, p in enumerate(shards):
        with p.open(encoding="utf-8") as f:
            for j, line in enumerate(f):
                n += 1
                if i in spot and j < 3:
                    s = json.loads(line)
                    ps = s["protocolSection"]
                    crit = (ps.get("eligibilityModule") or {}).get("eligibilityCriteria")
                    spot_results.append({"nct": ps["identificationModule"]["nctId"],
                                         "has_criteria": bool(crit),
                                         "criteria_head": (crit or "")[:80]})
                m = re.search(r'"nctId":"(NCT\d{8})"', line)
                ids.add(m.group(1))
                st = re.search(r'"overallStatus":"([A-Z_]+)"', line)
                status[m.group(1)] = st.group(1) if st else None
    report["ndjson"] = {"shards": len(shards), "lines": n, "unique_nct": len(ids),
                        "manifest_study_count": manifest.get("study_count"),
                        "match": n == manifest.get("study_count") == len(ids),
                        "spot_checks": spot_results}

    df = pd.read_parquet(EVAL / "trialgpt_criterion_annotations/train-00000-of-00001.parquet")
    report["trialgpt_annotations"] = {
        "rows": len(df), "patients": df.patient_id.nunique(), "trials": df.trial_id.nunique(),
        "expert_eligibility": df.expert_eligibility.value_counts().to_dict(),
        "trials_in_registry": int(df.trial_id.drop_duplicates().isin(ids).sum()),
    }

    for yr in ("2021", "2022"):
        rows = [l.split() for l in (EVAL / f"trec_ct_{yr}_nist/qrels{yr}.txt").read_text().splitlines() if l.strip()]
        topics = len(re.findall(r"<topic ", (EVAL / f"trec_ct_{yr}_nist/topics{yr}.xml").read_text(encoding="utf-8")))
        judged = {r[2] for r in rows}
        missing = sorted(judged - ids)
        rel = {r[2] for r in rows if r[3] in ("1", "2")}
        statuses = collections.Counter(status[t] for t in judged if t in status)
        report[f"trec_{yr}"] = {
            "topics": topics, "qrels_rows": len(rows), "topics_in_qrels": len({r[0] for r in rows}),
            "labels": dict(collections.Counter(r[3] for r in rows)),
            "judged_trials": len(judged), "judged_in_registry": len(judged) - len(missing),
            "judged_missing": len(missing), "missing_examples": missing[:20],
            "relevant_trials(label 1/2)": len(rel), "relevant_missing": len(rel - ids),
            "registry_status_of_judged": dict(statuses.most_common()),
        }
    (EVAL / "COVERAGE.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
