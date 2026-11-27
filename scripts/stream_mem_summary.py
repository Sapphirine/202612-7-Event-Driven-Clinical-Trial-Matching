"""Summarize a memory log of scripts/stream_mem_watch.py: peak and last PSS per group, VM minimum available, swap.

    .venv\\Scripts\\python scripts\\stream_mem_summary.py data/processed/stream/full_rules/p1000m_mem.jsonl
"""

from __future__ import annotations

import json
import sys


def summarize(path: str) -> dict:
    recs = [json.loads(ln) for ln in open(path, encoding="utf-8") if ln.strip()]
    recs = [r for r in recs if "groups" in r]
    out: dict = {"samples": len(recs), "groups_peak_pss_mib": {}, "groups_count_max": {}}
    for r in recs:
        for g, v in r["groups"].items():
            out["groups_peak_pss_mib"][g] = max(out["groups_peak_pss_mib"].get(g, 0), v["pss_mib"])
            out["groups_count_max"][g] = max(out["groups_count_max"].get(g, 0), v["n"])
    if recs:
        py = [sum(v["pss_mib"] for g, v in r["groups"].items() if g in ("sink", "state", "daemon")) for r in recs]
        out["python_workers_peak_pss_mib"] = max(py)
        tot = [sum(v["pss_mib"] for g, v in r["groups"].items() if g != "postgres_file_cache") for r in recs]
        out["all_groups_peak_pss_mib"] = max(tot)
        av = [r["vm"]["available_mib"] for r in recs if "vm" in r]
        out["vm_available_min_mib"] = min(av) if av else None
        out["vm_used_max_mib"] = max(r["vm"]["used_mib"] for r in recs if "vm" in r)
        out["swap_used_max_mib"] = max(r["swap"]["used_mib"] for r in recs if "swap" in r)

        def gib(s):
            s = s.strip()
            return float(s[:-3]) * (1 if s.endswith("GiB") else 1 / 1024) if s.endswith(("GiB", "MiB")) else None
        cm = [gib(r.get("containers", {}).get("ctm-stream-full", {}).get("mem", "0MiB")) or 0 for r in recs]
        out["stream_container_max_gib"] = round(max(cm), 2)
        out["last"] = {k: recs[-1].get(k) for k in ("elapsed_s", "groups", "vm", "swap", "progress")}
    return out


if __name__ == "__main__":
    print(json.dumps(summarize(sys.argv[1]), indent=1))
