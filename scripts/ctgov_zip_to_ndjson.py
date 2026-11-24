"""Stream the ClinicalTrials.gov bulk zip into ~100 NDJSON shards (no extraction to disk).

    python scripts/ctgov_zip_to_ndjson.py            # default paths under data/raw/ctgov/
    python scripts/ctgov_zip_to_ndjson.py --shards 100

Input : data/raw/ctgov/ctg-studies.json.zip  (one JSON file per study inside)
Output: data/raw/ctgov/ndjson/part-NNN.jsonl  (one compact study JSON per line, UTF-8)
        shard = int(last two digits of the NCT id) % shards, so a study always lands in
        the same shard and shards are roughly equal in size.
Also updates data/raw/ctgov/MANIFEST.json with study count, shard count, bytes, parse
errors and a few eligibility-text statistics.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import statistics
import time
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CT = ROOT / "data" / "raw" / "ctgov"
BULLET = re.compile(r"^\s*(?:[*\-•]|\d+[.)])\s+")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--zip", type=Path, default=CT / "ctg-studies.json.zip")
    ap.add_argument("--out", type=Path, default=CT / "ndjson")
    ap.add_argument("--shards", type=int, default=100)
    a = ap.parse_args()

    a.out.mkdir(parents=True, exist_ok=True)
    for old in a.out.glob("part-*.jsonl"):
        old.unlink()
    tmp_names = [a.out / f"part-{i:03d}.jsonl.tmp" for i in range(a.shards)]
    files = [p.open("w", encoding="utf-8", newline="\n") for p in tmp_names]

    t0 = time.time()
    n = errors = with_crit = 0
    error_examples, ids = [], set()
    dupes = 0
    crit_lines, crit_bullets, crit_chars = [], [], []
    try:
        with zipfile.ZipFile(a.zip) as z:
            for info in z.infolist():
                if info.is_dir() or not info.filename.endswith(".json"):
                    continue
                try:
                    study = json.loads(z.read(info).decode("utf-8"))
                    nct = study["protocolSection"]["identificationModule"]["nctId"]
                except Exception as e:  # noqa: BLE001 - count and keep going
                    errors += 1
                    if len(error_examples) < 10:
                        error_examples.append(f"{info.filename}: {e!r}")
                    continue
                if nct in ids:
                    dupes += 1
                    continue
                ids.add(nct)
                shard = int(nct[-2:]) % a.shards
                files[shard].write(json.dumps(study, ensure_ascii=False, separators=(",", ":")) + "\n")
                n += 1
                crit = (study["protocolSection"].get("eligibilityModule") or {}).get("eligibilityCriteria")
                if crit:
                    with_crit += 1
                    lines = [l for l in crit.splitlines() if l.strip()]
                    crit_lines.append(len(lines))
                    crit_bullets.append(sum(1 for l in lines if BULLET.match(l)))
                    crit_chars.append(len(crit))
                if n % 50000 == 0:
                    print(f"{n:,} studies, {time.time() - t0:.0f}s", flush=True)
    finally:
        for f in files:
            f.close()
    for p in tmp_names:
        p.replace(p.with_suffix(""))  # drop .tmp

    shard_bytes = sum(p.with_suffix("").stat().st_size for p in tmp_names)
    stats = {
        "converted_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "study_count": n,
        "parse_errors": errors,
        "parse_error_examples": error_examples,
        "duplicate_nct_ids_skipped": dupes,
        "shard_count": a.shards,
        "shard_dir": "ndjson",
        "shard_rule": "int(nctId[-2:]) % shard_count",
        "ndjson_total_bytes": shard_bytes,
        "studies_with_eligibility_criteria": with_crit,
        "eligibility_text": {
            "mean_nonempty_lines": round(statistics.mean(crit_lines), 2),
            "median_nonempty_lines": statistics.median(crit_lines),
            "mean_bullet_lines": round(statistics.mean(crit_bullets), 2),
            "median_bullet_lines": statistics.median(crit_bullets),
            "total_bullet_lines": sum(crit_bullets),
            "mean_chars": round(statistics.mean(crit_chars), 1),
        } if crit_lines else None,
        "seconds": round(time.time() - t0, 1),
    }
    mpath = CT / "MANIFEST.json"
    manifest = json.loads(mpath.read_text(encoding="utf-8")) if mpath.exists() else {}
    manifest["study_count"] = n
    manifest["shard_count"] = a.shards
    manifest["ndjson"] = stats
    mpath.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
