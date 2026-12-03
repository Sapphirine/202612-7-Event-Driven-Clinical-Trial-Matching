"""Download the raw datasets for the project into data/raw/.

One command per dataset (run from the repo root):

    python scripts/download_data.py ctgov     # ClinicalTrials.gov full registry zip (~GBs)
    python scripts/download_data.py eval      # TrialGPT annotations + TREC CT 2021/2022 (small)
    python scripts/download_data.py all       # both

After `ctgov`, convert the zip to NDJSON shards and finish the manifest:

    python scripts/ctgov_zip_to_ndjson.py

Daily updates are fetched with scripts/fetch_trial_updates.py.

Only the Python standard library and httpx are used. A generic User-Agent is sent.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
UA = "e6893-course-project-data-fetch/1.0 (python-httpx)"
HEADERS = {"User-Agent": UA}

CTGOV_ZIP_URL = "https://clinicaltrials.gov/api/v2/studies/download?format=json.zip"
CTGOV_VERSION_URL = "https://clinicaltrials.gov/api/v2/version"
CTGOV_SIZE_URL = "https://clinicaltrials.gov/api/v2/stats/size"


def now_pair() -> dict:
    local = dt.datetime.now().astimezone()
    return {"local": local.isoformat(timespec="seconds"),
            "utc": local.astimezone(dt.timezone.utc).isoformat(timespec="seconds")}


def sha256_of(path: Path, chunk: int = 8 << 20) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while b := f.read(chunk):
            h.update(b)
    return h.hexdigest()


def get_json(url: str, **params) -> dict:
    r = httpx.get(url, params=params or None, headers=HEADERS, timeout=60, follow_redirects=True)
    r.raise_for_status()
    return r.json()


# ---------------------------------------------------------------------------
# ClinicalTrials.gov full registry
# ---------------------------------------------------------------------------

def download_stream(url: str, dest: Path, max_tries: int = 8) -> None:
    """Stream url to dest. Tries HTTP Range resume from a .part file; if the
    server ignores Range (returns 200) it starts over. Retries on errors."""
    part = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(1, max_tries + 1):
        have = part.stat().st_size if part.exists() else 0
        headers = dict(HEADERS)
        if have:
            headers["Range"] = f"bytes={have}-"
        try:
            with httpx.stream("GET", url, headers=headers, timeout=httpx.Timeout(60, read=600),
                              follow_redirects=True) as r:
                if r.status_code == 206:
                    mode = "ab"
                    print(f"[ctgov] resuming at {have:,} bytes", flush=True)
                elif r.status_code == 200:
                    mode = "wb"
                    have = 0
                    if part.exists():
                        print("[ctgov] server does not support resume; restarting", flush=True)
                else:
                    r.raise_for_status()
                    raise RuntimeError(f"unexpected status {r.status_code}")
                done = have
                last = time.time()
                with part.open(mode) as f:
                    for chunk in r.iter_bytes(1 << 20):
                        f.write(chunk)
                        done += len(chunk)
                        if time.time() - last > 30:
                            print(f"[ctgov] {done / 1e9:.2f} GB", flush=True)
                            last = time.time()
            part.replace(dest)
            print(f"[ctgov] finished: {dest} ({dest.stat().st_size:,} bytes)", flush=True)
            return
        except (httpx.HTTPError, OSError, RuntimeError) as e:
            print(f"[ctgov] attempt {attempt} failed: {e!r}", flush=True)
            time.sleep(min(60, 5 * attempt))
    raise SystemExit("[ctgov] download failed after retries")


def cmd_ctgov(args) -> None:
    out = RAW / "ctgov"
    out.mkdir(parents=True, exist_ok=True)
    dest = out / "ctg-studies.json.zip"
    manifest_path = out / "MANIFEST.json"
    if dest.exists() and not args.force:
        print(f"[ctgov] {dest} exists; use --force to download again")
        return
    manifest = {
        "source": CTGOV_ZIP_URL,
        "api_version_before": get_json(CTGOV_VERSION_URL),
        "api_stats_size_before": get_json(CTGOV_SIZE_URL),
        "download_start": now_pair(),
        "user_agent": UA,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    download_stream(CTGOV_ZIP_URL, dest)
    manifest["download_end"] = now_pair()
    manifest["api_version_after"] = get_json(CTGOV_VERSION_URL)
    manifest["data_timestamp"] = manifest["api_version_before"]["dataTimestamp"]
    if manifest["api_version_after"]["dataTimestamp"] != manifest["data_timestamp"]:
        print("[ctgov] WARNING: dataTimestamp changed during download", flush=True)
    manifest["zip_file"] = dest.name
    manifest["zip_bytes"] = dest.stat().st_size
    print("[ctgov] hashing ...", flush=True)
    manifest["zip_sha256"] = sha256_of(dest)
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"[ctgov] manifest written: {manifest_path}")


# ---------------------------------------------------------------------------
# Evaluation data
# ---------------------------------------------------------------------------

# (relative destination, url). Sources verified 2026-11-24.
EVAL_FILES = [
    # TrialGPT criterion-level expert annotations (Hugging Face, public)
    ("trialgpt_criterion_annotations/train-00000-of-00001.parquet",
     "https://huggingface.co/datasets/ncbi/TrialGPT-Criterion-Annotations/resolve/main/data/train-00000-of-00001.parquet"),
    ("trialgpt_criterion_annotations/README.md",
     "https://huggingface.co/datasets/ncbi/TrialGPT-Criterion-Annotations/resolve/main/README.md"),
    ("trialgpt_criterion_annotations/LICENSE",
     "https://huggingface.co/datasets/ncbi/TrialGPT-Criterion-Annotations/resolve/main/LICENSE"),
    # TREC CT trial corpora as prepared by the TrialGPT authors (NCBI FTP, ~137 MB each)
    ("trialgpt_github/dataset/trec_2021/corpus.jsonl",
     "https://ftp.ncbi.nlm.nih.gov/pub/lu/TrialGPT/trec_2021_corpus.jsonl"),
    ("trialgpt_github/dataset/trec_2022/corpus.jsonl",
     "https://ftp.ncbi.nlm.nih.gov/pub/lu/TrialGPT/trec_2022_corpus.jsonl"),
]
# Prepared TREC CT queries and qrels from the TrialGPT GitHub repo (public domain notice)
TRIALGPT_GH = "https://raw.githubusercontent.com/ncbi-nlp/TrialGPT/main/"
TRIALGPT_GH_FILES = [
    "dataset/trec_2021/queries.jsonl",
    "dataset/trec_2021/qrels/test.tsv",
    "dataset/trec_2021/retrieved_trials.json",
    "dataset/trec_2022/queries.jsonl",
    "dataset/trec_2022/qrels/test.tsv",
    "dataset/trec_2022/retrieved_trials.json",
    "LICENSE",
    "README.md",
]
NIST_FILES = [
    ("trec_ct_2021_nist/topics2021.xml", "https://trec.nist.gov/data/trials/topics2021.xml"),
    ("trec_ct_2021_nist/qrels2021.txt", "https://trec.nist.gov/data/trials/qrels2021.txt"),
    ("trec_ct_2022_nist/topics2022.xml", "https://trec.nist.gov/data/trials/topics2022.xml"),
    ("trec_ct_2022_nist/qrels2022.txt", "https://trec.nist.gov/data/trials/qrels2022.txt"),
]


def fetch_small(url: str, dest: Path, force: bool = False) -> dict:
    if dest.exists() and not force:
        return {"path": dest.relative_to(RAW).as_posix(), "url": url, "bytes": dest.stat().st_size,
                "sha256": sha256_of(dest), "status": "exists"}
    dest.parent.mkdir(parents=True, exist_ok=True)
    r = httpx.get(url, headers=HEADERS, timeout=httpx.Timeout(60, read=600), follow_redirects=True)
    if r.status_code != 200:
        print(f"[eval] FAILED {r.status_code} {url}")
        return {"path": dest.relative_to(RAW).as_posix(), "url": url, "status": f"http {r.status_code}"}
    dest.write_bytes(r.content)
    print(f"[eval] {dest.relative_to(RAW)}  {len(r.content):,} bytes")
    return {"path": dest.relative_to(RAW).as_posix(), "url": url,
            "bytes": len(r.content), "sha256": hashlib.sha256(r.content).hexdigest(),
            "status": "downloaded"}


def cmd_eval(args) -> None:
    out = RAW / "eval"
    items = list(EVAL_FILES)
    items += [("trialgpt_github/" + p, TRIALGPT_GH + p) for p in TRIALGPT_GH_FILES]
    items += NIST_FILES
    log = {"fetched_at": now_pair(), "files": []}
    for rel, url in items:
        log["files"].append(fetch_small(url, out / rel, args.force))
        time.sleep(0.3)
    (out / "DOWNLOAD_LOG.json").write_text(json.dumps(log, indent=2), encoding="utf-8")
    failed = [f for f in log["files"] if f["status"] not in ("downloaded", "exists")]
    print(f"[eval] done; {len(failed)} failed")
    if failed:
        sys.exit(1)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("what", choices=["ctgov", "eval", "all"])
    ap.add_argument("--force", action="store_true", help="download again even if present")
    args = ap.parse_args()
    if args.what in ("eval", "all"):
        cmd_eval(args)
    if args.what in ("ctgov", "all"):
        cmd_ctgov(args)


if __name__ == "__main__":
    main()
