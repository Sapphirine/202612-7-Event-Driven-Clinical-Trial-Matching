"""Fetch ClinicalTrials.gov studies updated on given days (the "real trial update" stream).

For each day D in [start, end], pulls every study whose LastUpdatePostDate == D via the
v2 API and writes data/raw/ctgov_updates/D.jsonl (one full study JSON per line), plus
D.meta.json (count, API totalCount, dataTimestamp, fetch time).

    python scripts/fetch_trial_updates.py 2026-11-23 2026-11-24
    python scripts/fetch_trial_updates.py 2026-11-25            # single day
    python scripts/fetch_trial_updates.py 2026-11-23 2026-11-24 --force

Idempotent: a day whose files already exist is skipped unless --force. Files are written
to a temporary name and renamed only after the page loop completes and the count matches
the API's totalCount. Note: a day that is still in progress (today, before the nightly
refresh) can grow later; re-run it with --force.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data" / "raw" / "ctgov_updates"
API = "https://clinicaltrials.gov/api/v2/studies"
VERSION = "https://clinicaltrials.gov/api/v2/version"
HEADERS = {"User-Agent": "e6893-course-project-data-fetch/1.0 (python-httpx)"}
PAGE_SIZE = 1000
PAUSE = 1.0  # seconds between requests (polite; API limit is ~50 req/min)


def get(client: httpx.Client, url: str, params: dict | None = None) -> dict:
    for attempt in range(1, 7):
        try:
            r = client.get(url, params=params)
            if r.status_code == 429 or r.status_code >= 500:
                raise httpx.HTTPStatusError(f"status {r.status_code}", request=r.request, response=r)
            r.raise_for_status()
            return r.json()
        except (httpx.HTTPError, ValueError) as e:
            wait = min(120, 5 * 2 ** (attempt - 1))
            print(f"  retry {attempt} after error {e!r}; sleeping {wait}s", flush=True)
            time.sleep(wait)
    raise SystemExit(f"giving up on {url}")


def fetch_day(client: httpx.Client, day: dt.date, force: bool) -> dict:
    out = OUT / f"{day.isoformat()}.jsonl"
    meta_path = OUT / f"{day.isoformat()}.meta.json"
    if out.exists() and meta_path.exists() and not force:
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        print(f"{day}: exists ({meta['count']} studies), skipped")
        return meta
    version = get(client, VERSION)
    started = dt.datetime.now(dt.timezone.utc)
    d = day.isoformat()
    params = {
        "filter.advanced": f"AREA[LastUpdatePostDate]RANGE[{d},{d}]",
        "pageSize": PAGE_SIZE,
        "countTotal": "true",
        "format": "json",
    }
    tmp = out.with_suffix(".jsonl.tmp")
    total, n, pages, seen = None, 0, 0, set()
    with tmp.open("w", encoding="utf-8", newline="\n") as f:
        token = None
        while True:
            p = dict(params)
            if token:
                p["pageToken"] = token
            data = get(client, API, p)
            pages += 1
            if total is None:
                total = data.get("totalCount")
            for s in data.get("studies", []):
                nct = s["protocolSection"]["identificationModule"]["nctId"]
                if nct in seen:
                    continue
                seen.add(nct)
                f.write(json.dumps(s, ensure_ascii=False, separators=(",", ":")) + "\n")
                n += 1
            token = data.get("nextPageToken")
            if not token:
                break
            time.sleep(PAUSE)
    if total is not None and n != total:
        print(f"{day}: WARNING got {n} studies but totalCount={total}; keeping .tmp", file=sys.stderr)
        sys.exit(2)
    tmp.replace(out)
    meta = {
        "date": d,
        "count": n,
        "api_total_count": total,
        "pages": pages,
        "query": params["filter.advanced"],
        "data_timestamp": version.get("dataTimestamp"),
        "api_version": version.get("apiVersion"),
        "fetched_at_utc": started.isoformat(timespec="seconds"),
        "bytes": out.stat().st_size,
    }
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(f"{day}: {n} studies, {pages} pages, {meta['bytes'] / 1e6:.1f} MB")
    return meta


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("start", type=dt.date.fromisoformat)
    ap.add_argument("end", type=dt.date.fromisoformat, nargs="?")
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    end = a.end or a.start
    if end < a.start:
        ap.error("end before start")
    OUT.mkdir(parents=True, exist_ok=True)
    with httpx.Client(headers=HEADERS, timeout=httpx.Timeout(30, read=180), follow_redirects=True) as c:
        day = a.start
        while day <= end:
            fetch_day(c, day, a.force)
            day += dt.timedelta(days=1)
            if day <= end:
                time.sleep(PAUSE)


if __name__ == "__main__":
    main()
