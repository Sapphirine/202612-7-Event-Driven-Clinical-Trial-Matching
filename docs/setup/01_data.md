# Data preparation (layer 0)

Written 2026-11-24. All data lives in `data/raw/`; this directory is not in git.
All commands below are run from the repository root with the system Python 3.13 (needs `httpx`, `pandas`, `pyarrow`).

## 1. What was downloaded

| Data | Location | Size | Count | Source |
|---|---|---|---|---|
| Full trial registry (archive) | `data/raw/ctgov/ctg-studies.json.zip` | 2.80 GB | 613,368 trials | ClinicalTrials.gov official bulk download |
| Full trial registry (split into 100 parts) | `data/raw/ctgov/ndjson/part-000.jsonl` to `part-099.jsonl` | 10.6 GB, about 100–114 MB per part | 613,368 lines, one trial per line | Converted from the archive above |
| Daily updates | `data/raw/ctgov_updates/YYYY-MM-DD.jsonl` | 20–40 MB per day | 11-23: 1,166; 11-24: 1,625 | ClinicalTrials.gov v2 API |
| TrialGPT per-criterion expert annotations | `data/raw/eval/trialgpt_criterion_annotations/` | 176 KB | 1,015 | Hugging Face `ncbi/TrialGPT-Criterion-Annotations` |
| TREC 2021 patients and annotations (official) | `data/raw/eval/trec_ct_2021_nist/` | 0.7 MB | 75 patients, 35,832 annotations | trec.nist.gov |
| TREC 2022 patients and annotations (official) | `data/raw/eval/trec_ct_2022_nist/` | 0.7 MB | 50 patients, 35,394 annotations | trec.nist.gov |
| TREC 2021/2022 curated version | `data/raw/eval/trialgpt_github/dataset/trec_2021/`, `trec_2022/` | 343 MB | patients, annotations, trial text (2021 version) | TrialGPT's GitHub repository and NCBI FTP |

## 2. Trial registry snapshot

This is the starting point of the "real trial update stream", so the time must be recorded precisely. Details are in `data/raw/ctgov/MANIFEST.json`.

| Item | Value |
|---|---|
| Data time reported by the API (`dataTimestamp`) | 2026-11-24 10:00:04 |
| Download start | 2026-11-24 14:03:05 (US Eastern) / 19:03:05 UTC |
| Download end | 2026-11-24 14:04:53 (US Eastern) / 19:04:53 UTC |
| Did the data time change between before and after the download | No |
| Archive size | 2,797,567,924 bytes |
| Archive sha256 | `3fd616357c8b66c9cc40690176393525671efbd0caa016ef76e4260b4292ff0e` |
| Trials | 613,368 (matches the API count) |
| Parse errors | 0 |
| Trials with eligibility criteria text | 612,288 |

Length of eligibility criteria (whole registry):

| Item | Mean | Median |
|---|---|---|
| Non-empty lines | 15.7 | 12 |
| Lines starting with a bullet (`*`, `-`, `1.` etc.) | 13.0 | 10 |
| Characters | 1,405 | |

Lines starting with a bullet total about 7.93 million across the registry. The research plan's estimate of "about ten million criteria" is a little high and can be changed to about 8 million.

**Partitioning rule**: trials are assigned to the 100 parts by the last two digits of the NCT number. The same trial is always in the same part.

**From which day the update stream starts**: the updates of November 23 and 24 are fully contained in the snapshot (compared one by one, the content is identical). So the update stream starts from **November 25**.

## 3. Evaluation data

### TrialGPT per-criterion annotations

| Item | Value |
|---|---|
| Annotations | 1,015 (matches the paper) |
| Patients | 53, **all from the SIGIR 2016 patient set**, not TREC |
| Trials | 103, all in today's trial registry |
| Inclusion criteria / exclusion criteria | 356 / 659 |
| Expert judgments | not excluded 484, not enough information 293, included 150, not applicable 55, not included 23, excluded 10 |

### TREC Clinical Trials evaluation

| Item | 2021 | 2022 |
|---|---|---|
| Patients | 75 | 50 |
| Annotations | 35,832 | 35,394 |
| Labels 0 / 1 / 2 | 24,243 / 6,019 / 5,570 | 28,419 / 3,036 / 3,939 |
| Annotated trials | 26,162 | 26,585 |
| Found in today's trial registry | 26,150 (12 missing) | 26,580 (5 missing) |
| Relevant trials (labelled 1 or 2) missing | 1 | 0 |
| Of which still recruiting now | 721 | 582 |

The annotations in the official version and the TrialGPT curated version match one by one; only the patient ID format differs (`1` vs `trec-20211`).
The curated version's trial text is the 2021 version, with 26,149 trials (13 fewer than the annotated ones).

**Note**: most annotated trials have already ended (in 2021 about 64% are COMPLETED), and the criteria text may have changed over these years. For the TREC ranking evaluation, we recommend using the 2021 trial text from the curated version, not today's snapshot. The missing IDs are listed in `data/raw/eval/COVERAGE.json`.

## 4. Licences and terms of use

| Data | Terms |
|---|---|
| ClinicalTrials.gov | Public data from the US National Library of Medicine, free to use. Under its terms of use, cite the source and data date, and do not imply official endorsement |
| TrialGPT annotations and code repository | US government work, public domain (see each `LICENSE`). Requires citing Jin et al., *Matching Patients to Clinical Trials with Large Language Models*, Nature Communications 2024 |
| TREC CT 2021/2022 | Evaluation data published by NIST for research use; cite the TREC Clinical Trials Track overview papers by Roberts et al. |

## 5. Commands

| Task | Command | About how long |
|---|---|---|
| Download the trial registry archive, write snapshot info | `python scripts/download_data.py ctgov` | 2 minutes (depends on network speed) |
| Convert the archive into 100 parts | `python scripts/ctgov_zip_to_ndjson.py` | 3–4 minutes |
| Download the evaluation data | `python scripts/download_data.py eval` | 1 minute |
| Download both at once | `python scripts/download_data.py all` | |
| Check all data, write `COVERAGE.json` | `python scripts/verify_data.py` | 2 minutes |
| Fetch the updates of certain days | `python scripts/fetch_trial_updates.py 2026-11-25 2026-11-26` | about 10 seconds per day |

Notes:

- Existing files are skipped by default; add `--force` to download again.
- The official bulk download does not support resuming (the server ignores Range); after an interruption it automatically restarts from the beginning, with at most 8 retries.
- Daily updates write two files per day: `YYYY-MM-DD.jsonl` (full trial text) and `YYYY-MM-DD.meta.json` (count, API total, data time). If the count and the API total do not match, the old file is not overwritten.
- The day's updates may not be fully published yet; fetch again the next day with `--force`.
- No scheduled task is set up; run it by hand when needed.
- Requests carry only a generic User-Agent, with no personal information; there is a 1-second interval between requests.

## 6. Rarely used large files go to a remote archive

The raw trial registry archive (`data/raw/ctgov/ctg-studies.json.zip`) and the CSV directories generated by Synthea are not normally needed; they can be archived on a remote machine and fetched back when needed, with `scripts/data_archive.py`.
Every transfer is checked file by file by sha256; the local copy is deleted only when explicitly asked and only after all files have been checked as identical. The remote host and directory are not written in the repository; they are given by the environment variables `CTM_ARCHIVE_HOST`, `CTM_ARCHIVE_DIR`, or by `data/archive_remote.json`, which is not in git.
The JSON lines split into 100 parts (`data/raw/ctgov/ndjson/`) do not need archiving: they can be regenerated from the archive at any time with `scripts/ctgov_zip_to_ndjson.py`.
