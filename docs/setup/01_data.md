# Data

The processed data behind the demo and the reported numbers is published as the data package ctm-data-v1 (download, contents and checksums in the [Data section of the README](../../README.md#data)). This guide is for rebuilding from the original sources, which the package does not include: the registry archive, the daily updates and the evaluation data.

How to download the trial registry and the evaluation data. Everything goes to `data/raw/`, which is not in git. Run the commands from the repository root with the project's Python environment (`httpx`, `pandas` and `pyarrow` are needed).

## Commands

| Task | Command | About how long |
|---|---|---|
| Download the registry archive and write its snapshot info | `python scripts/download_data.py ctgov` | 2 minutes, depending on the network |
| Split the archive into 100 parts | `python scripts/ctgov_zip_to_ndjson.py` | 3-4 minutes |
| Download the evaluation data | `python scripts/download_data.py eval` | 1 minute |
| Both downloads at once | `python scripts/download_data.py all` | |
| Check all data and write `COVERAGE.json` | `python scripts/verify_data.py` | 2 minutes |
| Fetch the registry updates of given days | `python scripts/fetch_trial_updates.py 2026-11-25 2026-11-26` | about 10 seconds per day |

- Existing files are skipped; add `--force` to download again.
- The bulk download cannot resume. After an interruption it starts again from the beginning, at most 8 times.
- Each update day writes `YYYY-MM-DD.jsonl` (full trial records) and `YYYY-MM-DD.meta.json` (count, API total, data time). If the count and the API total disagree, an older file is not overwritten. A day may not be fully published yet; fetch it again the next day with `--force`.
- Requests use a generic User-Agent and wait 1 second between calls.

## What you get

| Data | Location | Size | Count | Source |
|---|---|---|---|---|
| Registry archive | `data/raw/ctgov/ctg-studies.json.zip` | 2.80 GB | 613,368 trials | ClinicalTrials.gov bulk download |
| Registry in 100 parts | `data/raw/ctgov/ndjson/part-000.jsonl` ... `part-099.jsonl` | 10.6 GB | one trial per line | made from the archive |
| Daily updates | `data/raw/ctgov_updates/YYYY-MM-DD.jsonl` | 20-40 MB per day | | ClinicalTrials.gov API v2 |
| TrialGPT criterion annotations | `data/raw/eval/trialgpt_criterion_annotations/` | 176 KB | 1,015 | Hugging Face `ncbi/TrialGPT-Criterion-Annotations` |
| TREC 2021 / 2022 topics and judgements | `data/raw/eval/trec_ct_2021_nist/`, `trec_ct_2022_nist/` | 0.7 MB each | 75 / 50 patients | trec.nist.gov |
| TREC 2021 / 2022 curated set with 2021 trial texts | `data/raw/eval/trialgpt_github/dataset/` | 343 MB | | TrialGPT repository and NCBI FTP |

Trials are assigned to the 100 parts by the last two digits of the NCT number, so a trial is always in the same part. The 100-part split can be rebuilt from the downloaded archive at any time with `python scripts/ctgov_zip_to_ndjson.py`.

## The registry snapshot

The snapshot is the starting point of the trial-update stream, so its time is recorded in `data/raw/ctgov/MANIFEST.json`. Ours has the API data time 2026-11-24 10:00:04, was downloaded between 19:03 and 19:05 UTC that day, and has sha256 `3fd616357c8b66c9cc40690176393525671efbd0caa016ef76e4260b4292ff0e` (2,797,567,924 bytes). It parsed with 0 errors, and 612,288 trials have eligibility text.

The updates of 2026-11-23 and 2026-11-24 are already contained in this snapshot, so the update stream starts on 2026-11-25. A newer download will have a different checksum and different counts.

## Evaluation data

- The TrialGPT annotations cover 53 patients from the SIGIR 2016 patient set and 103 trials, all of which are in the current registry.
- Most TREC-judged trials have ended and their text may have changed since 2021. For TREC ranking, use the 2021 trial texts of the curated set, not the current snapshot. Trials that are judged but missing from the snapshot are listed in `data/raw/eval/COVERAGE.json`.
- The official and curated TREC judgements match one by one; only the patient id format differs (`1` against `trec-20211`).

## Licences and terms of use

| Source | Terms |
|---|---|
| ClinicalTrials.gov | Public data of the US National Library of Medicine. Cite the source and the data date, and do not imply endorsement |
| TrialGPT annotations and code | US government work, public domain (see each `LICENSE`). Cite Jin et al., *Matching Patients to Clinical Trials with Large Language Models*, Nature Communications 2024 |
| TREC Clinical Trials 2021/2022 | Published by NIST for research use. Cite the track overview papers by Roberts et al. |
| Synthea 4.0.0 | The generator is open source under the Apache License 2.0 (The MITRE Corporation); the jar is downloaded, not redistributed. Its output is synthetic and contains no real patient data. Cite Walonoski et al., *Synthea*, JAMIA 2018 |
| Geist and Geist Mono fonts | SIL Open Font License 1.1; the font files are shipped in `web/static/fonts/` with the licence text in `web/static/fonts/OFL.txt` |

The project's own code is under the MIT License (`LICENSE`). Full references are in the Citation section of the top-level `README.md` and in `CITATION.cff`.
