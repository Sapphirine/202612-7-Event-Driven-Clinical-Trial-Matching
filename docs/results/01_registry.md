# Trial registry: criterion splitting and registry-wide statistics (Result 01)

Written 2026-11-24. The data is the full ClinicalTrials.gov snapshot of 2026-11-24 (613,368 trials).
Every number comes from files in `data/processed/stats/`. Each table below names its source.

## 1. What was done

| Step | Program | Output | Full-run time |
|---|---|---|---|
| Read the raw JSON, one row per trial | `jobs/01_ingest_trials.py` | `data/processed/trials/` (340 MB) | 77 s (47 s of it writing Parquet) |
| Split the eligibility criteria into single items | `jobs/02_split_criteria.py`, splitting rules in `src/ctm/trials/split.py` | `data/processed/criteria/` (443 MB) | 55 s (24 cores) |
| Registry-wide statistics | `jobs/03_registry_stats.py` | `data/processed/stats/*.csv`, `job03_stats.json` | 51 s |
| Compare the split with TrialGPT | `src/ctm/trials/check_trialgpt.py` (local machine, no Spark) | `stats/splitter_vs_trialgpt.json` | about 1 minute |

Trial table: 613,368 rows in, 613,368 rows out, no duplicate NCT IDs. The JSON schema is hard-coded in the program. Spark is not allowed to infer the schema from the full data.
Null counts per column are in `stats/job01_ingest.json`. A few to note:

| Column | Nulls | Note |
|---|---|---|
| `eligibility_text` | 1,080 | No eligibility text |
| `max_age_raw` / `max_age_years` | 287,777 | No upper age limit given (the API does not write "N/A"; it simply omits the field) |
| `min_age_raw` / `min_age_years` | 39,642 | No lower age limit given |
| `condition_mesh_terms` | 130,310 | No official MeSH terms |
| `phases` | 145,375 | Observational studies have no phase |

All age strings parse (units are Years/Months/Weeks/Days/Hours/Minutes). 0 parse failures.

## 2. Splitting rules

- One row per "top-level" item. Indented sub-items stay in their parent item, joined with "; ". A parent item such as "meets any of the following:" means nothing without its sub-items, so it is not split.
- Each row has a direction, `polarity`:
  - under a heading like "Inclusion Criteria" → `inclusion`;
  - under "Exclusion Criteria", "Non-inclusion", "...are excluded:" → `exclusion`;
  - the old cancer-trial format (DISEASE CHARACTERISTICS / PATIENT CHARACTERISTICS / PRIOR CONCURRENT THERAPY) counts as `inclusion`, because these are all conditions the patient must meet;
  - no usable heading → `unknown`.
- Other short lines ending in a colon (such as "Hepatic:", "Cohort B:", "Patients must have:") are treated as subheadings, not as criteria. They go into the `heading` column, for example `Substudy A: Group 1 to Group 10 > Inclusion Criteria`.
- Exception: in inclusion criteria, when a lead-in line says "any one of the following / at least one of the following" and the items below it are at the same level, those items are merged into that row (this is an "or" relation; splitting it would be wrong). This is not done in exclusion criteria ("excluded if any of the following" is still correct when split).
- Plain text without bullets: one line, one criterion. Long paragraphs are not split by sentence.
- A line with consecutive numbering like "2. ... 3. ... 4. ..." is split.
- Lines that contain only "None", "N/A" or "Not specified" are dropped.
- `criterion_id` = `NCT-ID:inc|exc|unk:sequence-number`. The sequence number starts at 1 within the same trial and the same direction. The rules are deterministic, so a re-run gives the same IDs.
- `text_hash` = sha1 of the text after lowercasing, normalizing fullwidth/halfwidth characters, removing punctuation and collapsing whitespace. **The comparison symbols `< > = % +` are kept** (`≥` is written as `>=`). Otherwise "age < 18" and "age > 18" would count as the same criterion.

Unit tests: `tests/trials/test_split.py`, 48 tests, using 18 real text passages copied verbatim from the registry (no heading, a single line, nested numbering, multiple cohorts, French, mixed Chinese and English, the old cancer format, and so on). All pass.

## 3. How accurate is the split

### 3.1 Comparison with TrialGPT's expert annotations

TrialGPT's 1,015 annotations cover 103 trials and 1,007 distinct criterion texts. They were cut from the 2021 version of the trial texts at blank lines.
We re-split using today's registry, then checked whether each of their items can be found in our output (both sides get the same normalization first).

| Result | Items | Share |
|---|---|---|
| Exactly the same | 909 | 90.3% |
| Contained in one of our rows (mostly because we merged sub-items into the parent item, on purpose) | 86 | 8.5% |
| We split more finely | 5 | 0.5% |
| Not found (mostly trial text that changed over the years) | 6 | 0.6% |
| Their item is empty | 1 | 0.1% |

"Exactly the same or contained" totals **98.8%**. Of the 995 items that match, 994 have the same direction (inclusion/exclusion).

### 3.2 Comparison with the TREC corpus (3,000 random trials)

In the curated TREC version (2021 text), each criteria block is one item. We cut their items with TrialGPT's method, then compared them with our rows:

| Subset | Trials | Their items | Our rows | Their items matched exactly | Matched or contained | Our rows found in theirs | Trials with the same item count |
|---|---|---|---|---|---|---|---|
| Random 3,000 | 2,999 | 43,649 | 39,503 | 82.6% | 96.5% | 91.3% | 67.8% |
| Of these, not updated after 2020 | 1,989 | 26,768 | 24,723 | 86.0% | 97.0% | 93.1% | 71.4% |

We have about 10% fewer rows than they do. The main reason: their old format also splits sub-items into separate items, while our rules keep them in the parent item.

### 3.3 Manual check of 30 random trials

Random seed 20261124. We drew 30 trials from those with eligibility text and checked each row against the original:

| Case | Trials |
|---|---|
| Every row has correct boundaries and direction | 27 |
| Rows correct, but a subheading carried over to unrelated rows (affects only the `heading` column) | 1 of these (NCT06668727) |
| Split too coarse: old cancer format written as one block, only 1 row under one big heading | 1 (NCT00004177) |
| An explanatory paragraph taken as a criterion | 1 (NCT00001247) |
| The boilerplate "Other protocol-defined inclusion/exclusion criteria apply" taken as an exclusion criterion | 1 (NCT04794010) |

The direction is correct for all 30 trials.

### 3.4 Known failure cases

| Problem | Example | Size of impact |
|---|---|---|
| Old cancer format written as one block on one line, with no line breaks or bullets, cannot be split | NCT00004177 | Rows over 1,000 characters are 0.33% |
| When "the following" items are listed at the same level in exclusion criteria, the subheading carries over to later unrelated rows | NCT06668727, NCT07686042 | Affects only `heading`, not the rows |
| The original indents the whole list under the first item, so one row swallows many items | Rows with ≥10 sub-items are 0.15%. The "* • text" pattern is already handled separately | Small |
| Explanatory text, study-withdrawal conditions and boilerplate taken as criteria | NCT00001247, NCT04827407, "See Disease Characteristics" (4,101 rows) | Small; most get merged by deduplication |
| A heading in the middle of a sentence ("...inclusive. Inclusion criteria for study eye") is not recognized | NCT02989207 | Small |
| One item contains several ideas (the original is written that way) | NCT00996502 | Not a splitting problem; left to the LLM later |
| No heading, so the direction can only be `unknown` | Trials whose rows are all `unknown` are 0.72% | Small |

## 4. Registry-wide numbers

Source: `stats/job03_stats.json`, `per_study_rows_histogram.csv`.

| Item | Value |
|---|---|
| Total criterion rows | **7,464,625** |
| Inclusion | 3,096,554 (41.5%) |
| Exclusion | 4,312,094 (57.8%) |
| Direction unknown | 55,977 (0.7%) |
| Trials with eligibility text | 612,288 |
| Trials with at least one row | 611,497 (the other 791 only say "none" or similar) |
| Rows per trial: mean / median / 90% / 99% / max | 12.2 / 10 / 25 / 43 / 168 |
| Trials with no usable heading at all (all `unknown`) | 0.72% |
| Trials with some rows `unknown` (lead-in text before the heading) | 0.72% |
| Characters per row: mean / median / 90% / 99% | 106 / 69 / 217 / 632 |
| Rows with sub-items | 2.3% |

The estimate of "about 8 million items" from bullets in the data-preparation document agrees with the 7.46 million here.

## 5. Deduplication

Source: `stats/dedup_coverage.csv`, `top50_criteria.csv`.

| Item | Value |
|---|---|
| Distinct `text_hash` values | **5,098,129** |
| Mean rows per hash | 1.46 |
| Criteria that appear only once | 4,430,037, which is 59.4% of all rows |
| Top 100 hashes cover | 3.2% of rows |
| Top 1,000 cover | 7.0% |
| Top 10,000 cover | 12.9% |
| Top 100,000 cover | 22.7% |

Conclusion: **deduplicating identical text saves only about one third**. Most criteria are written differently in each trial.

The 10 most common criteria (the full 50 are in `top50_criteria.csv`; the sample text is one wording under that hash):

| Count | Trials | Criterion |
|---|---|---|
| 27,070 | 26,631 | Pregnancy |
| 13,424 | 13,114 | Age ≥ 18 years |
| 7,526 | 7,480 | Pregnant or lactating women |
| 7,516 | 7,329 | Written informed consent |
| 6,778 | 6,638 | Signed informed consent |
| 6,524 | 6,444 | Pregnant women |
| 5,394 | 5,331 | Pregnancy or lactation |
| 4,937 | 4,820 | Age > 18 years |
| 4,788 | 4,725 | Pregnancy or breastfeeding |
| 4,101 | 2,842 | See Disease Characteristics (boilerplate from the old cancer format) |

Almost all of the top 50 are about pregnancy, age, informed consent, smoking, diabetes, hypertension and ECOG score. Slightly different wordings give different hashes, so if we later want to save LLM calls, we could also do "near-duplicate" deduplication.

## 6. Focus diseases (these set the LLM budget)

### 6.1 How "belongs to a disease" is defined

Scope: `study_type = INTERVENTIONAL` and `overall_status = RECRUITING` (only trials currently recruiting; NOT_YET_RECRUITING is excluded).

A trial belongs to a disease if any one of the following holds:
- one string in its `conditions` matches the "condition-text rule" (case-insensitive), and that string does not match the "exclusion words";
- one **whole term** in its `condition_mesh_terms` (the official MeSH terms) equals the "MeSH rule".

MeSH ancestors are not used; they are too broad. The exact rules are in `DISEASES` in `jobs/03_registry_stats.py`, and are also written into `job03_stats.json`.

| Disease | Condition-text rule (abbreviated) | Exclusion words | MeSH rule |
|---|---|---|---|
| Type 2 diabetes | type 2/II diabetes, diabetes ... type 2, T2D(M), DM2, NIDDM, non-insulin-dependent, adult-onset diabetes | — | Diabetes Mellitus, Type 2 |
| Hypertension | hypertension, hypertensive, high blood pressure, HTN | pulmonary, portal, intracranial, ocular, pregnancy/gestational/eclampsia, intra-abdominal, venous, neonatal, PAH, CTEPH | Hypertension, Essential Hypertension, Hypertension, Malignant, Masked Hypertension |
| Chronic kidney disease | chronic kidney, chronic renal disease/failure/insufficiency/impairment, CKD, end-stage renal/kidney, ESRD, ESKD, diabetic nephropathy/kidney disease | — | Renal Insufficiency, Chronic, Kidney Failure, Chronic, Diabetic Nephropathies |
| Asthma | asthma | — | Asthma..., Status Asthmaticus |
| COPD | COPD, AECOPD, chronic obstructive pulmonary/lung/airway..., emphysema, chronic bronchitis | subcutaneous, interstitial | Pulmonary Disease, Chronic Obstructive, Pulmonary Emphysema, Bronchitis, Chronic |
| Breast cancer | breast (within 30 characters) + cancer/carcinoma/neoplasm/tumor/malignan, mammary carcinoma, DCIS, TNBC | — | Breast Neoplasms..., Breast Carcinoma In Situ, Carcinoma, Ductal, Breast |
| Colorectal cancer | colorectal/colon/rectal/rectum/sigmoid/large bowel + cancer word, CRC, mCRC | — | Colorectal Neoplasms..., Colonic Neoplasms, Rectal Neoplasms, Sigmoid Neoplasms |
| Lung cancer | lung (within 30 characters) + cancer word, NSCLC, SCLC, non-small cell, small-cell lung, bronchogenic carcinoma | — | Lung Neoplasms, Carcinoma, Non-Small-Cell Lung, Small Cell Lung Carcinoma, Adenocarcinoma of Lung |

Points to know:
- Chronic kidney disease **includes** end-stage kidney disease and dialysis patients.
- One trial can belong to several diseases (for example a trial that studies both diabetes and hypertension). In the union, each trial counts once.
- Many cancer trials are "basket trials" that take several solid tumours at once. They count toward breast, colorectal and lung cancer at the same time. Colorectal cancer also includes some screening trials (the participants do not have cancer yet).
- The 15 most common condition wordings per disease are in `stats/focus_top_conditions.csv`. They can be used to check for wrong inclusions.

### 6.2 Interventional trials currently recruiting

Source: `stats/focus_subsets_recruiting.csv`. "Deduplicated" means the number of distinct `text_hash` values in the subset.

| Disease | Trials | Criterion rows | Deduplicated | Mean characters per item | Total characters after dedup | Text match only / MeSH only |
|---|---|---|---|---|---|---|
| Type 2 diabetes | 604 | 9,539 | 8,562 | 105 | 0.94 M | 56 / 44 |
| Hypertension | 379 | 5,149 | 4,742 | 94 | 0.47 M | 39 / 31 |
| Chronic kidney disease | 385 | 6,154 | 5,751 | 109 | 0.65 M | 52 / 40 |
| Asthma | 236 | 3,583 | 3,258 | 134 | 0.44 M | 57 / 2 |
| COPD | 303 | 4,469 | 4,125 | 101 | 0.43 M | 18 / 24 |
| Breast cancer | 1,805 | 34,216 | 29,708 | 152 | 4.87 M | 295 / 57 |
| Colorectal cancer | 1,192 | 23,648 | 20,688 | 151 | 3.34 M | 191 / 68 |
| Lung cancer | 1,694 | 35,187 | 30,245 | 169 | 5.54 M | 284 / 76 |
| **First five (chronic diseases) total** | **1,795** | **27,331** | **24,433** | 107 | 2.76 M | |
| **All eight total** | **6,042** | **111,569** | **94,249** | 145 | 14.85 M | |

Rough estimate: English is about 4 characters per token. All eight after dedup are about 14.85 million characters, about 3.7 million input tokens (not counting the prompt). The first five are about 0.69 million tokens.

If "not yet recruiting" (NOT_YET_RECRUITING) is also counted (`focus_subsets_recruiting_or_not_yet.csv`): first five 2,738 trials, 40,085 rows, 35,512 after dedup; all eight 8,661 trials, 155,897 rows, 129,971 after dedup.

## 7. Upper age limits: who is ruled out by age

Source: `stats/age_upper_limit_by_year.csv` (all interventional trials), `age_upper_limit_by_year_adult_trials.csv`, `age_upper_limit_by_disease_period_adult_trials.csv`.

"Adult trials" = all trials minus pure paediatric trials whose upper age limit is below 18. Without this filter, most of "upper limit ≤ 65" would actually be paediatric trials. The year is the year of first posting.

Adult interventional trials, by period:

| Period | Trials | Has upper age limit | Limit ≤ 65 | Limit ≤ 75 |
|---|---|---|---|---|
| 1999–2005 | 19,857 | 39% | 20% | 29% |
| 2006–2010 | 57,605 | 50% | 27% | 38% |
| 2011–2015 | 77,984 | 55% | 30% | 41% |
| 2016–2020 | 110,589 | 54% | 28% | 40% |
| 2021–2026 | 172,553 | 55% | 31% | 43% |

By disease (adult interventional trials, share with "limit ≤ 75", all statuses counted):

| Disease | 1999–2005 | 2006–2010 | 2011–2015 | 2016–2020 | 2021–2026 |
|---|---|---|---|---|---|
| Type 2 diabetes | 48% | 54% | 54% | 54% | 51% |
| Hypertension | 29% | 39% | 42% | 40% | 39% |
| Chronic kidney disease | 27% | 26% | 24% | 23% | 28% |
| Asthma | 56% | 66% | 66% | 58% | 51% |
| COPD | 20% | 22% | 19% | 18% | 21% |
| Breast cancer | 17% | 16% | 19% | 24% | 31% |
| Colorectal cancer | 13% | 15% | 22% | 26% | 31% |
| Lung cancer | 8% | 9% | 15% | 20% | 22% |

(The per-disease numbers for "has a limit" and "≤ 65" are in the same CSV.)

**Is there a trend:**
- All adult trials: from 2005 to about 2011, more and more trials set an upper age limit. The next ten years were roughly flat, with a slight rise again after 2022 (limit ≤ 75 went from 40% to 45% in 2026). There is no sign that "age limits are decreasing".
- The three cancers show the clearest trend, and it is **getting stricter**: more and more trials set an upper age limit. Lung cancer rose from 17% to 34%, colorectal cancer from 24% to 44%. The increase is mainly limits of 70–75 years. Limits below 65 have always been rare (lung cancer 1–2%).
- Asthma goes the other way: limit ≤ 65 fell from 53% (2006–2010) to 36%. COPD and chronic kidney disease have always rarely set low limits, and changed little.
- This is description only. Country, phase and sponsor are not controlled for. The change in cancer trials may come from a change in registration sources (for example more trials from certain countries). This was not verified.

## 8. Spark run time and core count

`jobs/02_split_criteria.py` was run with different core counts. The input is always cut into 96 partitions. The time is for the "split plus write Parquet" step, without start-up and checks.
A single-core full run takes 6 minutes, which is over 3 minutes, so as required we also ran a fixed 20% sample (selected by `crc32(nct_id) % 100 < 20`, 122,834 trials). Both are listed.

| Cores | Full data (7.46 M rows) s | Speed-up | 20% sample (1.49 M rows) s | Speed-up |
|---|---|---|---|---|
| 1 | 345.5 | 1.0 | 85.5 | 1.0 |
| 4 | 106.5 | 3.2 | 24.4 | 3.5 |
| 8 | 69.0 | 5.0 | 20.2 | 4.2 |
| 16 | 44.8 | 7.7 | 16.1 | 5.3 |
| 24 | 41.1 | 8.4 | 15.1 | 5.7 |

Speed-up slows after 8 cores. Reasons: the splitting itself is Python, so data moves back and forth between the JVM and Python; the output is written to a Windows disk (`/workspace`), and disk writes are the bottleneck; and during the test another job was also running Spark on the same machine, so the numbers have some noise.

Total time per job (with start-up and checks) is in `stats/spark_timings.csv`: job 01 took 77 s, job 02 55 s, job 03 51 s.

## 9. How to re-run

From the repository root (PowerShell):

```powershell
docker compose up -d                                                    # Kafka, PostgreSQL (spark depends on them)
docker compose run --rm spark python3 jobs/01_ingest_trials.py          # about 1.5 minutes
docker compose run --rm spark python3 jobs/02_split_criteria.py         # about 1 minute
docker compose run --rm spark python3 jobs/03_registry_stats.py         # about 1 minute

# Core-count comparison (output goes to /scratch, does not overwrite data/processed)
foreach ($n in 1,4,8,16,24) { docker compose run --rm spark python3 jobs/02_split_criteria.py --master "local[$n]" --bench }
foreach ($n in 1,4,8,16,24) { docker compose run --rm spark python3 jobs/02_split_criteria.py --master "local[$n]" --bench --sample 20 }
docker compose run --rm spark python3 jobs/03_registry_stats.py         # run again to collect the core-count results into spark_timings.csv

# Local machine: unit tests and TrialGPT comparison
.venv\Scripts\python -m pytest tests/trials
$env:PYTHONPATH = "src"; .venv\Scripts\python -m ctm.trials.check_trialgpt
```

`docker-compose.yml` adds `PYTHONPATH: /workspace/src` to the spark service. Spark's Python processes use it to find the `ctm` package.
