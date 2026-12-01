# 16 Registry-wide statistics (Experiment 6): upper age limits, excluded populations, numeric thresholds

Run on 2026-12-01 on the host (Python with pyarrow, streamed in batches, no Spark), under a 6 GB memory cap. Input: the registry snapshot of 2026-11-24 (613,368 trials, 7,464,625 criterion rows) and the converted rules of the five chronic diseases (`data/processed/rules/full_a/`). Owner: Zihan Deng.

## Conclusions

1. **Upper age limits did not become rarer.** Among adult interventional trials (n = 438,588), the share with an upper age limit rose from 39.4% (first posted 1999–2005) to 50.1% (2006–2010) and has stayed between 53.7% and 55.4% since 2011; the share with a limit of at most 75 years went from 29.2% to 43.2%, at most 65 years from 19.6% to 30.7% (2021–2026). The three cancers show the clearest rise (lung cancer: any limit 17.1% → 34.2%, almost all of it limits between 66 and 75 years); asthma goes the other way (limit ≤ 65: 53.1% in 2006–2010 → 35.6% in 2021–2026).
2. **Excluded populations** (447,877 interventional trials that have exclusion criteria, keyword rules on the exclusion rows): 44.9% of trials exclude pregnant or breastfeeding women, 26.2% people with mental illness, 19.6% people with renal impairment, 17.1% hepatic impairment, 16.0% people with HIV. From 2005 to 2026 the mental-illness share rose (23.2% → 29.2%) and the renal, hepatic and HIV shares fell slightly from their peaks around 2009–2010. Renal impairment is excluded in 45–49% of trials of type 2 diabetes, hypertension and chronic kidney disease; HIV in 37.4% of lung cancer trials.
3. **Numeric thresholds** in our converted rules (1,795 trials of the five chronic diseases; 954 have at least one): the most common limits are eGFR ≥ 30 (114 trials), HbA1c ≥ 6.5% (80) and ≤ 10% (76), BMI ≤ 40 (86) and ≥ 25 (79), systolic BP ≤ 160 mmHg (76).
4. **Precision of the recognition rules**, checked internally, not by clinical experts: population rules 87–97% per population (138 of 150 sampled rows, 92.0%, Wilson 95% 86.5–95.4%); threshold extraction 100 of 100 (Wilson 95% 96.3–100%). Recall was not measured.
5. All trends are descriptive: country, phase, sponsor and other trial properties are not controlled for, and no cause is claimed.

## 1. What was run

| Step | Script | Peak memory | Wall time |
|---|---|---|---|
| Aggregation (all trials, all criterion rows, converted rules) | `scripts/exp6_registry_stats.py` | 2.29 GB (cap 6 GB) | 28.8 s |
| Figures and precision from the verdict files | `scripts/exp6_registry_charts.py` | 0.89 GB (run log) | not recorded |

- Library code: `src/ctm/analysis/populations.py` (keyword rules, sample key, Wilson interval), `thresholds.py` (limits from rule atoms), `conditions.py` (focus diseases, MeSH groups), `figstyle.py`; unit tests in `tests/analysis/`.
- Elapsed time at the end of each step of the aggregation (`exp6_summary.json`): trials loaded 9.4 s, age 9.6 s, thresholds 9.8 s, populations 28.0 s.
- Outputs: `data/processed/stats/exp6/` (CSV tables, `exp6_summary.json`, `precision.json`, the two hand-check samples) and `docs/figures/exp6_*.png|svg`, `docs/figures/captions_exp6.txt`. The verdicts of the hand checks are kept next to the figures: `docs/figures/exp6_handcheck_populations.csv`, `docs/figures/exp6_handcheck_thresholds.csv`.

## 2. Method

### 2.1 Denominators

| Part | Denominator | n |
|---|---|---|
| Year | `first_post_year` (first posting on ClinicalTrials.gov); 2026 is a partial year (to the snapshot of 2026-11-24) | |
| Age | Interventional trials minus purely paediatric ones (upper age limit < 18 years), as in `jobs/03_registry_stats.py` | 438,588 |
| Populations | Interventional trials with a first-posting year (468,124) that have at least one exclusion-polarity criterion row | 447,877 (3,743,162 exclusion rows) |
| Populations, figure by year | The same, first posted 2005–2026 | 443,698 |
| Thresholds | The 1,795 recruiting interventional trials of the five chronic diseases converted in `full_a` | 1,795 |

- The age tables reproduce those of `jobs/03_registry_stats.py`: 28 years compared, same trial counts, largest share difference 0.00005 (rounding).
- Focus diseases use the condition-text or MeSH rule of `jobs/03_registry_stats.py` (all statuses); a trial can belong to several diseases.
- The gap between all interventional trials and those with exclusion rows is mostly trials whose eligibility text has no separate exclusion section (for example the old cancer format); they are left out of the population shares.

### 2.2 Recognition rules

- **Populations**: a trial counts for a population when at least one of its exclusion rows matches that population's regular expression (`ctm.analysis.populations`, case-insensitive). The rules are written so that Python's `re` and RE2 (used by `pyarrow.compute` for the registry pass) give the same answer; `tests/analysis/test_populations.py` checks both engines on examples.

| Population | Matches (abridged; full patterns in `exp6_summary.json` and `captions_exp6.txt`) |
|---|---|
| Pregnant or breastfeeding | pregnan, breast-feed, lactating / lactation, nursing mothers / women |
| Renal impairment | renal / kidney + impairment, insufficiency, failure, ...; dialysis; creatinine clearance, CrCl, eGFR, GFR, creatinine; CKD, ESRD, ESKD; nephropathy, nephrotic |
| Hepatic impairment | hepatic / liver + impairment, ..., enzymes, cirrhosis; cirrho; Child-Pugh; ALT, AST, SGOT, SGPT; transaminase, aminotransferase, bilirubin; hepatic encephalopathy |
| People with HIV | HIV, human immunodeficiency virus, acquired immunodeficiency; "AIDS" only in capitals |
| Mental illness | psychiatr, mental illness / disorder, schizo, bipolar, psychosis / psychotic, depressi, suicid, anxiety disorder, post-traumatic stress / PTSD, obsessive-compulsive, eating disorders, personality disorder; after deleting false friends such as "respiratory depression", "bone marrow depression", "ST-segment depression" |

- **Thresholds**: every `lab` atom with a numeric bound in a criterion with status `rule` (full or partial), for eight labs (eGFR, HbA1c, BMI, systolic and diastolic BP, UACR, haemoglobin, LVEF). Each bound is turned into the side on which the patient stays eligible, taking the criterion's polarity and the number of enclosing `not` nodes into account (`ctm.analysis.thresholds`). Counted once per (trial, lab, side, value). Excluded two-sided bands (for example "exclude 7 ≤ HbA1c ≤ 8") are left out of the histograms (18 band halves).

### 2.3 Precision samples

- **How drawn**: for each population, the 30 matched exclusion rows with the smallest blake2b key of (6893, population, criterion_id), among interventional trials with a first-posting year; for thresholds, the 100 distinct (criterion, lab, side, value) limits with the smallest key of (6893, "threshold", criterion_id, lab, side, value). The key does not depend on file order, so the samples are reproducible.
- **How judged**: every sampled row was read against its full criterion text, checked internally, not by clinical experts. Population verdict 1 = the criterion excludes (some of) that population on account of that condition; 0 = it does not; "borderline" counts as wrong in the strict figure and as right in the lenient one. Threshold verdict 1 = lab, side and value agree with the text.
- The mental-illness pattern was tightened after the first sample had been read ("developmental disorder" had matched as "mental disorder"); the sample for that population is not independent of the change, so its precision is slightly optimistic.

| Rule | n | Correct (strict) | Correct (lenient) | Precision (strict) | Wilson 95% |
|---|---|---|---|---|---|
| Pregnant or breastfeeding | 30 | 28 | 28 | 93.3% | 78.7–98.2% |
| Renal impairment | 30 | 28 | 28 | 93.3% | 78.7–98.2% |
| Hepatic impairment | 30 | 29 | 29 | 96.7% | 83.3–99.4% |
| People with HIV | 30 | 27 | 27 | 90.0% | 74.4–96.5% |
| Mental illness | 30 | 26 | 28 | 86.7% | 70.3–94.7% |
| All five (unweighted, 5 strata of 30) | 150 | 138 | 140 | 92.0% | 86.5–95.4% |
| Threshold extraction | 100 | 100 | | 100% | 96.3–100% |

The 12 strict errors in the population sample:
- Pregnancy (2): a maternal trial where pregnant women are the target population; a contraception requirement (excludes fertile women not using contraception, not pregnant women).
- Renal (2): a list of laboratory tests to be done; "creatinine kinase" written for creatine kinase.
- Hepatic (1): hepatitis B/C and HIV serology, not hepatic impairment.
- HIV (3): post-exposure prophylaxis (excludes HIV-negative people); infants born to mothers with HIV (exposure, not infection); generic acquired immunodeficiency, not specifically HIV.
- Mental illness (4): a staff criterion (years of psychiatric nursing experience); family history of psychotic or affective disorder; two borderline rows (substance dependence diagnosed with a neuropsychiatric interview, matched on the instrument's name; risk to others judged by a treating psychiatrist).

In the threshold sample, one row is a literal reading of an unusual text (an exclusion of HbA1c < 6.5%); lab, side and value agree with the text, so it counts as correct.

## 3. Results

### 3.1 Upper age limits

![Upper age limits by year](../figures/exp6_age_upper_limit_by_year.png)

Adult interventional trials, by period of first posting (`age_by_disease_period_adult.csv`):

| Period | Trials | Any upper limit | Limit ≤ 75 | Limit ≤ 65 |
|---|---|---|---|---|
| 1999–2005 | 19,857 | 39.4% | 29.2% | 19.6% |
| 2006–2010 | 57,605 | 50.1% | 38.1% | 26.5% |
| 2011–2015 | 77,984 | 54.5% | 41.4% | 29.7% |
| 2016–2020 | 110,589 | 53.7% | 40.0% | 28.0% |
| 2021–2026 | 172,553 | 55.4% | 43.2% | 30.7% |

- By single year (`age_by_year_adult.csv`): 44.2% in 2005, 55.5% in 2014, 53.0% in 2020, 55.3% in 2026 (partial year). Before 2005 there are few trials per year (319 to 3,205) and the shares jump around.
- Where the limit is set (`age_limit_values_adult.csv`, share of all adult interventional trials of the period):

![Where the upper age limit is set](../figures/exp6_age_limit_values.png)

| Period | < 65 | 65 | 66–74 | 75 | 76–85 | > 85 |
|---|---|---|---|---|---|---|
| 1999–2005 | 13.6% | 6.1% | 4.7% | 4.8% | 5.4% | 4.8% |
| 2006–2010 | 18.6% | 7.9% | 5.7% | 5.9% | 8.2% | 3.7% |
| 2011–2015 | 21.3% | 8.4% | 5.9% | 5.8% | 9.0% | 4.2% |
| 2016–2020 | 20.5% | 7.4% | 5.8% | 6.2% | 8.7% | 5.0% |
| 2021–2026 | 22.3% | 8.4% | 5.1% | 7.3% | 8.0% | 4.2% |

By focus disease (any limit / ≤ 75 / ≤ 65, first and last period):

![Upper age limits by disease](../figures/exp6_age_upper_limit_by_disease.png)

| Disease | Trials (all periods) | 1999–2005 | 2021–2026 |
|---|---|---|---|
| Type 2 diabetes | 8,831 | 66.2% / 48.3% / 8.9% | 61.3% / 51.0% / 26.8% |
| Hypertension | 5,193 | 51.0% / 29.2% / 11.8% | 52.4% / 38.5% / 23.3% |
| Chronic kidney disease | 4,178 | 39.9% / 26.9% / 10.4% | 44.8% / 27.7% / 13.4% |
| Asthma | 3,003 | 67.4% / 56.0% / 35.2% | 65.1% / 51.5% / 35.6% |
| COPD | 4,143 | 41.6% / 19.9% / 2.5% | 50.2% / 20.6% / 9.8% |
| Breast cancer | 12,694 | 28.7% / 16.7% / 8.2% | 40.4% / 31.4% / 8.6% |
| Colorectal cancer | 7,703 | 24.2% / 12.7% / 1.6% | 44.5% / 30.5% / 3.4% |
| Lung cancer | 10,467 | 17.1% / 7.7% / 1.0% | 34.2% / 22.4% / 1.6% |

- In the three cancers the limit ≤ 65 stays flat while "any limit" and "≤ 75" rise together, so the added limits lie mostly between 66 and 75 years.
- Asthma has the highest share of low limits; it peaked in 2006–2010 (≤ 65: 53.1%) and fell to 35.6%.
- Per-year counts per disease: `age_by_disease_year_adult.csv`.

### 3.2 Excluded populations

![Population exclusions by year](../figures/exp6_population_exclusions_by_year.png)

All years (447,877 trials; `exp6_summary.json`):

| Population | Matched exclusion rows | Trials excluding | Share of trials |
|---|---|---|---|
| Pregnant or breastfeeding | 221,083 | 201,083 | 44.9% |
| Mental illness | 155,453 | 117,227 | 26.2% |
| Renal impairment | 98,615 | 87,725 | 19.6% |
| Hepatic impairment | 90,584 | 76,534 | 17.1% |
| People with HIV | 77,446 | 71,806 | 16.0% |

Selected years (`populations_by_year.csv`):

| Year | Trials | Pregnancy | Renal | Hepatic | HIV | Mental |
|---|---|---|---|---|---|---|
| 2005 | 10,009 | 42.4% | 20.0% | 18.3% | 13.8% | 23.2% |
| 2009 | 12,963 | 47.1% | 22.0% | 19.8% | 19.8% | 25.3% |
| 2010 | 13,034 | 46.7% | 23.2% | 20.3% | 18.8% | 25.4% |
| 2015 | 18,783 | 46.7% | 20.7% | 18.3% | 16.9% | 24.3% |
| 2020 | 25,681 | 45.4% | 19.7% | 17.5% | 16.3% | 25.1% |
| 2026 (partial) | 36,753 | 44.2% | 17.9% | 14.8% | 12.9% | 29.2% |

By focus disease, all years (`populations_by_disease.csv`):

![Population exclusions by disease](../figures/exp6_population_exclusions_by_disease.png)

| Group | Trials | Pregnancy | Renal | Hepatic | HIV | Mental |
|---|---|---|---|---|---|---|
| All interventional | 447,877 | 44.9% | 19.6% | 17.1% | 16.0% | 26.2% |
| Type 2 diabetes | 8,701 | 50.2% | 46.5% | 35.3% | 11.6% | 24.4% |
| Hypertension | 5,036 | 48.0% | 44.6% | 24.8% | 6.1% | 18.7% |
| Chronic kidney disease | 4,112 | 48.0% | 48.9% | 28.3% | 17.2% | 15.2% |
| Asthma | 3,591 | 42.6% | 12.1% | 13.0% | 13.4% | 16.3% |
| COPD | 4,041 | 35.5% | 16.0% | 15.5% | 10.1% | 18.2% |
| Breast cancer | 11,526 | 53.5% | 13.9% | 14.0% | 23.1% | 30.0% |
| Colorectal cancer | 7,041 | 55.5% | 19.9% | 17.6% | 25.8% | 27.4% |
| Lung cancer | 9,602 | 56.2% | 25.3% | 14.1% | 37.4% | 28.4% |

- The renal share in chronic kidney disease trials (48.9%) can include exclusion rows that bound kidney function inside the target population (for example excluding the most severe stages), not only rows that keep people with kidney disease out; the keyword rule cannot tell these apart, and how often this happens was not counted.
- Lung cancer trials excluding people with HIV, by period: 18.7% (1999–2005), 25.7%, 33.6%, 43.9% (2016–2020), 40.1% (2021–2026).
- The mental-illness share rose in every focus disease between the first and last period (for example type 2 diabetes 11.8% → 31.4%, COPD 13.8% → 21.8%).
- Shares are of trials with at least one exclusion row; the number of exclusion rows per trial is not controlled for, and trials with longer exclusion lists have more chances to match.

### 3.3 Numeric thresholds in the converted rules

![Lab thresholds](../figures/exp6_lab_thresholds.png)

- 3,006 lab atoms with numeric bounds; 2,805 limits after counting each (trial, lab, side, value) once; 18 band halves left out; 954 of the 1,795 trials have at least one limit.

| Lab | Lower limits (needs value ≥) | Upper limits (needs value ≤) | Most common lower | Most common upper |
|---|---|---|---|---|
| BMI (kg/m²) | 398 | 333 | 25 (79 trials), 18 (66) | 40 (86), 35 (72) |
| HbA1c (%) | 254 | 318 | 6.5 (80), 7.0 (49) | 10.0 (76), 9.0 (38) |
| eGFR (mL/min/1.73 m²) | 348 | 130 | 30 (114), 60 (71) | 60 (41), 90 (16) |
| Systolic BP (mmHg) | 174 | 226 | 140 (56), 130 (36) | 160 (76), 180 (49) |
| Diastolic BP (mmHg) | 112 | 213 | 90 (41), 80 (29) | 100 (69), 110 (50) |
| UACR (mg/g) | 57 | 55 | 30 (25), 300 (11) | 300 (17), 5000 (15) |
| Haemoglobin (g/dL) | 95 | 10 | 10 (18), 9 (16) | 11 and 12 (3 each) |
| LVEF (%) | 77 | 5 | 40 (30), 50 (15) | 40 and 50 (2 each) |

- Limits cluster on round values and on guideline cut-offs (eGFR 30 / 45 / 60, HbA1c 6.5%, BMI 25 / 30 / 40).
- These come from our converter's rules, so they cover only what the converter turned into `lab` atoms; the counts are per trial and are not weighted by trial size.

## 4. What was not measured or not verified

- **Recall of the population rules was not measured.** Exclusions worded in ways the rules miss are not counted, while false matches are; the error in the shares can go either way.
- **The precision samples were checked internally, not by clinical experts**, and are small (30 rows per population; the 95% intervals are 16 to 24 points wide). The mental-illness pattern was tightened after its first sample had been read ("developmental disorder" had matched as "mental disorder"), so that population's precision is slightly optimistic.
- The threshold check confirms that our reading of the rule atoms agrees with the criterion text; it does not measure the converter's recall (thresholds the converter did not turn into atoms) and covers only the five chronic diseases.
- All trends are descriptive. Country, phase, sponsor, trial size and the length of the exclusion list are not controlled for; no cause is tested.
- 2026 is a partial year (to 2026-11-24). Years before 2005 have few trials and many in the old cancer format without a separate exclusion section.
- A trial counts for a population if any one exclusion row matches; a row that excludes only a subgroup (for example severe hepatic impairment) counts the same as one that excludes everyone in the group.
- Focus-disease membership comes from the condition-text or MeSH rule of `jobs/03_registry_stats.py`; its own precision was not re-checked here.

## 5. Commands and files

```powershell
# Aggregation (reads the whole registry; about 30 s, peak 2.3 GB)
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp6_registry_stats.py
# Figures, captions and precision from the verdict files
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\exp6_registry_charts.py
# Unit tests of the rules
.venv\Scripts\python.exe -m pytest tests\analysis
```

Files:
- `data/processed/stats/exp6/`: `exp6_summary.json` (definitions, totals, rules), `age_by_year_adult.csv`, `age_by_disease_period_adult.csv`, `age_by_disease_year_adult.csv`, `age_limit_values_adult.csv`, `populations_by_year.csv`, `populations_by_disease.csv`, `thresholds_atoms.csv`, `thresholds_counts.csv`, `handcheck_populations_sample.csv`, `handcheck_thresholds_sample.csv`, `precision.json`, `run_mem_stats.json`.
- `docs/figures/`: `exp6_age_upper_limit_by_year`, `exp6_age_upper_limit_by_disease`, `exp6_age_limit_values`, `exp6_population_exclusions_by_year`, `exp6_population_exclusions_by_disease`, `exp6_lab_thresholds` (`.png`; the script also writes `.svg` copies, which are not kept in the repository), `captions_exp6.txt`, and the verdict files `exp6_handcheck_populations.csv`, `exp6_handcheck_thresholds.csv`.
