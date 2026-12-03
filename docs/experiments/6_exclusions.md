# Experiment 6: whom do trials exclude, and has that changed?

## Question

Across the whole registry, how often do trials set an upper age limit or exclude pregnant women, people with kidney or liver impairment, people with HIV or people with mental illness, and how has that changed by year and disease? Which numeric lab limits do the converted rules of our five diseases use?

## Setup

| | |
|---|---|
| Registry | snapshot of 2026-11-24: 613,368 trials, 7,464,625 criterion rows |
| Age | interventional trials minus purely paediatric ones (upper limit under 18): 438,588 trials, structured maximum-age field |
| Populations | interventional trials with at least one exclusion row: 447,877 trials, 3,743,162 exclusion rows; a trial counts when any exclusion row matches the group's keyword rule |
| Thresholds | numeric bounds of lab atoms in the converted rules of the 1,795 trials of the five chronic diseases |
| Precision | 30 random matched rows per population and 100 random limits, each read against its full text by the team |
| Hardware | one laptop, host Python with pyarrow, 2.3 GB peak, about 30 s |

Year means the year the trial was first posted; 2026 is a partial year.

## Result

**Upper age limits did not become rarer: the share of adult trials with one rose from 39% (1999-2005) to about 54-55% and has stayed there since 2011. 45% of trials exclude pregnant or breastfeeding women. These are descriptive counts.**

| Period | Adult trials | Any upper limit | Limit at most 75 | Limit at most 65 |
|---|---|---|---|---|
| 1999-2005 | 19,857 | 39.4% | 29.2% | 19.6% |
| 2006-2010 | 57,605 | 50.1% | 38.1% | 26.5% |
| 2011-2015 | 77,984 | 54.5% | 41.4% | 29.7% |
| 2016-2020 | 110,589 | 53.7% | 40.0% | 28.0% |
| 2021-2026 | 172,553 | 55.4% | 43.2% | 30.7% |

![Share of adult interventional trials with an upper age limit, by year](../figures/exp6_age_upper_limit_by_year.png)

*Adult interventional trials (n = 438,588): share with the maximum-age field set, and with it at most 75 or 65 years; lower panel, trials per year.*

The three cancers show the clearest rise: in lung cancer trials any limit went from 17.1% to 34.2%, almost all of the added limits between 66 and 75 years. Asthma goes the other way: limits of 65 or lower fell from 53.1% (2006-2010) to 35.6% (2021-2026).

![Upper age limits by focus disease](../figures/exp6_age_upper_limit_by_disease.png)

*Same denominator, restricted to the trials of each focus disease (condition text or MeSH; a trial can be in several diseases).*

![Where the upper age limit is set](../figures/exp6_age_limit_values.png)

*Share of all adult interventional trials of each period whose maximum age falls in each range.*

| Excluded group | Trials excluding | Share | Rule precision (30 rows) |
|---|---|---|---|
| Pregnant or breastfeeding | 201,083 | 44.9% | 28/30 |
| Mental illness | 117,227 | 26.2% | 26/30 |
| Renal impairment | 87,725 | 19.6% | 28/30 |
| Hepatic impairment | 76,534 | 17.1% | 29/30 |
| People with HIV | 71,806 | 16.0% | 27/30 |

From 2005 to 2026 the mental-illness share rose (23.2% to 29.2%), while the renal, hepatic and HIV shares fell slightly from their peaks around 2009-2010. Renal impairment is excluded in 45-49% of trials in type 2 diabetes, hypertension and chronic kidney disease; HIV in 37.4% of lung cancer trials.

![Population exclusions by year](../figures/exp6_population_exclusions_by_year.png)

*Interventional trials first posted 2005-2026 with at least one exclusion row (n = 443,698); the dashed line is all interventional trials. Precision from 30 random matched rows per group; recall not measured.*

![Population exclusions by focus disease](../figures/exp6_population_exclusions_by_disease.png)

*Same rule, all years 1999-2026, by focus disease.*

In the converted rules, 954 of the 1,795 trials have at least one numeric lab limit (2,805 limits). The most common are eGFR at least 30 (114 trials), HbA1c at least 6.5% (80) or at most 10% (76), BMI at most 40 (86) or at least 25 (79), and systolic blood pressure at most 160 mmHg (76). Limits cluster on round values and guideline cut-offs.

![Numeric lab limits in the converted rules](../figures/exp6_lab_thresholds.png)

*Each limit is a numeric bound of a lab atom, turned into the side on which a patient stays eligible and counted once per trial, lab, side and value. Extraction precision on 100 random limits: 100/100.*

## What it does not show

- No cause is tested. Country, phase, sponsor, trial size and the length of the exclusion list are not controlled for, and longer exclusion lists have more chances to match.
- Recall of the keyword rules was not measured: exclusions worded in ways the rules miss are not counted, while false matches are, so the error can go either way.
- Precision was checked by the team on small samples (138 of 150 rows overall, 95% interval 86.5-95.4%), not by clinical experts. The mental-illness pattern was tightened after its first sample was read, so its precision is slightly optimistic.
- A row that excludes only a subgroup (for example severe hepatic impairment) counts the same as one that excludes the whole group; in kidney disease trials the renal share can include rows that bound kidney function inside the target population.
- The threshold check confirms our reading of the rule atoms, not the converter's recall, and covers only the five chronic diseases.

## Reproduce

```powershell
# aggregation over the whole registry (about 30 s, peak 2.3 GB)
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp6_registry_stats.py
# figures and precision from the hand-check verdict files
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\exp6_registry_charts.py
.venv\Scripts\python.exe -m pytest tests\analysis
```

The keyword rules are in `src/ctm/analysis/populations.py`; tables are written to `data/processed/stats/exp6/`.
