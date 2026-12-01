# 17 Share of registry criteria our converter would turn into rules (Experiment 4)

Run on 2026-12-01 on the host (Python, scikit-learn, pyarrow batches, no Spark), under a 6 GB memory cap. No API calls and no spending. Owner: Zihan Deng.

## Conclusions

1. **Registry-wide estimate: 25.7% of all 7,464,625 criterion rows (95% interval 25.1–26.4%) are criteria our converter would turn into an executable rule** (full or partial); 18.2% (17.7–18.6%) would be full rules. Interventional trials only: 25.5% (24.9–26.2%). Counted over the 5,098,129 distinct texts instead of rows: 19.9% (19.2–20.5%).
2. **The interval is too narrow to be the whole uncertainty.** It covers only the classifier's error as measured in cross-validation. When the classifier trained on the five chronic diseases alone is corrected with its error on the cancer sample (a domain-shift check), the estimate is 29.4% (26.9–31.7%). We read the plausible range as **about 25% to 32%**, still conditional on our converter's labels.
3. **The classifier separates rule from non-rule well inside the training diseases** (trial-grouped cross-validation on texts not seen in training: AUROC 0.943, calibration error 0.007) but **less well on a disease area it was not trained on** (cancer: AUROC 0.906, mean predicted rule probability 23.9% against 19.7% labelled).
4. **By year**: the estimated share falls slowly, from 28.0% (2005) to 24.2% (2026, partial year); full rules from 21.5% to 15.4%. **By condition group**: highest in nutritional and metabolic diseases (37.7%), lowest in neoplasms (20.6%). These are descriptive and partly reflect how close each area is to the training diseases.
5. **The labels are our own converter's output, not ground truth**; every number here means "what our converter, with our data catalogue, would turn into a rule". The paid validation sample of the original plan (30,000 criteria labelled by a model) was not run; section 6 gives its counted cost.

## 1. What was run

| Step | Command | Peak memory | Wall time |
|---|---|---|---|
| Train and validate | `exp4_translatable.py train` | 0.96 GB (cap 6 GB) | 211 s |
| Apply to the whole registry | `exp4_translatable.py apply` | 3.23 GB (cap 6 GB) | 1,592 s |
| Counted cost of a paid sample (no API call) | `exp4_translatable.py cost` | 0.34 GB (cap 4 GB) | 2.3 s |
| Figures and corrected estimates | `exp4_translatable.py charts` | 0.73 GB (cap 4 GB) | 3.6 s |

- Script `scripts/exp4_translatable.py`; library `src/ctm/analysis/translatable.py` (labels, prevalence correction, cluster bootstrap, calibration, cost model); tests `tests/analysis/test_translatable.py`.
- Outputs: `data/processed/stats/exp4/` (`validation.json`, `estimates.json`, `registry_predictions.csv`, `apply_meta.json`, `cost_estimate.json`, out-of-fold predictions, models, logs) and `docs/figures/exp4_*.png|svg`, `docs/figures/captions_exp4.txt`.

## 2. Method

### 2.1 Labels and training set

- **Labels**: the six-way output of our converter (`data/processed/rules/full_a/`): `rule_full`, `rule_partial` (a rule with `opaque` parts), `text`, `unobservable`, `human`, `not_patient`. "Rule" in this document means `rule_full` + `rule_partial`.
- **Training rows** (`validation.json`, `training_set`):

| Source | Rows | Trials | Distinct texts | Full rule | Partial rule | Text | Unobservable | Human | Not patient |
|---|---|---|---|---|---|---|---|---|---|
| Five chronic diseases (type 2 diabetes, hypertension, chronic kidney disease, asthma, COPD) | 27,331 | 1,795 | 24,433 | 25.6% | 10.5% | 19.8% | 24.8% | 16.6% | 2.7% |
| Cancer sample (breast, colorectal, lung) | 2,812 | 150 | 2,716 | 13.9% | 7.4% | 26.2% | 31.1% | 18.2% | 3.1% |

- No text has conflicting labels.
- The training diseases are not a random sample of the registry: five chronic diseases chosen for the matching experiments plus a 150-trial cancer sample.

### 2.2 Classifier

- TF-IDF of word 1–2-grams and character 3–5-grams, multinomial logistic regression; the criterion's polarity is given to the model as a token in front of the text.
- Three validations (`validation.json`), all with folds by trial (`StratifiedGroupKFold`, 5 folds, groups = trial, seed 6893), training texts de-duplicated:
  - **A**: cross-validation on the five diseases;
  - **B**: transfer, trained on all five diseases, tested on the cancer rows whose text is not among the five-disease texts;
  - **C**: cross-validation on five diseases + cancer. Its out-of-fold confusion matrix corrects the registry estimate of the final model (trained on all 30,143 labelled rows).
- Test rows are reported twice: all test rows, and only rows whose text was not seen in the training fold. 12.6% of the test rows in C (13.2% in A) have a text that also occurs in the training fold; the unseen-text figures are the ones to read for the registry, where most texts are new.

### 2.3 Registry estimate and intervals

- `apply` streams all 7,464,625 criterion rows (every study type) through the final model and the five-disease-only model, and adds up the predicted labels overall, per distinct text, per polarity, per year of first posting and per broad MeSH condition group (from the trial's MeSH terms and ancestors; a trial can be in several groups; trials without a MeSH condition term form their own group).
- **Correction**: adjusted classify-and-count. The predicted shares are corrected with the confusion matrix of validation C on unseen texts (26,361 rows, 1,920 trials), by non-negative least squares with the shares summing to 1.
- **Interval**: 95% percentile interval from 1,000 cluster-bootstrap resamples of the validation trials (the confusion matrix is re-estimated each time). It covers the classifier's error only, not the converter's own error and not the shift between the training diseases and the rest of the registry.
- **Domain-shift check**: the same estimate from the five-disease-only model, corrected with its confusion matrix on the cancer sample (validation B, 2,692 unseen-text rows, 150 trials). This asks how far the estimate moves when the correction comes from a disease area the model did not see.

## 3. Validation results

![Classifier validation](../figures/exp4_classifier_validation.png)

Six-class results (`validation.json`):

| Validation | Test rows | Accuracy | Macro F1 | Majority-class baseline |
|---|---|---|---|---|
| A, five diseases, all test rows | 27,331 | 77.3% | 0.733 | 25.6% |
| A, five diseases, unseen texts | 23,730 | 74.2% | 0.692 | 25.3% |
| C, five diseases + cancer, all test rows | 30,143 | 77.1% | 0.727 | 25.4% |
| C, five diseases + cancer, unseen texts | 26,361 | 74.2% | 0.689 | 26.0% |
| B, five-disease model on cancer, all rows | 2,812 | 70.3% | 0.651 | 31.1% |
| B, five-disease model on cancer, unseen texts | 2,692 | 69.0% | 0.623 | 32.3% |

Rule versus not rule (summed probability of `rule_full` + `rule_partial`), unseen texts:

| Validation | Labelled rule share | Mean predicted probability | Predicted (argmax) share | Precision | Recall | AUROC | Calibration error (10 bins) |
|---|---|---|---|---|---|---|---|
| A, five diseases | 34.6% | 34.8% | 32.9% | 0.836 | 0.794 | 0.942 | 0.009 |
| C, five diseases + cancer | 33.1% | 33.2% | 31.1% | 0.838 | 0.789 | 0.943 | 0.007 |
| B, cancer transfer | 19.7% | 23.9% | 19.9% | 0.680 | 0.686 | 0.906 | 0.044 |

Recall per class, unseen texts:

| Class | C, five diseases + cancer | B, cancer transfer |
|---|---|---|
| Full rule | 0.830 | 0.717 |
| Partial rule | 0.485 | 0.476 |
| Text | 0.668 | 0.583 |
| Unobservable | 0.794 | 0.773 |
| Human | 0.848 | 0.836 |
| Not patient | 0.388 | 0.272 |

- Inside the training diseases the probabilities are well calibrated (predicted and observed shares agree within 5 points in every bin).
- **Cancer transfer**: on cancer criteria the five-disease model is over-confident in the middle of the probability range (for example, cancer rows predicted 0.5–0.6 are labelled rule only 28% of the time) and its mean probability overstates the rule share by 4.2 points. Partial rule and not-patient are the weakest classes everywhere.

## 4. Registry-wide estimate

![Registry rule share](../figures/exp4_registry_rule_share.png)

Final model, corrected with validation C (`estimates.json`, `final`):

| Scope | Rows | Raw predicted rule share | Corrected rule share (95%) | Corrected full-rule share (95%) |
|---|---|---|---|---|
| All rows | 7,464,625 | 26.4% | **25.7% (25.1–26.4%)** | 18.2% (17.7–18.6%) |
| Interventional trials | 6,382,697 | 26.3% | 25.5% (24.9–26.2%) | 17.5% (17.0–17.9%) |
| Inclusion rows | 3,096,554 | 26.5% | 25.3% (24.8–25.8%) | 25.3% (24.8–25.8%) |
| Exclusion rows | 4,312,094 | 26.4% | 27.2% (26.5–28.0%) | 12.8% (12.2–13.3%) |
| Distinct texts | 5,098,129 | 22.3% | 19.9% (19.2–20.5%) | 13.0% (12.5–13.5%) |

- The mean predicted rule probability over all rows is 28.5%; the corrected share is lower because the probabilities are not used directly (they overstate outside the training diseases, see section 3).
- Distinct texts have a lower share than rows: the texts that repeat across many trials (standard criteria) are more often rules.
- In the inclusion rows the correction puts the partial-rule share at 0 (the least-squares fit sits on the boundary), so their corrected full and total rule shares are equal; the split between full and partial inside a subset should not be over-read.
- For comparison, the converter itself labelled 36.1% of the five-disease rows and 21.4% of the cancer rows as rule; the registry estimate lies between the two.

**Domain-shift check** (five-disease-only model, corrected with its cancer error; `estimates.json`, `five`): all rows 29.4% (26.9–31.7%), full rule 22.1% (19.9–24.4%); interventional 29.1% (26.6–31.4%). The two estimates differ by 3.7 points and their intervals do not overlap. Taking both together, the plausible range for the registry-wide rule share is about 25% to 32%.

### 4.1 By year of first posting

Final model, corrected (rule share, with full-rule share):

| Year | Rows | Rule share (95%) | Full rule |
|---|---|---|---|
| 2005 | 146,238 | 28.0% (27.3–28.6%) | 21.5% |
| 2010 | 215,483 | 26.6% (25.9–27.2%) | 19.5% |
| 2015 | 298,126 | 25.8% (25.2–26.4%) | 18.4% |
| 2020 | 435,518 | 25.8% (25.1–26.4%) | 18.4% |
| 2024 | 510,992 | 25.0% (24.3–25.6%) | 16.9% |
| 2026 (partial) | 610,374 | 24.2% (23.6–24.8%) | 15.4% |

- From 2005 the rule share falls by about 4 points and the full-rule share by about 6 points; the domain-shift model shows the same slope (2005: 32.6%, 2026: 27.5%).
- Before 2005 there are few rows per year (5,179 to 83,850) and many trials in the old cancer format; those points are noisy (for example 30.5% in 2003). All years are in `estimates.json`.
- The fall is descriptive: newer criteria may be longer or more specific, and the mix of conditions changes over the years; neither is controlled for.

### 4.2 By condition group

| Group | Rows | Final model (95%) | Domain-shift check (95%) |
|---|---|---|---|
| Nutritional/metabolic | 601,863 | 37.7% (37.1–38.4%) | 41.4% (38.5–44.4%) |
| Cardiovascular | 776,449 | 29.8% (29.2–30.4%) | 33.3% (30.7–35.9%) |
| Infections | 584,739 | 29.2% (28.5–29.8%) | 32.4% (29.8–34.9%) |
| Mental disorders | 558,752 | 27.8% (27.2–28.5%) | 30.6% (28.1–33.1%) |
| Immune system | 706,747 | 26.5% (25.8–27.1%) | 30.0% (27.4–32.4%) |
| Urogenital | 707,783 | 26.1% (25.4–26.7%) | 30.3% (27.8–32.7%) |
| No MeSH condition term | 1,473,682 | 25.2% (24.6–25.9%) | 28.7% (26.2–31.0%) |
| Respiratory | 677,417 | 24.9% (24.2–25.5%) | 28.6% (26.1–30.8%) |
| Nervous system | 913,318 | 24.6% (24.0–25.3%) | 28.0% (25.5–30.3%) |
| Digestive system | 643,040 | 24.2% (23.5–24.9%) | 28.2% (25.7–30.5%) |
| Skin/connective tissue | 552,975 | 23.6% (22.9–24.2%) | 28.1% (25.6–30.4%) |
| Musculoskeletal | 321,801 | 23.1% (22.5–23.7%) | 25.9% (23.6–28.2%) |
| Neoplasms | 1,732,623 | 20.6% (19.9–21.3%) | 25.8% (23.3–28.1%) |

- The order of the groups is almost the same under both models; the levels differ by about 3 to 5 points.
- Nutritional/metabolic and cardiovascular contain two of the training diseases (type 2 diabetes, hypertension), which may partly explain their higher shares; the groups far from the training data have the least reliable estimates.

## 5. What was not measured or not verified

- **Labels are our converter's output, not ground truth.** The converter's own errors (an internal re-check of 60 sampled rules found 50 correct, 9 debatable, 1 wrong; see [09_full_conversion.md](09_full_conversion.md)) pass straight into the training labels and are not in any interval here.
- **The training diseases are not representative** of the registry: five chronic diseases plus 150 cancer trials. Most registry rows come from conditions with no labelled examples.
- **The 95% intervals exclude converter error and domain shift.** They come only from resampling the validation trials. The domain-shift check moves the estimate by 3.7 points, more than the interval's width.
- The correction assumes the classifier's confusion rates are the same in every subset (year, group, polarity) as in the pooled validation; this was not tested, and the subset estimates inherit that assumption.
- No model-labelled sample of registry criteria was drawn, so there is no direct check of the estimate on rows outside the training diseases (see section 6).
- Year and group trends are descriptive; country, phase, sponsor and condition mix are not controlled for.
- Only one classifier family was tried (TF-IDF + logistic regression); no tuning beyond the defaults in the script.

## 6. Paid validation sample: not run

The original plan labelled 30,000 registry criteria with a model. That was not done. The `cost` subcommand counts what a validation sample would cost; **not run; it would cost the amounts below**, under these assumptions (`cost_estimate.json`):

- Model and prices: Haiku 5.5 batch, prices fitted by least squares from 225,497 measured ledger rows (largest residual US$1e-8 per row).
- Tokens: uncached input of 11.0 tokens per item plus 0.360 per character, fitted on 3,065 conversion requests (R² 0.93); the cached prefix (instructions and data catalogue, needed to tell rule from unobservable) is the conversion's median prefix of 21,893 tokens; 20 items per request.
- Items drawn uniformly from the 5,098,129 distinct registry texts (mean length 126.7 characters, about 56.6 tokens per item).
- Output tokens per item are assumed, not measured: 12 (id and label) or 30 (with a short reason).

| Items | Requests | Cached prefix, 12 output tokens per item | No cache hits, 30 output tokens per item | 95% half-width of a share near 36% |
|---|---|---|---|---|
| 1,000 | 50 | US$0.013 | US$0.065 | ±3.0 points |
| 3,000 | 150 | US$0.036 | US$0.196 | ±1.7 points |
| 30,000 | 1,500 | US$0.352 | US$1.963 | ±0.5 points |

- The half-width is the sampling error of a simple random sample only; the model labels would still be model labels, not expert labels.
- Spending recorded in the ledgers so far: US$50.35 of the US$60 cap. Whether to run any of these options has not been decided.

## 7. Commands and files

```powershell
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_translatable.py train
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_translatable.py apply
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\exp4_translatable.py cost
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\exp4_translatable.py charts
.venv\Scripts\python.exe -m pytest tests\analysis
```

Files:
- `data/processed/stats/exp4/`: `validation.json` (training set, validations A, B, C), `estimates.json` (corrected shares with intervals for both models, overall, by polarity, year, group, distinct text), `registry_predictions.csv` (predicted-label counts and probability sums per subset), `apply_meta.json`, `cost_estimate.json`, `oof_A_five.parquet`, `oof_C_all.parquet`, `pred_B_cancer.parquet`, `models/`, `run_mem_*.json`, logs.
- `docs/figures/`: `exp4_classifier_validation`, `exp4_registry_rule_share` (`.png`; the script also writes `.svg` copies, which are not kept in the repository), `captions_exp4.txt`.
