# 17 Share of registry criteria our converter would turn into rules (Experiment 4)

Run on 2026-12-01 on the host (Python, scikit-learn, pyarrow batches, no Spark), under a 6 GB memory cap. No API calls and no spending. Owner: Zihan Deng. Section 7 adds the paid agreement checks of 2026-12-02: check 1 (US$0.003870) failed its pre-set gate; check 2 with a revised prompt (US$0.011133) passed it narrowly. The registry labelling of a random 8,200-row subsample then ran on the evening of 2026-12-02 (US$0.194679); sections 7.7 and 7.8 give its design and the analysis fixed before any registry label existed, section 7.9 the result.

## Conclusions

1. **Registry-wide estimate: 25.7% of all 7,464,625 criterion rows (95% interval 25.1–26.4%) are criteria our converter would turn into an executable rule** (full or partial); 18.2% (17.7–18.6%) would be full rules. Interventional trials only: 25.5% (24.9–26.2%). Counted over the 5,098,129 distinct texts instead of rows: 19.9% (19.2–20.5%).
2. **The interval is too narrow to be the whole uncertainty.** It covers only the classifier's error as measured in cross-validation. When the classifier trained on the five chronic diseases alone is corrected with its error on the cancer sample (a domain-shift check), the estimate is 29.4% (26.9–31.7%). We read the plausible range as **about 25% to 32%**, still conditional on our converter's labels.
3. **The classifier separates rule from non-rule well inside the training diseases** (trial-grouped cross-validation on texts not seen in training: AUROC 0.943, calibration error 0.007) but **less well on a disease area it was not trained on** (cancer: AUROC 0.906, mean predicted rule probability 23.9% against 19.7% labelled).
4. **By year**: the estimated share falls slowly, from 28.0% (2005) to 24.2% (2026, partial year); full rules from 21.5% to 15.4%. **By condition group**: highest in nutritional and metabolic diseases (37.7%), lowest in neoplasms (20.6%). These are descriptive and partly reflect how close each area is to the training diseases.
5. **The labels are our own converter's output, not ground truth**; every number here means "what our converter, with our data catalogue, would turn into a rule". The paid validation sample of the original plan (30,000 criteria labelled by a model) was not run in that form; section 6 gives its counted cost, and section 7.9 reports the smaller 8,200-row labelled subsample that was run instead.
6. **The first paid agreement check failed its gate, so the registry sample was not labelled with that prompt** (section 7). A cheap one-letter labelling prompt agreed with the converter on rule-versus-not for 77.3% of 400 check texts (95% 72.9–81.1%), below the 0.85 gate fixed in advance. In our own reading of 60 sampled disagreements (not an expert review), 47 were labeller errors and 6 converter errors; all 6 converter errors called a rule a non-rule. Under the assumptions in section 7.4, correcting for such converter errors would move the registry estimate from 25.7% to about 28% (roughly 26–32%); this is an estimate, not a measurement.
7. **A revised prompt passed the same gate, narrowly** (section 7.6): on a second, disjoint set of 400 check texts, prompt `exp4-label-v2` agreed with the converter on rule-versus-not for 85.25% (341 of 400; 340 needed; Wilson 95% 81.4–88.4%), so the interval includes values below the gate. The remaining disagreement now runs the other way: the labeller calls fewer rules than the converter (29.5% against 33.25%).
8. **Registry labelling (section 7.9): consistent with the classifier, but not sharper.** On a simple random sample of 8,200 registry rows, labelled with `exp4-label-v2` (US$0.194679), the labeller calls 24.77% of the rows rules (Wilson 95% 23.84–25.71%). Mapped onto the converter's scale with check 2's two rates, that is **25.8% (95% 20.8–31.2%)**: it contains the classifier's 25.7% and lies inside the 25–32% range, but its half-width (5.2 points) comes almost entirely from the 400 check texts, so by the wording fixed in advance **the labelled sample does not sharpen the estimate**. The five year groups show no clear trend; with intervals of about +/-2.5 points they can neither confirm nor rule out the classifier's slow decline.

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
- The only direct check of the estimate on rows outside the training diseases is the model-labelled registry subsample of section 7.9 (8,200 rows). It agrees with 25.7% but cannot narrow it: its corrected interval (about +/-5 points) is set by the 400 check texts. Its labels are a cheaper model's labels mapped onto the converter's scale with rates measured on training-disease texts, not expert labels, and check 2's disagreements were not read one by one.
- Year and group trends are descriptive; country, phase, sponsor and condition mix are not controlled for.
- Only one classifier family was tried (TF-IDF + logistic regression); no tuning beyond the defaults in the script.

## 6. Paid validation sample of 30,000 criteria: not run

The original plan labelled 30,000 registry criteria with a model. That was not done; a random 8,200-row subsample was labelled instead (section 7.9). The `cost` subcommand counts what a validation sample would cost; **not run; it would cost the amounts below**, under these assumptions (`cost_estimate.json`):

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
- Spending recorded in the ledgers when this section was written (2026-12-01): US$50.35 of the US$60 cap; after the agreement check of section 7 and the trial-update conversion of 2026-12-02 ([19_trial_updates.md](19_trial_updates.md), section 7), US$50.52. The 30,000-row registry sample was not labelled because check 1 of section 7 failed its gate; after check 2 (US$0.011133, ledger US$26.083440) a random 8,200-row subsample was labelled for US$0.194679 (judge ledger US$26.278119; sections 7.7–7.9). Experiment 4 labelling in total: US$0.209683. Total spend after that run: rule-conversion ledger US$24.45145 + judge ledger US$26.278119 = **US$50.73** of the US$60 cap, about US$9.27 left.

## 7. Paid agreement checks and registry labelling (2026-12-02): check 1 failed, check 2 passed narrowly, registry subsample labelled

Sections 7.1–7.4 describe check 1 (prompt `exp4-label-v1`); 7.5–7.6 the revised prompt and check 2; 7.7–7.8 the registry run and its analysis as designed before any registry label existed; 7.9 the result.

### 7.1 What was run

- **Design, fixed before the run**: before labelling a random registry sample with a cheap batch prompt, label 400 texts that already have converter labels and continue only if the binary agreement (`rule_full` or `rule_partial` versus the rest) is at least **0.85**.
- **Check set**: 400 distinct texts from the converter-labelled training texts, stratified by the converter's label in proportion to its shares (seed 6893): full rule 93, partial rule 40, text 86, unobservable 105, human 66, not patient 10 (`label/check_sample.csv`).
- **Labeller**: prompt `exp4-label-v1` (`src/ctm/analysis/label_prompt.py`), `claude-haiku-5-5`, thinking off, effort low, Batch API, 40 criteria per request, `max_tokens` 400, one letter per criterion.
- **Run**: 10 requests in one batch, all answered, 400 of 400 usable labels. Cost **US$0.003870** (judge ledger US$26.068436 to US$26.072307; one request wrote the prompt cache for US$0.001548, the other nine read it for US$0.000242–0.000303 each).

### 7.2 Result

`label/agreement.json` (from `exp4_label_sample.py check-report`):

| Measure | Value |
|---|---|
| Six-class accuracy | 0.58 |
| Six-class kappa | 0.481 |
| **Binary rule-versus-not agreement** | **0.7725 (Wilson 95% 0.7289–0.8109)** |
| Binary kappa | 0.5088 |
| Labeller says rule, given converter rule | 74.4% |
| Labeller says rule, given converter not rule | 21.4% |
| Rule share: converter / labeller | 33.25% / 39.0% |
| Gate (0.85) | **failed** (even the upper end of the interval is below 0.85) |

Confusion matrix (rows: converter, columns: labeller):

| Converter \ labeller | Full rule | Partial rule | Text | Unobservable | Human | Not patient |
|---|---|---|---|---|---|---|
| Full rule (93) | 61 | 13 | 15 | 3 | 1 | 0 |
| Partial rule (40) | 5 | 20 | 9 | 3 | 1 | 2 |
| Text (86) | 8 | 16 | 50 | 6 | 6 | 0 |
| Unobservable (105) | 17 | 12 | 28 | 36 | 8 | 4 |
| Human (66) | 1 | 2 | 2 | 2 | 58 | 1 |
| Not patient (10) | 1 | 0 | 0 | 0 | 2 | 7 |

- **Consequence**: the 30,000-row registry sample (`label/registry_sample.parquet`, already drawn) was **not labelled**, and will not be labelled with this prompt. The gate is not lowered after the fact. The runner now refuses `run --set registry` unless the check set of the same prompt version passed the gate.
- 91 of the 400 texts disagree on rule-versus-not: 57 where the converter says not rule and the labeller says rule, 34 the other way.

### 7.3 Why the two disagree

**What each one is told** (`src/ctm/convert/prompt_v2.py`, `src/ctm/analysis/label_prompt.py`, [09_full_conversion.md](09_full_conversion.md)):

| | Converter (labels of this document) | Labeller `exp4-label-v1` |
|---|---|---|
| Status definitions, expression language, conventions, 13 examples | `conv3-v1` instructions | the same text, word for word, plus a header mapping the six labels to letters |
| Data catalogue (which patient data fields exist) | `cat-v3`, rendered as in `rules/catalogue_v3.txt` | the same file (cached prefix 22,217 tokens) |
| Model | `claude-sonnet-5-5`, thinking off | `claude-haiku-5-5`, thinking off |
| Trial context | trial id, title and conditions before the trial's criteria | none: polarity and text only |
| Criteria per request | about 8 | 40 |
| What it writes | the full rule with catalogue ids, the missing concepts or the dependencies; about 95 output tokens per text | one letter; 161 output tokens per 40-item request (4 per item) |
| Checks after the answer | every catalogue id and name is validated; invalid answers are repaired once, then fall back to text | none |

- **No truncation and no parse repair**: all 10 answers ended with `end_turn` at 161 of 400 output tokens, and every request returned exactly 40 well-formed lines. None of the 400 check texts was a converter fallback.
- **No position effect**: binary agreement by position in the 40-item request was 78% (items 1–10), 73% (11–20), 77% (21–30), 81% (31–40); rank correlation of position with agreement 0.03 (p = 0.55).
- Agreement is lower for long texts (longest quarter, 136 characters or more: 69%, other quarters 77–82%) and for exclusions (73.4%, 237 texts) than for inclusions (83.0%, 159 texts).
- So the definitions and the catalogue were the same; what differed is that the converter has to look every concept up and write it down with an id that is then checked, while the labeller answered with a single letter and no lookup, from the text alone, with a smaller model.

**Our reading of the disagreements** (`label/check_reading.csv`, git-ignored). We drew 60 of the 91 disagreements and 30 of the 309 agreements at random (seed 6893) and decided for each which label follows the written definitions and catalogue. This is our own reading against the written definitions, not an expert review.

| Verdict (60 disagreements) | Count | Share (Wilson 95%) |
|---|---|---|
| Converter label follows the definitions (labeller error) | 47 | 78% (66–87%) |
| Labeller label follows the definitions (converter error) | 6 | 10% (5–20%) |
| Both defensible | 4 | 7% |
| Definitions unclear | 3 | 5% |

- All 6 converter errors are in one direction: the converter gave a non-rule status where the definitions give a (partial) rule, usually because one item of the criterion is in the catalogue. Of the 39 sampled disagreements where the converter said not rule, 6 are converter errors and 4 are ambiguous; of the 21 where the converter said rule, none is a converter error and 3 are ambiguous.
- 29 of the 30 sampled agreements follow the definitions; in one (urinary retention as part of a "clinically significant" obstruction) a partial rule would also be defensible.
- Recurring labeller errors: (1) a rule for concepts the catalogue does not have, which makes the large unobservable-to-rule cells (29 of 105 unobservable texts); 4 of the sampled cases are participation in another trial, which the instructions name as unobservable; (2) text or unobservable for plain catalogue concepts; (3) text where the multi-item instruction asks for a partial rule; (4) a rule for contraception requirements, which the conventions assign to human.
- Recurring converter errors: unobservable or text when one listed item is in the catalogue (a drug ingredient, a procedure) and the rest could be opaque parts.
- The three unclear cases share one pattern: items given as examples ("such as", "including") of a requirement that itself needs judgment. The instructions say both "never drop an item" (partial rule) and "if the main requirement itself is uncheckable, use the other status" (text or human).

Examples (criterion text, converter label, labeller label):

| Criterion (shortened where marked) | Converter | Labeller | Our reading |
|---|---|---|---|
| "Cirrhosis" | unobservable | full rule | converter: no liver disease in the catalogue |
| "Current participation in another asthma intervention trial" | unobservable | full rule | converter: named as unobservable in the instructions |
| "Type 2 diabetes (ADA criteria)" | full rule | unobservable | converter: a catalogue diagnosis |
| "With a Patient Health Questionnaire-9 (PHQ-9) score >= 10 at screening, or a ... (GAD-7) score >= 10 ..." | full rule | text | converter: both scores are catalogue labs |
| "Active tuberculosis, untreated latent tuberculosis, or known hepatitis B or hepatitis C infection" | partial rule | text | converter: hepatitis checkable, tuberculosis opaque |
| "Use of nicotine-containing products (e.g., patches, gum) within the past month." | unobservable | partial rule | labeller: nicotine is a catalogue drug |
| "Patients with implanted cardiac pacemakers or other cardiac devices." | unobservable | full rule | labeller: the pacemaker procedure is in the catalogue (partial rule) |
| "Severe infection or severe comorbidities, such as bleeding peptic ulcer, ileus, heart failure, renal failure, or poorly controlled diabetes" | partial rule | text | definitions unclear |

### 7.4 What this means for the published estimate (estimate, not a measurement)

The classifier reproduces the converter's labels, so 25.7% is on the converter's scale. The check does not show that the converter scale is 6 points too low (39.0% versus 33.25%): most of that gap is labeller error in our reading. It does show converter errors, and they point one way. A misclassification-adjusted share, under these **assumptions**: (a) the 60 read disagreements represent the 91 in each direction; (b) the 309 agreements hold no converter error (0 of 30 read; Wilson upper bound 11%); (c) the converter's error rates on these training-disease texts also hold for the registry; (d) the classifier tracks the converter as validated in section 3.

- Converter errors only: 6 of 39 sampled not-rule disagreements, scaled to the 57 such texts, is about 8.8 texts, i.e. 3.3% of the converter's 267 not-rule texts are rules by the definitions; none the other way. The check set's rule share by the definitions is then 35.4% instead of 33.25%, and the registry estimate becomes 0.257 + 0.743 x 0.033 = **about 28.1%**.
- Sampling uncertainty of the 6/39 (Wilson 7–30%): 26.9% to 30.4%.
- The 7 ambiguous cases: all counted as rule, 29.8%; all counted as not rule (including 3 of the converter's rule texts), 27.2%.
- Widest combination of the two: **about 25.9% to 32.0%**.
- If the agreements carried a 3% converter error in one direction (not measured), the estimate would move by about -0.8 to +2.2 points.

This adjustment is about the converter's own labelling error, which the intervals of section 4 do not contain; it is separate from the domain-shift check (29.4%) and the two are not added here.

### 7.5 Revised prompt and second check set (as planned before check 2)

This plan was written before check 2 was run; check 2 then ran as described here (section 7.6).

- **Revised prompt `exp4-label-v2`** (code ready in `src/ctm/analysis/label_prompt.py`, v1 kept unchanged and still reproducible): the same converter instructions and catalogue; the evidence is written before the letter (catalogue ids for a rule, the missing concept for unobservable, a few words otherwise); the converter's decision order and the multi-item rule restated for the six letters; each criterion carries its trial's title and conditions; 10 criteria per request; `max_tokens` 1000; six example answer lines built from the converter's own examples (none taken from the check set).
- **New check set `check2`**: 400 texts, same stratification, seed 20261202, none of the first 400 texts (`label/check2_sample.csv`, drawn, no cost), so the prompt written after reading the first set is not judged on the same items. **Same gate, 0.85, fixed now.** If it fails, we stop and report the measured agreement without a registry run.
- **Counted cost of `check2`** (from this morning's usage: Haiku batch US$0.05 input, US$0.25 output, US$0.005 cache read, US$0.0625 cache write per million tokens; prefix about 23,050 tokens; about 1,180 input tokens per 10-item request, at most 1,490): expected about **US$0.011** (one cache write, 39 reads, 30 output tokens per item); worst case about **US$0.071** (no cache hit, every request at 1,000 output tokens). The runner's step limit stays at a judge ledger total of US$28.068436.
- If `check2` passes, the registry sample (28,360 distinct items, 2,836 requests) would cost about US$0.75 expected and up to about US$5.0 in the worst case, above the US$2.00 step limit; its size or limit has to be decided after `check2`. (Decided in section 7.7: a random subsample, limit unchanged.)

### 7.6 Check 2 result (2026-12-02): gate passed, narrowly

- **Run**: prompt `exp4-label-v2`, set `check2` (400 texts, seed 20261202, none of the check 1 texts; same stratification as check 1), `claude-haiku-5-5`, thinking off, effort low, Batch API, 10 criteria per request, `max_tokens` 1000. 40 requests in one batch, all 40 answered, 400 of 400 usable labels.
- **Cost US$0.011133** (judge ledger US$26.072307 to US$26.083440): US$0.000278 per request on average (ledger rows between US$0.000221 and US$0.001574). The counted expectation before the run was about US$0.011 (section 7.5).
- `label/agreement_check2_v2.json` (from `exp4_label_sample.py check-report --set check2 --prompt-version v2`, re-run after the batch from the stored answers):

| Measure | Check 1 (`exp4-label-v1`) | Check 2 (`exp4-label-v2`) |
|---|---|---|
| Six-class accuracy | 0.58 | 0.6925 |
| Six-class kappa | 0.481 | 0.6134 |
| **Binary rule-versus-not agreement** | 0.7725 (Wilson 95% 0.7289–0.8109) | **0.8525 (Wilson 95% 0.8144–0.8839)** |
| Binary kappa | 0.5088 | 0.658 |
| Labeller says rule, given converter rule | 74.4% | 72.18% (96 of 133) |
| Labeller says rule, given converter not rule | 21.4% | 8.24% (22 of 267) |
| Rule share: converter / labeller | 33.25% / 39.0% | 33.25% / 29.5% |
| Gate (0.85) | failed | **passed narrowly**: 341 of 400 agree, 340 needed; the interval includes values below the gate |

Check 2 confusion matrix (rows: converter, columns: labeller):

| Converter \ labeller | Full rule | Partial rule | Text | Unobservable | Human | Not patient |
|---|---|---|---|---|---|---|
| Full rule (93) | 68 | 6 | 12 | 5 | 2 | 0 |
| Partial rule (40) | 2 | 20 | 12 | 3 | 3 | 0 |
| Text (86) | 2 | 9 | 50 | 18 | 6 | 1 |
| Unobservable (105) | 0 | 8 | 13 | 75 | 8 | 1 |
| Human (66) | 0 | 2 | 1 | 4 | 59 | 0 |
| Not patient (10) | 1 | 0 | 2 | 1 | 1 | 5 |

- **What changed from v1 to v2** is listed in section 7.5 (evidence before the letter, the converter's decision order restated, trial title and conditions with every criterion, 10 instead of 40 criteria per request, six example answer lines); the converter instructions and the catalogue are the same text. We did not separate the effect of each change.
- **Direction of the remaining disagreement**: 59 of the 400 texts disagree on rule-versus-not. 37 are converter rules the labeller does not call a rule (most often text: 24 of them), 22 are converter non-rules the labeller calls a rule. In check 1 the labeller over-called rules (39.0% against 33.25%); with v2 it under-calls them (29.5%). The large unobservable-to-rule cell of check 1 (29 of 105) is down to 8 of 105.
- **Evidence written by the labeller** (descriptive; labels are used as given): of 118 rule answers, 89 cite at least one catalogue id that exists, 0 cite an id that does not exist, 29 cite no id.
- We have not read the check 2 disagreements one by one as we did for check 1 (section 7.3).
- Under the pre-set rule, the runner now accepts `run --set registry*` with `exp4-label-v2` and still refuses it with `exp4-label-v1`.

### 7.7 Registry labelling: design and counted cost (written before the run)

This section was written before the paid run and is kept as written; the run and its result are in section 7.9.

**Why a subsample.** The runner refuses any `--max-usd` above a judge ledger total of US$28.068436 (unchanged); with the ledger at US$26.083440 after check 2, the room is US$1.984996. The spend guard admits requests at US$0.0024 each (the v2 admission estimate US$0.0016 times the guard's 1.5 safety factor). The full registry sample (28,360 distinct items, 2,836 requests) needs US$6.8064 at that rate. In `registry_sample.parquet` the rows are stored in file order of the criteria table (sorted by row position), and the runner sends requests in that order, admitting at each batch only as many as fit; if the room ran out, the requests left unsent would be the tail of the file, which is not a random part of the sample. Whether the tail would be reached depends on the realised cost and cannot be guaranteed in advance. We therefore label a random subsample that is admitted as a whole.

**Draw** (`exp4_label_sample.py sample-registry-sub --rows 8200`, no cost; `label/registry_sub.parquet`, `label/registry_sub_meta.json`):
- The 8,200 rows of the 30,000-row registry sample with the smallest seeded hash key of their row position (seed 6893, name `registry_sub`). The registry sample is a uniform random sample of all 7,464,625 criterion rows, so the subsample is one too. The key order makes it nested: a later, larger `--rows` keeps these rows and adds more; every complete request of 10 items stays the same (only the last, partial request changes), so an extension pays only for new items and that last request.
- 8,200 rows from 8,125 trials; 7,950 distinct (text, polarity) items; 795 requests of 10 items. Items are ordered by their first row in key order, so the request order is random too.
- Every item carries its trial's title and conditions: 0 items without a trial row, 0 with an empty title, 0 with empty conditions.
- 6,958 rows are from interventional trials. Rows by year of first posting: 1999–2009: 1,161; 2010–2014: 1,338; 2015–2019: 1,884; 2020–2022: 1,486; 2023–2026: 2,331.

**Counted cost** (from the 795 requests as built, before any call):

| Amount | US$ |
|---|---|
| Admission total, 795 x US$0.0024 (what the guard reserves) | 1.908 |
| Room under the unchanged limit | 1.984996 (margin 0.077, i.e. 32 requests) |
| Expected cost, 795 x US$0.000278 (the measured mean of check 2's 40 requests; an estimate) | about 0.221 |
| `max_tokens` worst case (the guard's bound: prefix written to cache and 1,000 output tokens in every request) | 1.074 |

**Safeguards in the runner** (`run --set registry_sub --prompt-version v2`):
- the `--max-usd` limit is refused above US$28.068436, as before;
- refused unless the check set of the same prompt version passed the gate (accepts `exp4-label-v2`, refuses `exp4-label-v1`);
- new: refused unless **every** pending request (not yet answered in a batch file of this set) fits inside the limit at the admission estimate; a run that would leave a tail unsent is not started. The full 2,836-request sample is refused by this check.
- **Dry run** (`--dry-run`: fake Batch API, a temporary copy of the ledger so admission sees the real total, a temporary batch folder): 795 requests built from 7,950 items, all 795 admitted and sent in one batch with `--batch-requests 1000`, 0 not sent; the judge ledger (checked by SHA-256) and the set's batch folder unchanged.

**If something fails.** An errored or unparseable request is recorded in the batch file; running the same command again sends only the requests without an answer (at most two sends per request) and nothing else, and pays nothing for answered ones. A batch that has not ended after `--max-wait-h` is collected by running the same command again, without a second submit. Items whose line is missing from an otherwise parsed answer stay without a label. Such rows are handled as fixed in section 7.8.

### 7.8 Planned analysis, fixed before the registry labels were produced

Written down on 2026-12-02 after check 2 and before any registry request was sent: in code (`exp4_label_sample.py`, `corrected_share`, `planned_analysis`, `statement`) and in `label/analysis_plan_registry_sub_v2.json` (git-ignored, written by `plan --prompt-version v2`, timestamp 2026-12-02T22:21:47). `analyze --set registry_sub --prompt-version v2` refuses to run without that file and records whether it predates the first batch of the set. `plan` refuses to write once registry labels exist, and refuses if check 2 on disk does not give 96/133 and 22/267.

- **Unit**: a criterion row of the subsample; a row takes the label of its (text, polarity) item. "Rule" = `rule_full` or `rule_partial`.
- **Raw share**: share of rows the labeller calls rule, Wilson 95% interval. Also by year group (the five groups above, each with at least 1,161 rows; groups under 300 rows would not be reported).
- **Corrected share** on the converter's scale, from check 2's two rates: p = (q - fpr) / (sens - fpr), with q the raw share, sens = 96/133 (labeller rule given converter rule) and fpr = 22/267 (labeller rule given converter not rule), truncated to [0, 1].
- **Interval**: parametric bootstrap, 10,000 draws, seed 6893: q, sens and fpr redrawn as independent binomial proportions (n rows, 133 and 267 texts) from their observed values; 2.5 and 97.5 percentiles of the truncated estimates; draws with sens <= fpr would be counted and left out. The same correction is applied in every year group.
- **Missing labels**: complete case; the number of rows without a usable label is reported, with bounds that count all of them as rule and all as not rule.
- **Comparison reported**: the corrected share and its interval against the classifier's 25.7% (section 4) and its plausible range of 25–32%.
- **Fixed wording for the outcomes**: if the corrected interval is wider than +/-5 points, we will say that **the labelled sample does not sharpen the estimate** (and whether it is consistent with 25.7%); otherwise "consistent with the classifier's estimate" if it contains 25.7%, "does not contain 25.7% but overlaps the 25–32% range", or "the two estimates disagree" if it lies outside the range.
- **Assumptions**: (a) the two check 2 rates, measured on 400 training-disease texts, also hold for registry texts; (b) the target is the converter's scale, which by our own reading in section 7.4 is itself about 2–3 points low; this correction does not remove that; (c) the labeller's errors do not depend on the year group.
- **Expected width (design-stage estimate, not a result)**: if the labeller's share were 24.67%, the value that maps exactly onto 25.7%, the corrected 95% interval would be about 20.6–31.1% (+/-5.3 points) with 8,000 rows and about 20.9–30.9% (+/-5.0 points) even with 100,000 rows. The width comes almost entirely from the 400 check texts, not from the registry sample, so the fixed wording above will probably apply: the corrected registry share is unlikely to be sharper than the classifier's range. The raw share of 8,200 rows has a sampling half-width of about +/-1 point; by year group about +/-1.8 to 2.6 points (estimates at a share near 27%).

### 7.9 Registry labelling result (2026-12-02)

**Run** (`run --set registry_sub --prompt-version v2 --max-usd 28.068436 --batch-requests 1000`; `label/run_registry_sub_v2.log`, `label/verify.json`):
- 7,950 items in 795 requests of 10, one batch, submitted 22:25:44 and collected 22:32:50; 795 of 795 answered, 0 failed, 0 repaired, 0 requests left unsent. 7,943 of the 7,950 items have a usable label.
- **Cost US$0.194679** (judge ledger US$26.083440 to US$26.278119), US$0.000245 per request; one request wrote the prompt cache, the other 794 read it. The counted expectation before the run was about US$0.221 (section 7.7). `verify`: 0 duplicate paid rows; Experiment 4 labelling in total US$0.209683 (check 1 US$0.003870, check 2 US$0.011133, registry subsample US$0.194679).
- **Order**: the analysis plan file was written at 22:21:47 and the first registry batch at 22:25:37, so the plan predates every registry label (`plan_before_first_batch: true` in the analysis output).

**Result** (`analyze --set registry_sub --prompt-version v2`; `label/direct_estimate_registry_sub_v2.json`), exactly the analysis of section 7.8:

| Measure | Value |
|---|---|
| Rows in the subsample / with a usable label / without | 8,200 / 8,193 / 7 |
| Rows the labeller calls rule | 2,029 |
| **Raw labeller rule share** | **24.77% (Wilson 95% 23.84–25.71%)** |
| Rates used for the correction (check 2) | sens 96/133, fpr 22/267 |
| **Corrected share on the converter's scale** | **25.84% (95% 20.81–31.18%), half-width 5.19 points** (10,000 draws, 0 without an estimate) |
| Missing labels all counted as not rule / all as rule | 25.81% (20.76–31.14%) / 25.95% (20.87–31.40%) |
| Contains the classifier's 25.7% / overlaps the 25–32% range | yes / yes |

**Fixed statement** (produced by the code of section 7.8, not written after the result): "corrected rule share 25.8% (95% 20.8-31.2%), against the classifier's 25.7% and its plausible range 25-32%: the interval is wider than +/-5 points, so the labelled sample does not sharpen the estimate; it is consistent with the classifier's estimate."

By year group of first posting (rows with a usable label; the classifier column is our row-weighted mean of the corrected per-year shares in `estimates.json`, computed after the run for this comparison and not part of the fixed plan):

| Year group | Rows | Raw labeller share (Wilson 95%) | Corrected (95%) | Classifier, corrected |
|---|---|---|---|---|
| 1999–2009 | 1,160 | 25.17% (22.76–27.75%) | 26.5% (20.3–33.0%) | 27.6% |
| 2010–2014 | 1,337 | 25.65% (23.39–28.06%) | 27.2% (21.1–33.5%) | 26.8% |
| 2015–2019 | 1,883 | 23.47% (21.61–25.44%) | 23.8% (18.0–29.8%) | 25.3% |
| 2020–2022 | 1,485 | 24.31% (22.20–26.56%) | 25.1% (19.1–31.2%) | 25.2% |
| 2023–2026 | 2,328 | 25.39% (23.66–27.19%) | 26.8% (21.2–32.8%) | 24.8% |

**What the run shows.**
- An independent labeller, on a simple random sample of registry rows outside the training diseases, calls about 24.8% of them rules (+/-1 point). Mapped onto the converter's scale this gives a point estimate of 25.8%, within 0.2 points of the classifier's 25.7%. Nothing in the run contradicts the classifier's estimate.
- The measured half-width (5.19 points) is close to the design-stage estimate of section 7.8 (about 5.3 points at 8,000 rows).

**What it does not show.**
- It does not narrow the estimate. The corrected interval (20.8–31.2%) is about eight times wider than the classifier's own interval and wider than the whole 25–32% range; nearly all of that width comes from the two rates measured on the 400 check texts, not from the 8,200 registry rows (the raw share alone is +/-1 point). As computed in section 7.8 before the run, a larger registry sample would not help either (about +/-5.0 points even with 100,000 rows); only a larger or better check set would.
- **Year groups: the labelled sample cannot resolve the trend.** The classifier's corrected share falls from 27.6% (1999–2009) to 24.8% (2023–2026) by group (28.0% in 2005 to 24.2% in 2026 by single year, section 4.1). The labelled raw shares show no such fall: 25.17% and 25.39% in the first and last group, a difference of +0.2 points (95% about -2.8 to +3.3 points). But a fall of 2.8 points on the converter's scale corresponds to only about 1.8 points in the labeller's raw share (2.8 times sens - fpr = 0.64), well inside that interval, and the differences between groups (23.5% to 25.7%) are all within the +/-2 to 2.5 points of each group's interval. So the groups neither confirm nor contradict the decline; we do not read the dip in 2015–2019 as a finding. The corrected group intervals (+/-5.8 to 6.4 points) are wider still.

**Limits.**
- The labeller agrees with the converter on rule-versus-not for 85.25% of the check 2 texts (just over the gate; Wilson interval down to 81.4%) and under-calls rules (29.5% against 33.25% on those texts). The correction maps this onto the converter's scale only if its two rates carry over.
- Those rates come from 400 training-disease texts and are assumed, not shown, to hold for registry texts and for every year group; check 2's 59 disagreements were not read one by one as check 1's were (section 7.3).
- The target is the converter's scale, which by our own reading in section 7.4 is itself about 2–3 points low; the adjusted figure of about 28% stays an estimate under the assumptions stated there, and this run does not test it.
- Rows that share a (text, polarity) item share one label (8,200 rows, 7,950 items); the Wilson interval treats rows as independent, which makes little difference here.
- No expert review of any of these labels.

## 8. Commands and files

```powershell
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_translatable.py train
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_translatable.py apply
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\exp4_translatable.py cost
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\exp4_translatable.py charts
.venv\Scripts\python.exe -m pytest tests\analysis

# agreement check (section 7; run 2026-12-02, paid US$0.003870)
.venv\Scripts\python.exe scripts\exp4_label_sample.py sample-check
.venv\Scripts\python.exe scripts\exp4_label_sample.py run --set check --max-usd 28.068436
.venv\Scripts\python.exe scripts\exp4_label_sample.py check-report

# second check set with exp4-label-v2 (section 7.6; run 2026-12-02, paid US$0.011133)
.venv\Scripts\python.exe scripts\exp4_label_sample.py sample-check2
.venv\Scripts\python.exe scripts\exp4_label_sample.py run --set check2 --prompt-version v2 --max-usd 28.068436
.venv\Scripts\python.exe scripts\exp4_label_sample.py check-report --set check2 --prompt-version v2

# registry subsample and fixed analysis plan (sections 7.7-7.8; no cost, done 2026-12-02)
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_label_sample.py sample-registry-sub --rows 8200
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_label_sample.py plan --prompt-version v2
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_label_sample.py run --set registry_sub --prompt-version v2 --max-usd 28.068436 --batch-requests 1000 --dry-run

# paid registry labelling (section 7.9; run 2026-12-02, paid US$0.194679), then the fixed analysis and the spend accounting (no cost)
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_label_sample.py run --set registry_sub --prompt-version v2 --max-usd 28.068436 --batch-requests 1000
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_label_sample.py analyze --set registry_sub --prompt-version v2
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_label_sample.py verify
```

Files:
- `data/processed/stats/exp4/`: `validation.json` (training set, validations A, B, C), `estimates.json` (corrected shares with intervals for both models, overall, by polarity, year, group, distinct text), `registry_predictions.csv` (predicted-label counts and probability sums per subset), `apply_meta.json`, `cost_estimate.json`, `oof_A_five.parquet`, `oof_C_all.parquet`, `pred_B_cancer.parquet`, `models/`, `run_mem_*.json`, logs.
- `data/processed/stats/exp4/label/` (git-ignored): `check_sample.csv`, `batches/check/` (batch file with the raw answers), `labels_check.csv`, `agreement.json`, `check_merged.csv`, `run_check.log`, `check_reading.csv` (our reading of 60 disagreements and 30 agreements), `check2_sample.csv`, `batches/check2_v2/`, `labels_check2_v2.csv`, `agreement_check2_v2.json`, `merged_check2_v2.csv`, `run_check2_v2.log`, `registry_sample.parquet` (drawn, not labelled), `registry_sub.parquet` and `registry_sub_meta.json` (the 8,200-row subsample with each item's trial line), `analysis_plan_registry_sub_v2.json` (the fixed plan of section 7.8), `batches/registry_sub_v2/` (batch file with the raw answers), `labels_registry_sub_v2.csv`, `run_registry_sub_v2.log`, `direct_estimate_registry_sub_v2.json` (the result of section 7.9), `verify.json` (spend accounting).
- `docs/figures/`: `exp4_classifier_validation`, `exp4_registry_rule_share` (`.png`; the script also writes `.svg` copies, which are not kept in the repository), `captions_exp4.txt`.
