# 09 Full conversion (scope A): results

Date: 2026-11-24. Model `claude-sonnet-5-5` (thinking off, effort low), Batch API + 1-hour prompt cache.
Prompt `conv3-v1`, catalogue `cat-v3`, rule format v1.1. Output directory `data/processed/rules/full_a/`.

## Conclusions first

1. **All of scope A was converted, with nothing missing, and every item passed the validator.** Five diseases, 1,795 trials / 27,331 criteria / 24,433 distinct texts,
   exactly matching the numbers at selection time; plus a small cancer sample of 150 trials / 2,812 criteria / 2,716 distinct texts. In total 27,070 distinct texts were sent to the model.
2. **About four in ten can be written as rules, and three in ten of those are "partial rules".** Five diseases, counted by row: full rule 25.6%, partial rule 10.5%,
   text 19.8%, unobservable 24.8%, needs human 16.6%, not a requirement on the patient 2.7%. The cancer sample is clearly worse (full rules only 13.9%).
3. **Cost US$20.51** (cap 26), about US$0.00072 per distinct text (batch part), cache hit rate about 97%.
4. **An internal re-check of 60 newly sampled rules: 50 correct, 9 debatable, 1 wrong** (it silently dropped an "or" branch).
   This is an internal reading, not the judgment of a clinical expert.
5. **Surprises:**
   - The "at most N times" wording barely exists in the whole scope (only 5 texts), and the model never once used `not(min_count N+1)`; all 5 fell to
     text / partial rule because "acute exacerbation" itself is not recorded. The fix is correct, but it has almost no effect on this data.
   - "Currently hospitalized" is also rare (3 texts); all fell to unobservable as designed, with the missing concept written as `current inpatient status`.
   - **215 rules have thresholds outside the value range that Synthea patients ever show** (for example potassium ≥5.5, while our patients' potassium is only between 3.7–5.2);
     these atoms can never be true in the replay. This is not a conversion error; it is a limitation of the synthetic data.
   - Two pipeline bugs were found and fixed during the run (see "Issues found during the run"); one of them made 761 texts be paid for a second time, about US$0.55.

## Counts

| | Trials | Criteria (rows) | Distinct texts |
|---|---:|---:|---:|
| Type 2 diabetes | 604 | 9,539 | 8,562 |
| Hypertension | 379 | 5,149 | 4,742 |
| Chronic kidney disease | 385 | 6,154 | 5,751 |
| Asthma | 236 | 3,583 | 3,258 |
| COPD | 303 | 4,469 | 4,125 |
| **Five diseases total (deduplicated)** | **1,795** | **27,331** | **24,433** |
| Cancer sample (breast/colorectal/lung 50 each, fixed seed) | 150 | 2,812 | 2,716 (of which 2,637 are not in the five diseases) |

A trial can belong to several diseases at once, so the per-disease sum is larger than the total.

## Status distribution

### Five diseases (by row, 27,331 criteria)

| | Full rule | Partial rule | Text | Unobservable | Needs human | Not patient |
|---|---:|---:|---:|---:|---:|---:|
| All | 25.6% | 10.5% | 19.8% | 24.8% | 16.6% | 2.7% |
| Inclusion (10,065) | 34.7% | 3.9% | 15.9% | 18.2% | 23.4% | 4.0% |
| Exclusion (16,984) | 20.2% | 14.4% | 22.2% | 28.8% | 12.6% | 1.8% |
| Type 2 diabetes | 29.0% | 10.8% | 17.8% | 24.4% | 15.7% | 2.3% |
| Hypertension | 28.1% | 10.9% | 17.7% | 23.2% | 17.3% | 2.8% |
| Chronic kidney disease | 26.4% | 10.7% | 18.0% | 25.4% | 16.7% | 2.8% |
| Asthma | 19.2% | 10.1% | 25.0% | 24.4% | 17.3% | 4.0% |
| COPD | 20.4% | 9.7% | 24.4% | 26.0% | 16.9% | 2.5% |

(Another 282 criteria have unknown polarity and are omitted. Shares counted by distinct text are almost the same as by row: full 24.5%, partial 10.4%.)

Asthma and COPD have fewer rules and more text because lung function (FEV1 % predicted), symptom scores (ACT, CAT, mMRC) and "acute exacerbation" are all absent from the data.

Of the 1,795 trials, 1,738 have at least one rule. Of the 9,863 rule rows, 1,406 look only at age/sex/race.

### Cancer sample (by row, 2,812 criteria)

| | Full rule | Partial rule | Text | Unobservable | Needs human | Not patient |
|---|---:|---:|---:|---:|---:|---:|
| All | 13.9% | 7.4% | 26.2% | 31.1% | 18.2% | 3.1% |
| Breast cancer | 17.2% | 8.1% | 25.2% | 27.2% | 18.1% | 4.3% |
| Colorectal cancer | 13.8% | 6.1% | 26.2% | 30.7% | 18.8% | 4.3% |
| Lung cancer | 11.0% | 7.9% | 27.4% | 34.3% | 16.0% | 3.4% |

Cancer criteria rely heavily on stage, ECOG, imaging, number of prior lines of therapy, and lab thresholds relative to ULN, none of which we have.

## Validator and repair

- Valid on the first try: 26,398 / 27,070 (97.5%). 672 needed repair and 654 were repaired; 18 were still invalid after repair and fell back to `text` with dependency `*`.
- Most common errors in the first round: an id missing from the answer (245), `text_depends_on` written with a catalogue id instead of a key (about 450), missing `concept`/`codes` (about 90),
  the whole item only opaque (45).
- Final warnings (by distinct text): `[text_family]` 266, `[text_star]` 18 (exactly the 18 fallbacks), `[shifted_bound]` 3.
  The 4999.99 case from pilot_v2 has essentially disappeared under the new prompt.

## Dependencies of text criteria

5,815 text criteria. Only 18 depend on `*` (re-judge on any event), all of them failed fallbacks. Number of dependency keys: 1–5 for 1,048, 6–20 for 1,859,
21–100 for 2,100, more than 100 for 790. Those with more than 100 are mostly of the "any serious illness" kind, expanded through family prefixes; `[text_family]` warnings: 266.

## Opaque parts inside partial rules

- 2,725 partial rules (30.1% of rules). 4,237 opaque fragments: missing data 2,927, needs reading text 622, needs human judgment 688.
- **Opaque under `not`**: 55 fragments in 52 rules (inclusion 45, exclusion 6, unknown 1). Such rules (typically an inclusion criterion
  "no A, B or other serious illness") can never be judged "met"; they can only be "not met" or "unknown".
- Most common opaque concepts: lactation (about 400 across all wordings), planned pregnancy (about 120), transient ischemic attack 45, type 1 diabetes about 50, bronchiectasis 26,
  interstitial lung disease 24, unstable angina 19, SGLT2 inhibitors 16, pulmonary hypertension 14, tuberculosis about 24.

## Main reasons for non-conversion (the 18,018 distinct texts that are not rules)

Roughly split by keywords in "reason + original text", taking the first matching category (rough; only the order of magnitude matters):

| Category | Count |
|---|---:|
| Investigator judgment | 3,194 |
| Consent / willingness / compliance | 2,829 |
| Diagnosis not in our data | 2,373 |
| Participation in other trials / study procedures | 1,113 |
| Imaging, lung function, ECG and other tests | 810 |
| Pregnancy / lactation / contraception | 581 |
| Lifestyle, language, residence, devices | 572 |
| Drug dose / regimen details | 560 |
| Allergy | 554 |
| Scales / scores | 548 |
| Current state (acute, unstable, hospitalized) | 433 |
| Thresholds relative to ULN/LLN | 299 |
| Other | 4,152 |

Top missing concepts listed by the model: participation in other clinical trials (about 320, several wordings combined), type 1 diabetes 113, FEV1 % predicted 104 (plus 13 for post-bronchodilator),
ECOG 76, SGLT2 inhibitors 44, family history 40, diabetic ketoacidosis 36, pancreatitis 34, medullary thyroid carcinoma 30, MEN2 27, bariatric surgery 26.
Type 1 diabetes, SGLT2 inhibitors, pancreatitis and MTC/MEN2 are standard exclusions in diabetes trials, and Synthea patients have no matching records.

## Effect of this round's fixes

- **"At most N times"**: the prompt got an example, the format document got example 12b, and unit tests cover the three-valued result when the count is unknown. In the full run, of the
  141 texts matching count-type wording, only 5 truly mean "at most / no more than"; 4 fell to text, 1 to partial rule; `not(min_count)` was used 0 times.
- **"Currently hospitalized"**: 3 texts, all unobservable, `missing_concepts = ["current inpatient status"]`; another 18 opaque fragments are of the
  "hospitalized for some disease in the past year" kind (these could have been written as inpatient-encounter atoms, but the model treated the cause restriction as missing data).
- **Catalogue percentile ranges renamed**: lab entries now say "seen in our data a-b", and the catalogue header explains this is not a reference range.
  Thresholds relative to ULN now fall to text or opaque ("thresholds relative to ULN without numbers" is the top text reason).
- **`[shifted_bound]` warning**: only 3 in the full run.
- **Counting opaque under `not` separately in the statistics**: see above.

## Overlap with pilot_v2

1,393 texts were converted both times; 1,205 (86.5%) got the same status. Main changes: text→rule 39, text→unobservable 30, rule→text 29,
unobservable→text 15, rule→unobservable 14. No systematic direction of getting worse.

## Re-check of 60 rules (internal reading, not expert judgment)

60 rules sampled at random from all rules with a fixed seed, excluding the 300 read in the check round.

- Correct: 50. Many are direct translations such as age ranges, BMI, eGFR, pregnancy, myocardial infarction within 6 months, chemotherapy/radiotherapy within 180 days.
- Debatable: 9.
  - A time window with no basis in the original text ("breast-conserving surgery or radical surgery" got a 365-day lookback added);
  - A threshold not in the original text ("cognitive impairment" got MMSE ≤23 added);
  - "End-stage renal disease requiring dialysis" written as "ESRD or dialysis within 90 days" (the original says "and");
  - "COPD acute exacerbation" approximated by "hospitalization within 30 days";
  - "Over 18 and under 70 years" written as 19–69 (whole-year boundaries);
  - Smoking matches only "smokes every day", so occasional smoking is missed;
  - In a long item only LVEF was taken; the pregnancy test and contraception parts were described as "handled separately" but were in fact not handled;
  - An exclusion criterion whose original text is "no diagnosis of type 2 diabetes" (the source's polarity is itself doubtful) was written literally as `not`;
  - It is ambiguous which diseases "within 3 months" modifies.
- Wrong: 1. "Pacemaker or defibrillator" was written with only the pacemaker; the defibrillator got neither an atom nor an opaque and was simply dropped, so the rule is narrower than the original text.

Error types: silently dropping an "or" branch (1), adding a time window or threshold on its own (2), and/or confusion (1), approximation too coarse (2), boundary rounding (1).

## Rules that will never fire (a limitation of the Synthea data)

The 1,010 codes used in rules all come from the catalogue, so each code appears in at least one patient. The problem is in the values:

- **256 lab atoms in 215 rules have thresholds in ranges our patients never show** (per `full_a/lab_value_ranges.json`, i.e. each lab's actual min/max value across all patients).
  Most common: potassium ≥5.5 or ≤3.5 (patients only at 3.7–5.2), HbA1c ≥10.5/11/12 (max 10.4), systolic blood pressure ≥200 (max 182),
  sodium ≤135/130 (min 136), PaCO2 ≥50 (35–45), albumin ≤3 (min 3.4), platelets ≤50/60 (min 99), glucose ≥300 (max 200),
  allergen IgE ≥0.35 (max 0.3). These atoms can only ever be "not met" in the replay (or always met under `not`).
- Atoms that depend on very few patients (<5 patients): procedures 52, diagnoses 45, medications 36, encounters 2. Commonly used but with few patients: cystic fibrosis (9 patients, referenced by 100-plus rules),
  biologics/JAK (2 patients, about 57 rules), lupus erythematosus (3 patients), pacemaker procedure (4 patients).

## Cost

| Item | Count | US$ |
|---|---:|---:|
| Check round batch (300 texts) | 31 requests | 0.287 |
| Check round repair | 2 | 0.201 |
| Five diseases batch | 3,065 requests | 16.622 |
| Five diseases repair (normal calls) | 69 | 1.486 |
| Cancer batch | 323 requests | 1.747 |
| Cancer repair | 7 | 0.164 |
| **Total** | | **20.507** |

- Per distinct text (batch) US$0.000725; on average 8 texts per request. On average per text: 76 input tokens, 2,739 cache-read tokens, 95 output tokens.
- Cache hits: cache-read tokens are about 97% of all input tokens.
- Batch wall-clock time: check round about 2 minutes; five diseases 21:47–22:34 (47 minutes, 18 batches, including the final repair round); cancer 22:34–22:46 (12 minutes, including a resume after one crash).
  Batch size is limited by the cost guard (each request reserves the worst case of US$0.061), so at the start only about 400 requests could run at once, and later fewer and fewer.
- Waste: 761 texts were sent one extra time, about US$0.55 (see below). The ledger purpose name of the check round was mistakenly recorded as `convert2:check`; the amount is correct.

## Issues found during the run

1. **Items waiting for repair were submitted again.** The pipeline holds "needs repair" items until the end for one repair pass, but these items were neither in the output file nor in an in-flight batch,
   so the main loop treated them as new work and sent them again. In total 761 were paid for one extra time, about US$0.55. Fixed: items waiting for repair and failed items also count as "taken" and are no longer submitted.
2. **One crash**: the model wrote an id of the wrong kind for an encounter atom, and when building the error hint `_example_id` did not recognise `enc`: KeyError. Fixed (`E1`).
   On resume: the ledger deduplicates by custom_id, so results already recorded are not recorded again; the pending-repair queue lost in the crash is now re-read from the results of batches already collected (reading results is free), so nothing is paid again.

## How to re-run

```
python jobs/05_convert_criteria.py --v3 select-a                       # selection; writes the work list under full_a/
python jobs/05_convert_criteria.py --v3 convert --set check --mode pipelined --max-usd <ledger cap> --ttl 1h --max-tokens 3000
python jobs/05_convert_criteria.py --v3 convert --set pilot  --mode pipelined --max-usd <ledger cap> --ttl 1h --max-tokens 3000 --max-requests-per-batch 400 --max-inflight 4
python jobs/05_convert_criteria.py --v3 convert --set cancer --mode pipelined (same as above)
python jobs/05_convert_criteria.py --v3 assemble                        # five diseases
python jobs/05_convert_criteria.py --v3 assemble --sample cancer        # cancer sample
python jobs/05_convert_criteria.py --v3 stats --since 2026-11-24T21:43:00
```

`--max-usd` is the cap for the whole ledger (not this run's increment). After an interruption, re-run the same command to resume: items already written are not sent again, batches submitted but not collected are only collected and not resubmitted, and the ledger does not record anything twice.

## Notes for the replay (no replay was run this time)

- Directory: `data/processed/rules/full_a/`.
- Five-disease rules: `criteria_rules.jsonl` (27,331 records, all pass validation) + `trials.json` (1,795 trials, with per-status counts and `n_partial_rules`).
- Cancer sample: `criteria_rules_cancer_sample.jsonl` (2,812 records) + `trials_cancer_sample.json` (150 trials), kept separate; do not count them together with the five diseases.
- Every record has `format_version: "1.1"`, `meta.prompt_version = "conv3-v1"`, `meta.catalogue_version = "cat-v3"`. Suggested rule set name `full_a_conv3`.
- Compared with pilot_v2: no new format features; rules may contain `encounter` atoms (encounter groups, pilot_v2 has them too) and `not` wrapping `min_count` (0 in this batch in practice);
  dependencies of text criteria include `enc:` keys. Neither `rules/model.py` nor the meaning of the JSON schema changed; all pilot_v2 rules are still valid under the new validator, with only 1 additional `[shifted_bound]` warning.
- Expected: 215 rules contain lab atoms that cannot be true in Synthea; 52 rules have opaque under `not` and can never be judged "met".
