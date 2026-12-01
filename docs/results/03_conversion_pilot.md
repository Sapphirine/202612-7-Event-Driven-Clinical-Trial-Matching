# Translating eligibility criteria into rules with an LLM: pilot (Result 03)

Written 2026-11-24. Code is in `src/ctm/convert/`, tests in `tests/convert/`, and the runner is `jobs/05_convert_criteria.py`.
Output is in `data/processed/rules/`. All numbers come from the files there (`pilot/stats.json`, `pilot/sanity.json`, `pilot/second_look.json`, `pilot/local_status.json`, `spend_ledger.jsonl`).

## 1. Conclusions first

> **Update (v2):** The same criteria were translated again on rule format v1.1; see "Second version" at the end. Executable rules 21% → 34% (10.4 percentage points of which are partial rules), text criteria whose dependency is written as `*` 285 → 0, second-look result 60 / 40 / 0, batch cost per criterion US$0.00078.

- 100 chronic-disease trials, 1,445 criteria (1,385 distinct texts), all translated. **Directly executable rules are 21%**. The rest: text 40%, not in the data 26%, not about the patient 13%.
- 150 criteria sampled from three cancers for comparison: rules are only 13%, text 54%.
- Almost all LLM output is valid: 99.5% pass the format check the first time; 99.9% after one repair; only 2 cannot be repaired and fall back to "text".
- A separate, independent call re-checked 100 rules: 61 "same meaning", 39 "partly the same", 0 "different meaning". We read all 39. About 15 are real errors (concept too broad or too narrow, a part dropped). The rest are limits of the format or the data, or the checker being too strict.
- Ran all rules on 2,000 patients: no rule is true for everyone; 21 are false for everyone. We looked at each one. They are basically cases where the value distribution in the data is too narrow (Synthea's HbA1c rarely goes above 7.1%), not logic written backwards.
- Cost: batch **US$0.0006** per criterion, ordinary calls US$0.0012 per criterion. Projection: the first five diseases, 24,433 criteria, about **US$15**; all eight diseases, 94,249 criteria, about **US$56** (batch, cache hits as measured). For the range see section 7.
- This step cost **US$2.03** in total (cap US$8).

## 2. How it was done

### 1. Code catalogue (the LLM only chooses; it does not write codes)

The program builds a "catalogue" automatically from the patient vocabulary. One concept per line, each with an ID:

| Category | Entries | Example |
|---|---|---|
| Conditions C | 234 | `C1 Type 2 diabetes mellitus (any T2DM code …)` one entry = 9 codes; `C6 chronic kidney disease, any stage` = 5 codes |
| Labs L | 112 | `L32 Hemoglobin A1c (HbA1c) [%] range 2.4-7.1`; text labs list all values, for example smoking status |
| Drugs M | 245 | One entry per ingredient, expanded to every product code that contains it; plus 40 drug classes, such as `M13 CLASS anticoagulant: …` |
| Procedures P | 126 | `P1 Dialysis (renal dialysis or hemodialysis)` |

- Social circumstances (work, education...), dental codes and questionnaire-type labs were removed.
- When two entries have exactly the same code set, only one is kept.
- The catalogue is about **14,800 tokens**. With the instructions, the fixed prefix is **19,926 tokens** in total, and it is cached.
- The LLM writes `"ref": "C1"` and copies the catalogue name again into `"name"`. The program checks that name and ID match, then replaces the ID with the real code list. So a rule **cannot contain a code that is not in the data**. Lab units are also filled in by the program.

### 2. One call

- One request holds the criteria of one trial (at most 10), plus the trial title and disease.
- Model: Claude Sonnet 5.5, with thinking off (`between_tools`). We tried thinking on; the output was almost the same, so it stays off.
- Each output: one of four states; `rule` carries an expression; `text` carries "which data changes mean the question must be asked again"; `unobservable` carries the missing concept; plus a one-sentence reason.
- Each result is checked with the project's existing checker (`validate_criterion`). If it fails, the error message is sent back for one repair; if it still fails, it is recorded as `text`, with the reason.
- Deduplicated by `text_hash`; identical text is translated only once.

### 3. The runner

- Each result is written to a file as soon as it arrives. If a run stops midway, a re-run skips finished ones; batches already submitted are collected again, not resubmitted.
- Every call records its tokens and US dollars in `spend_ledger.jsonl`. Before a call, the runner computes "the worst-case cost of this call". If that plus what has already been spent exceeds the cap given on the command line, the call is not made.
- The key is read from `.env` only at run time, and the endpoint is fixed to `https://api.anthropic.com`.

### 4. How the prompt was changed

5 versions were tried on another 40 criteria (not in the pilot):

| Version | What changed | Why |
|---|---|---|
| v3 | First version | |
| v4 | Language, insurance, taking part in other studies → always `unobservable` | In v3, criteria of the same kind were sometimes not_patient and sometimes unobservable |
| v5 | Copy the name after each ID; the program checks it | In cancer criteria, v4 linked "hepatitis B viral load" to "HIV viral load" and "thrombolytics" to protamine (wrong IDs) |

A v4 batch was already submitted and later cancelled, but 84 requests had finished before the cancel and were still charged (US$0.375, recorded in the ledger). These results happen to show how consistent two runs are: on the same 690 criteria, the state agrees for 88.6%. Most disagreements go back and forth between text and unobservable.

## 3. Share of the four states

### 1. 100 trials (by criterion row)

| | Criteria | rule | text | unobservable | not_patient |
|---|---|---|---|---|---|
| All | 1,445 | **21.1%** | 39.5% | 26.1% | 13.3% |
| Inclusion | 537 | 29.1% | 33.0% | 17.7% | 20.3% |
| Exclusion | 888 | 16.7% | 43.9% | 31.1% | 8.3% |
| Direction unknown | 20 | 5% | 20% | 30% | 45% |

By disease:

| Disease | Criteria | rule | text | unobservable | not_patient |
|---|---|---|---|---|---|
| Type 2 diabetes | 287 | 23.3% | 40.1% | 26.8% | 9.8% |
| Hypertension | 246 | 23.6% | 36.2% | 27.6% | 12.6% |
| Chronic kidney disease | 314 | 24.5% | 37.6% | 22.3% | 15.6% |
| Asthma | 334 | 17.1% | 41.0% | 25.1% | 16.8% |
| COPD | 264 | 17.4% | 42.4% | 29.5% | 10.6% |

- Counted by distinct text (1,385), it is also 20.9% / 40.1% / 26.1% / 12.9%.
- The median share of rules per trial is 21%. Only 2 of the 100 trials have all "about the patient" criteria as rules. So at trial level, most results will be "possibly eligible".

### 2. Three cancers (150 criteria)

| | rule | text | unobservable | not_patient |
|---|---|---|---|---|
| Cancers total | 12.7% | 54.0% | 22.0% | 11.3% |
| Breast cancer, 74 criteria | 10.8% | 55.4% | 24.3% | 9.5% |
| Colorectal cancer, 43 criteria | 14.0% | 53.5% | 20.9% | 11.6% |
| Lung cancer, 55 criteria | 14.5% | 50.9% | 23.6% | 10.9% |

(One criterion can belong to several cancers.)

### 3. Why text (the model's reasons, roughly grouped by keyword)

| Reason | Criteria |
|---|---|
| Investigator judgement, too vague, "uncontrolled" | 256 |
| Other | 180 |
| Future, plans, willingness | 58 |
| Dose, course of treatment, "stable" | 51 |
| Counts (number of exacerbations, number of hospital stays) | 50 |
| Allergies, contraindications | 42 |
| Encounters, hospital stays | 33 |
| Trends of change | 26 |
| Childbearing potential, contraception | 17 |
| Time measured from another event | 16 |
| Relative to the upper limit of normal (ULN) | 10 |

### 4. What the data lacks (concepts behind unobservable, top 30)

The 395 unobservable criteria mention 372 concepts in total, and 332 of them appear only once. The long tail is very long.

| Concept | Count | Concept | Count | Concept | Count |
|---|---|---|---|---|---|
| Breastfeeding | 30 | Tuberculosis | 4 | Pregnancy plans | 2 |
| Taking part in other clinical trials | 27 | Bariatric surgery | 4 | Health insurance | 2 |
| Type 1 diabetes | 20 | Pulmonary fibrosis | 4 | SGLT2 inhibitor | 2 |
| Language spoken | 14 | Cannabis | 4 | MRC dyspnoea score | 2 |
| FEV1 % predicted | 10 | ECOG score | 4 | Blood donation | 2 |
| Bronchiectasis | 3 | DLCO | 4 | Physical activity level | 2 |
| E-cigarettes | 3 | Acute kidney injury | 2 | Polycystic kidney disease | 2 |
| FEV1 absolute value | 3 | α1-antitrypsin deficiency | 2 | Pulmonary hypertension | 2 |
| Diabetic ketoacidosis | 3 | Claustrophobia | 2 | CAT score | 2 |
| HRCT emphysema score | 2 | Night shifts | 2 | Mobile phone | 2 |

(The full list is in `missing_concepts_top30` of `pilot/stats.json`.)

## 4. Quality checks

There are no human labels, so we used the five methods below.

### 1. Format check

| | Criteria | Passed first time | Needed repair | Repaired | Fell back to text |
|---|---|---|---|---|---|
| Pilot | 1,385 | 99.57% | 6 | 4 | 2 |
| Cancer | 150 | 99.33% | 1 | 1 | 0 |

The 7 errors: 3 wrote an extra `reason` or `state` in a logic node; 1 used a condition ID to write a procedure; 1 wrote `text_in` as empty; 1 wrote `M-*` in `text_depends_on`; 1 wrote the state as an odd word. The name check never raised an error in the main pilot.

### 2. Running on patients

2,000 patients alive on 2026-11-01 (random, seed 6893), 1.93 million events loaded. `PatientState` evaluated all 309 rules (pilot + cancer) on 2026-11-01.

| Item | Result |
|---|---|
| True for everyone | 0 rules |
| False for everyone | 21 rules |
| "Unknown" for everyone | 2 rules |
| Share of patients meeting the rule, median | 8.9% |
| Rules with at least one "unknown" patient | 74 rules |

We looked at all 21 "nobody meets it" rules:

- 8 are **data values too narrow**: HbA1c ≥ 8.5% or > 10% (3 rules), sodium < 135, glucose > 300, calcium or phosphate out of range, TSH ≥ 10. In Synthea these values are almost always in the normal range (the 99th percentile of HbA1c is only 7.1%). The rules are not wrong.
- 7 are **too few records, no result inside the window**: LVEF within 4 weeks, COVID test within 8 weeks, NYHA class IV (2 rules), MMSE within 3 months, CRP, "eGFR ≥ 60 and urine protein negative". Most are "unknown".
- 5 are **rare conditions**: stroke within 6 months, denosumab within 6 months, mechanical ventilation for asthma, diabetic retinopathy at age 8–21, current COVID. It is reasonable that none of 2,000 people has these.
- 1 is **translated too narrowly**: "active urinary tract infection" was linked only to "acute cystitis".

None has its meaning reversed.

### 3. Independent second look (100 rules)

A separate call with a different prompt, given only the original text and an English description of the rule (no codes), asked "is the meaning the same?". It cost US$0.05.

| Result | Rules |
|---|---|
| Same | 61 |
| Partly the same | 39 |
| Different | 0 |

We grouped the 39 "partly the same":

| Group | About how many | Example |
|---|---|---|
| Real error: concept too broad/narrow, a part dropped | 15 | "Urinary tract infection" linked only to cystitis; "insulin, anti-obesity drugs, antibiotics, probiotics" kept only insulin and antibiotics; "postpartum adults" kept only the age; "currently on dialysis or kidney transplant" became "ever had dialysis" |
| The format cannot express it, so only an approximation | 10 | "Maintenance dialysis for at least 3 months" became "dialysis within 3 months"; "admitted for COVID" lost "admitted" |
| The data only allows this | 4 | "Non-smoker" can only rule out "smokes every day"; the data has no occasional smoking |
| The checker was too strict or misread | 10 | "> 18 years" written as 18 or older (with whole years this is the only way); `NOT(BMI ≤ 18.5)` called not strict (it is strict); "male or female" did not write a sex |

So "same meaning or harmless" is about 80%, and real errors about 15%.

### 4. 40 criteria read internally (10 per state, random)

- rule: 8 correct. 2 have problems: "small-field local radiotherapy" linked to "any radiotherapy" (the data cannot tell the body site, so acceptable); the insulin one above dropped two parts and by the instructions should have been unobservable.
- text: all 10 make sense. One reason says "erythropoietin is not in the catalogue". It actually is, but the conclusion (text) is still right.
- unobservable: all 10 correct. One is "Black": the patient table has race, but the rule format has no race atom.
- not_patient: all 10 correct (informed consent, willing to keep a diary, will cooperate with training, and so on).

Overall impression: simple criteria (age, pregnancy, HbA1c range, a disease history, a drug) are translated fast and accurately. Most errors happen when "one sentence lists several things": the model quietly drops the ones that are not available.

### 5. Local model, four states only (free)

The local `qwen3-8b-ctm` classified the same 1,535 criteria into the four states only. It agrees with Sonnet on **48.3%**. It labels many criteria as rule (626; Sonnet only 309). Of the 309 Sonnet rules, the local model also labels 261 as rule (85%); but of the local model's rules, only 42% are also rule for Sonnet. The local model is not suitable for this step directly. At most it could be a coarse filter that "first drops what is clearly not a rule".

## 5. 8 good ones, 8 problematic ones

Good:

| Original | Translated rule |
|---|---|
| [Exclusion] Pregnant women | Currently pregnant (pregnancy diagnosis still active) |
| [Inclusion] eGFR > 45 ml/min/1.73m2 determined at screening | NOT (latest eGFR ≤ 45) |
| [Inclusion] HbA1c >7.5% and <12% … at the time of screening | NOT (HbA1c ≤ 7.5) and NOT (HbA1c ≥ 12) |
| [Inclusion] Weight between 80 - 440 lb | Latest weight 36.3–199.6 kg (the model converted pounds itself) |
| [Exclusion] Use of inhaled or systemic corticosteroids within 12 weeks of screening | Inhaled or systemic steroids used within 12 weeks (two drug classes) |
| [Exclusion] History of drug or alcohol abuse within 1 year prior to screening | Diagnosis of drug abuse or alcohol use disorder within 1 year |
| [Inclusion] HbA1c ≤ 7.0% while not on antihyperglycemic medications | HbA1c ≤ 7 and NOT (currently on any glucose-lowering drug) |
| [Exclusion] HbA1c ≥ 7.0% or LDL ≥ 180 mg/dL or triglycerides ≥ 250 mg/dL | "Or" of three labs |

Problematic or borderline:

| Original | Translated rule | Problem |
|---|---|---|
| [Inclusion] Undergoing maintenance hemodialysis for at least 3 months | Dialysis within 3 months | Meaning changed: it requires "already on dialysis for a full 3 months". Procedures in the format have no "how long it has lasted" |
| [Exclusion] Be using insulin, anti-obesity medications, antibiotics, and/or probiotic supplements in the 2 months … | Insulin or antibiotics used within 2 months | Dropped anti-obesity drugs and probiotics; should be unobservable |
| [Exclusion] Subject with active urinary tract infection … | Currently has acute cystitis | Too narrow; the catalogue also has pyelonephritis and urinary tract infection |
| [Exclusion] Current dialysis or kidney transplant patient | Ever had dialysis (any time) or kidney transplant | "Now" became "ever" |
| [Inclusion] eGFR >15 - < 60 ml/min/1.73m2 | eGFR 15–60 (both ends included) | Strict inequality lost |
| [Inclusion] FEV1/FVC < 0.7 after bronchodilator | FEV1/FVC ≤ 69.99% | Used a decimal to fake a strict inequality (we require NOT) |
| [Exclusion] history of HIV infection or who test positive for HIV | HIV diagnosis ever, or latest HIV antibody positive | Logic is right, but 99.8% of people get "unknown": no diagnosis counts as "not met", no lab counts as "unknown", and the "or" of these is unknown |
| [Inclusion] Non-smokers | NOT (latest smoking status = smokes every day) | The data only has "smokes every day"; occasional smokers are invisible |

## 6. Where rule format v1 is hard for the model (evidence and suggestions only; the format was not changed)

| Problem | Evidence | Suggestion |
|---|---|---|
| No strict inequality | Among 53 rules with "<" or ">", 42 places used `not(…)`, almost all correct; but 2 wrote "<" as inclusive, and 2 used decimals such as 69.99, 11.59. The second look also treated `NOT(≤ 35)` as "not strict" | Add `min_exclusive` / `max_exclusive` (boolean) to lab, or simply allow `gt` / `lt` |
| Age only in whole years | "2.00–17.99 years" can only be text; "> 18" and "≥ 18" are written the same | Allow `min_months` / `max_months` for age, or `max_exclusive` |
| Procedures have no "how long" or "how many times" | All 3 "maintenance dialysis for at least 3 months" became "dialysis within 3 months", which is wrong; 50 text criteria are text because of "number of exacerbations / number of hospital stays" | Add `min_count` to procedure (and to condition onset); add `first_before_days` (the earliest one is at least N days ago) to express "already on dialysis for a full 3 months" |
| No encounter atom | 33 text reasons are hospital stays, emergency visits, outpatient visits; the data actually has encounter codes | Add an `encounter` atom: encounter type + window + count |
| No race atom | "Black" can only be unobservable, but the patient table has race | Add a `race` / `ethnicity` atom (low priority) |
| Relative to the upper limit of normal | 10 criteria ("ALT > 3 × ULN") | Give each lab a reference upper limit in the catalogue, add `max_uln` / `min_uln` to lab |
| Missing-data rules mixed together | "Condition or lab": a missing condition counts as not met, a missing lab counts as unknown, and the "or" is almost always unknown (99.8% for the HIV one) | Allow `if_missing: "not_met"` in the lab atom, written by the translator when "the lab is only another kind of evidence" |
| The boundary between text and unobservable is unstable | 79 criteria had different states across two runs; 35 of them switched between these two | Either write the decision rule clearly, or merge the two into one state and add a reason code |
| Minor issues | `reason` / `state` written in a logic node 3 times | The checker already reports these and one repair fixes them; no change needed |

## 7. Cost

### 1. Measured (final prompt v5, repairs included)

| | Ordinary calls (cancer, 150 criteria) | Batch (pilot, 1,385 criteria) |
|---|---|---|
| Criteria per request | 9.4 | 8.1 |
| Cached prefix hit | 100% | 99.4% (only 1 of 171 requests wrote the cache; 1-hour cache used) |
| Per criterion: cached prefix read | 2,257 tokens | 2,459 tokens |
| Per criterion: new input | 163 tokens | 63 tokens |
| Per criterion: cache write | 0 | 29 tokens |
| Per criterion: output | 64 tokens | 64 tokens |
| **US$ per criterion** | **0.00119** | **0.00060** |
| Wait | 2–5 s per request | about 6 minutes per batch |

(Cancer has more new input per criterion because cancer criteria are longer.)

### 2. Projection

| Scope | First five diseases, 24,433 criteria | All eight diseases, 94,249 criteria |
|---|---|---|
| Batch, as measured | **about US$15** | **about US$56** |
| Batch, every request hits the cache | 12 | 47 |
| Batch, one tenth of requests miss | 24 | 92 |
| Batch, half of requests miss | 71 | 274 |
| Batch, no cache hits at all | 130 | 500 |
| Ordinary calls, as measured | 29 | 112 |

- The cache is the biggest variable: each miss means writing the prefix of about 20,000 tokens once at the 1-hour cache price (about US$0.04 at batch price). In this run both batches had hit rates above 99%, but the official docs say caching in batches is only "best effort".
- Putting more criteria in each request (for example 15–20) could cut the prefix cost by about another half. Quality was not tested.
- Extra checks such as a second look are not included (about US$0.05 per 100 criteria).

### 3. Total spent this time

| Use | US$ |
|---|---|
| Prompt iteration (development set of 40, 6 runs) | 0.42 |
| v4 batch completed before cancel | 0.38 |
| Pilot batch + repairs | 0.82 |
| Cancer, 150 criteria (once each with v4 and v5) | 0.35 |
| Independent second look | 0.05 |
| **Total** | **2.03** (cap 8) |

The local model and `count_tokens` are free.

## 8. Output files

| File | Content |
|---|---|
| `rules/catalogue.json` / `catalogue.txt` / `catalogue_stats.json` | Catalogue, the text shown to the model, token counts |
| `rules/pilot/converted.jsonl` | One row per distinct `text_hash` (1,535 rows, including the 150 cancer criteria, told apart by `tags`): state, `expr` expanded to real codes, `text_depends_on`, reason, missing concepts, model, tokens, cost, number of repairs, raw model output |
| `rules/pilot/criteria_rules.jsonl` | The 1,445 criteria of the 100 trials, one full rule format v1 record per line, all passing the check |
| `rules/pilot/trials.json` | The 100 trials: ID, title, disease, age, sex, count of each state |
| `rules/pilot/stats.json`, `sanity.json`, `second_look.json`, `local_status.json`, `v4_v5_status_agreement.json` | The numbers in the sections above |
| `rules/spend_ledger.jsonl` | Tokens and US dollars for every call |
| `rules/dev/` | Development set and results of each prompt version |
| `rules/pilot/superseded/` | Discarded v4 results (used only for comparison) |

How trials were chosen: interventional, currently recruiting, using the same disease rules as in `jobs/03_registry_stats.py` (the program reads the rules directly from that file), 20 random trials per disease for the five diseases (seed 6893, each trial counted once). Cancer 150 criteria: distinct texts drawn at random from the three cancers' trials, with no overlap with the pilot.

## 9. Commands

From the repository root (PowerShell):

```powershell
.venv\Scripts\python jobs/05_convert_criteria.py catalogue                     # catalogue + token counts (count_tokens is free)
.venv\Scripts\python jobs/05_convert_criteria.py select                        # choose trials and criteria
.venv\Scripts\python jobs/05_convert_criteria.py convert --set dev --mode ordinary --max-usd 8 --max-tokens 4000
.venv\Scripts\python jobs/05_convert_criteria.py convert --set pilot --mode batch --max-usd 8 --ttl 1h --max-tokens 4000 --limit 700
.venv\Scripts\python jobs/05_convert_criteria.py convert --set pilot --mode batch --max-usd 8 --ttl 1h --max-tokens 4000
.venv\Scripts\python jobs/05_convert_criteria.py convert --set cancer --mode ordinary --max-usd 8 --max-tokens 4000
.venv\Scripts\python jobs/05_convert_criteria.py assemble
.venv\Scripts\python jobs/05_convert_criteria.py stats
.venv\Scripts\python jobs/05_convert_criteria.py sanity
.venv\Scripts\python jobs/05_convert_criteria.py second-look --n 100 --max-usd 8
.venv\Scripts\python jobs/05_convert_criteria.py local-status                  # optional, local Ollama
.venv\Scripts\python -m pytest tests/convert                                   # 31 tests, no network
```

- `--max-usd` is the cap for the whole ledger (all calls together), not for this one run.
- The pilot was submitted as two batches because the "worst-case cost" of each batch (every request writes the cache and uses the full output) had to stay within the cap.
- If a batch run breaks midway, re-running the same command resumes collecting the submitted batches.

## 10. Decisions needed

1. **Whether to translate everything.** The first five diseases about US$15, all eight about US$56 (batch, cache as measured). Only about one fifth will become executable rules.
2. **Whether to change the rule format.** The three items with the biggest gain: "count / how long it has lasted" for procedures, an encounter atom, strict inequalities. After the change, the affected criteria must be translated again.
3. **Whether to merge text and unobservable**, or write a firmer decision rule. Right now these two swap between runs.
4. **Criteria that "list several things, some of which are not in the data"**: right now a part is sometimes quietly dropped. We could stress this more in the prompt, or check this kind specifically in the second look.
5. Server-side refusal fallback is not turned on (batch does not support it). No refusals occurred among the 1,535 criteria this time.


---

# Second version: translator v2 on rule format v1.1 (later the same day)

The above is the result of the first version (v1), kept unchanged. The problems found in the first version led to rule format v1.1 (see `docs/design/rule_format.md`).
This part re-translates **the same 100 trials, 1,445 criteria** and **the same 150 cancer criteria** with the new format, and compares them with the first version.
Output is in `data/processed/rules/pilot_v2/` (same file names as the first version). The first version's `pilot/` was not changed.

## 11. What v2 changed

| Change | How |
|---|---|
| New state `human` | Things only a person can confirm (willingness, ability to cooperate, informed consent, language, investigator judgement, life expectancy, plans). No longer mixed into not_patient and text |
| Stricter `unobservable` | Means only "the format can express it, but the data does not have this concept". The missing concept must be written, otherwise it is an error to repair |
| `text` must list specific dependencies | List the catalogue IDs that affect the answer; the program expands them to exact code keys. **`*` is not allowed** (writing it triggers a repair). A whole family (`cond:*`) is used only when the criterion really involves all records |
| Criteria that list several things | Every item is written out. Items that cannot be checked are written as `opaque` (always "unknown"). A rule containing `opaque` is called a "partial rule" and is counted separately |
| New constructs | Strict inequality `min_exclusive` / `max_exclusive`; counts `min_count`; "the earliest one at least N days ago" `first_before_days`; encounter atom `encounter`; `if_missing`; age in months; race, ethnicity |
| Catalogue | Added 61 encounter types (grouped into inpatient, emergency, ICU, outpatient, and so on). Other IDs are the same as in the first version. Catalogue 15,800 tokens, fixed prefix 20,828 tokens |
| Name check | Kept. This time it caught 2 wrong IDs (for example "myocardial infarction" written with the ID of "preinfarction syndrome"). Both were repaired |
| Two program bugs | ① On repair, the previous `id` was also sent back, the model copied the old `id`, and the results did not match. Now the old `id` is removed and results are matched by order. ② The model sometimes wrote one answer, then "Correction: the full answer is below" and a second answer. Now the last complete answer is taken. Bug ② made 21 criteria unreadable the first time; after the fix they were re-run with ordinary calls |

Development set of 40 criteria (20 of them are hard cases from the first version's notes: dialysis duration, hospital stays, multi-item lists, strict inequalities, HIV history or test, and so on). 2 prompt versions were tried. The final prompt is `conv2-v2` (`src/ctm/convert/prompt_v2.py`).

## 12. Four states become five: v1 vs v2

### 1. 100 trials (by criterion row, 1,445 criteria)

| | rule | of which full rules | of which partial rules | text | unobservable | human | not_patient |
|---|---|---|---|---|---|---|---|
| v1 | 21.1% | 21.1% | — | 39.5% | 26.1% | — | 13.3% |
| **v2** | **34.3%** | **23.9%** | **10.4%** | **22.0%** | 22.3% | 16.8% | 4.6% |

- Executable rules rose from 21% to 34%. One third of them are "partial rules" (at least one item cannot be checked).
- Full rules rose only from 21.1% to 23.9%. The main gain: some criteria that used to go whole to the LLM, or were marked "no data", can now get a first verdict from a rule.
- Median share of rules per trial: 21% → **33%**. Trials where all "about the patient" criteria are rules: 2 → 9.

By disease (v2; v1 rule in parentheses):

| Disease | rule | text | unobservable | human | not_patient |
|---|---|---|---|---|---|
| Type 2 diabetes | 38.7% (23.3%) | 22.0% | 23.3% | 14.6% | 1.4% |
| Hypertension | 35.0% (23.6%) | 17.1% | 20.3% | 22.4% | 5.3% |
| Chronic kidney disease | 38.5% (24.5%) | 19.7% | 19.7% | 16.6% | 5.4% |
| Asthma | 32.0% (17.1%) | 24.0% | 21.9% | 14.4% | 7.8% |
| COPD | 26.5% (17.4%) | 26.9% | 26.5% | 17.4% | 2.7% |

By direction (v2; v1 rule in parentheses): inclusion 37.2% (29.1%), exclusion 33.0% (16.7%), direction unknown 10% (5%). Exclusion criteria improved most, because lists like "excluded if A, B or C" can now be written as an "or" with `opaque`.

Cancer, 150 criteria: rule 16.7% (v1 12.7%), text 35.3% (v1 54.0%), unobservable 29.3%, human 16.7%, not_patient 2.0%. Only 7 partial rules.

### 2. Which v1 state each criterion moved to in v2 (pilot, 1,385 distinct texts)

| v1 \ v2 | rule | text | unobservable | human | not_patient |
|---|---|---|---|---|---|
| rule (290) | **285** | 5 | 0 | 0 | 0 |
| text (555) | 108 | **277** | 72 | 94 | 4 |
| unobservable (362) | 78 | 26 | **229** | 27 | 2 |
| not_patient (178) | 0 | 0 | 10 | 113 | **55** |

- Almost all v1 rules are still rules (285 / 290).
- Half of v1's text moved elsewhere: 108 became rules (mostly partial rules or using the new constructs), 94 are human, 72 are unobservable.
- 113 of v1's not_patient are really "informed consent, willing to cooperate" and the like, and are now human.

### 3. Dependency keys of text criteria (the most important improvement this time)

| | v1 | v2 |
|---|---|---|
| Text criteria (distinct texts, cancer included) | 636 | 361 |
| Dependency written as `*` | **285** | **0** |
| Dependency includes a whole family (`cond:*` and so on) | 215 | **9** |
| Keys per criterion, median / 90th percentile / max | — | 24 / 171 / 351 |

Key-count distribution (v2): 1 key 6 criteria, 2–5 keys 50, 6–20 keys 107, 21–100 keys 153, over 100 keys 45. 0 with only age and sex.

Checker warnings: `[text_star]` 0, `[text_star_default]` 0, `[text_family]` 9. The remaining 9 really do involve "all drugs", "all conditions" or "all labs":

- "History of QT prolongation related to other drugs", "concomitant drugs known to cause torsades de pointes or strongly induce CYP3A4" (`med:*`)
- "Chronic sputum, chest pain, shortness of breath, dizziness in the last 2 months" (`cond:*`, `enc:*`, `lab:*`)
- "Any unstable disease, including cardiovascular, gastrointestinal..." "serious illness not resolved within 30 days" "other disease requiring hospital admission" (`cond:*`)
- "Abnormal lab results" (`lab:*`)
- "Any prescription drug or herbal medicine within 4 weeks" (`cond:*`, `med:*`)
- "No significant congenital or chronic disease, normal physical exam" (`cond:*`, `lab:*`)

Between two runs, the dependency keys of the same text criterion overlap 68% on average (Jaccard). The exact scope of the keys is somewhat arbitrary, but it is never `*` any more.

### 4. Partial rules

- Of 496 rules (pilot + cancer), 150 are partial rules (30%). `opaque` appears 221 times in total: not in the data 151, human judgement only 37, logic cannot be written 33.
- The most common `opaque` items: breastfeeding (34 times across wordings), pregnancy plans, type 1 diabetes, tuberculosis, TIA, "other significant respiratory disease".
- On 2,000 patients: 145 of the 150 partial rules gave a definite result for at least one person. On average each rule settled 9.2% of people (median 1.5%): 5.8% met, 3.4% not met.
  This means: for an exclusion criterion "A or B or (uncheckable C)", people with A or B can be definitely ruled out, and everyone else stays "unknown". This is exactly what we want.
- One kind to watch: the inclusion criterion "no asthma, COPD or other significant respiratory disease" written as `not(or(asthma, COPD, uncheckable))` is always "unknown" for people without asthma or COPD, so such a trial can never reach "eligible". The logic is right (we really do not know), but it makes "eligible" rarer.

## 13. v2 quality checks

| Check | v1 | v2 |
|---|---|---|
| Passed the format check the first time | 99.5% | 96.9% (see below) |
| Passed after one repair | 99.9% (2 fell back to text) | **100%** (0 fell back) |
| Independent second look on 100 rules: same / partly same / different | 61 / 39 / 0 | **60 / 40 / 0** |
| 2,000 patients: true for everyone | 0 rules | 0 rules |
| 2,000 patients: false for everyone | 21 / 309 rules | 48 / 496 rules |
| State agreement between two runs | 88.6% (v4 vs v5, 690 criteria) | **87.5%** (same prompt, 200 criteria) |

- The 48 that failed the first time: 31 were answers that could not be read (the "two answers" problem above, now readable); some wrote invalid keys in `text_depends_on` (such as `M*`, `<C102>`); 2 places had ID and name not matching; 2 places had extra fields in a logic node. All were repaired.
- Re-run of 200: state agrees for 175. Of the 62 that were rules both times, 31 have character-identical expressions and 52 (84%) use the same code set. Disagreements are mainly between text ↔ rule (10) and text ↔ unobservable (8).

### Independent second look (same method as v1)

Again 100 random rules and the same checker prompt, with one added sentence explaining that "[UNCHECKABLE: …] is a part deliberately written out but not checkable". Result 60 / 40 / 0, about the same as v1. We read the 40 "partly the same":

| Group | About how many | Example |
|---|---|---|
| Real error | 10 | "Confirmed end-stage kidney disease" linked to "chronic kidney disease, any stage"; "GERD grade II or higher" linked to any reflux; "Japanese healthy people with high-normal blood pressure / mild-to-moderate hypertension" made up its own blood-pressure range; took the catalogue's p1 / p99 as the lower / upper limit of normal ("potassium below LLN" written as < 3.7) |
| Format or data only allows an approximation | 12 | "Admitted for COVID" = COVID + hospital stay within 1 month; "non-smoker" can only rule out "smokes every day"; "during the screening period" has no window |
| Partial rule, the uncheckable part counted as missing by the checker | 8 | "Pregnant or breastfeeding" = or(pregnant, uncheckable breastfeeding) |
| The checker was too strict | 10 | "HbA1c > 10%" called "only looks at the latest value"; "2.00–17.99 years" written as 2–17 years |

Of the roughly 15 real errors in v1, the most typical kinds (list items dropped, urinary tract infection linked only to cystitis, "currently on dialysis" written as "ever had dialysis", strict inequalities, the HIV one being almost all "unknown") are all correct in v2. The new errors are mainly "concept made too broad" and "made up its own numeric threshold".

### Running on patients

496 rules, 2,000 patients, same setup as v1. We looked at all 48 that nobody meets:

- Most are as in v1: data values too narrow (HbA1c ≥ 8.5%, sodium < 135, glucose > 300 and so on) or no result inside the window (LVEF, MMSE, NYHA IV, CRP).
- The new ones are mostly partial rules: "healthy adults aged 18–55" = age and uncheckable "healthy". Such an "and" can never reach "met".
- 3 are translated badly: "currently hospitalized" became "an inpatient encounter in the past 1 day" (an encounter is a point in time, so "still in hospital" cannot be expressed); "first kidney transplant" became "kidney transplant within 1 month and not 2 or more transplants (100-year window)", which is the wrong meaning; "poor CBCT images due to cervical spondylosis" linked to hip replacement (the original is written that way; acceptable).
- The HIV one: in v1, 99.8% of people were "unknown". v2 added `if_missing: "not_met"`, and now 0 people are "unknown" (4 met, the rest not met).

## 14. Good and bad v2 examples

Good:

| Original | v2 rule |
|---|---|
| [Inclusion] eGFR >15 – < 60 ml/min/1.73m2 | eGFR > 15 and < 60 (strict inequality; v1 wrote it inclusive) |
| [Inclusion] Undergoing maintenance hemodialysis for at least 3 months | Dialysis within 1 month, and the first dialysis at least 3 months ago (v1 was "dialysis within 3 months") |
| [Inclusion] Patients with ESKD on chronic hemodialysis for more than 3 months | End-stage kidney disease ever, and the dialysis rule above |
| [Exclusion] Participants with history of HIV infection or who test positive for HIV | HIV diagnosis ever, or latest HIV antibody positive (no test record counts as "no") |
| [Exclusion] Be using insulin, anti-obesity medications, antibiotics, and/or probiotic supplements in the 2 months … | Insulin or antibiotics or [uncheckable: anti-obesity drugs] or [uncheckable: probiotics] used within 2 months (v1 quietly dropped the last two) |
| [Exclusion] Subject with active urinary tract infection … | Currently has cystitis, urinary tract infection, pyelonephritis or recurrent urinary tract infection (v1 had only cystitis) |
| [Inclusion] Black race; ≥18 years old | Race is Black and aged 18 or older (v1 was unobservable) |
| [Exclusion] Poorly controlled blood pressure (SBP > 180 or DBP > 110 …) | At least 2 systolic > 180 or at least 2 diastolic > 110 or [uncheckable: investigator thinks drug adjustment is needed] |

Problematic:

| Original | v2 rule | Problem |
|---|---|---|
| [Exclusion] Diagnosed with end-stage renal disease (ESRD) | Has end-stage kidney disease or chronic kidney disease of any stage | Too broad |
| [Exclusion] Currently hospitalized | Inpatient encounter in the past 1 day | In the format an encounter is a point in time; there is no "still in hospital" |
| [Inclusion] Recipient of their first kidney transplant | Kidney transplant within 1 month and not 2 or more transplants | Meaning twisted wrong; the format has no "at most N times" |
| [Inclusion] CKD stage 3 and UACR 200 to < 5000 mg/g (at least 2 times) | UACR 200–4999.99 | Again a decimal to fake it (only this 1 case among 1,535) |
| [Exclusion] hypokalemia or hypomagnesemia … below the LLN | Potassium < 3.7 or magnesium < 1.6 or TSH > 5 | Took the data's 1st percentile in the catalogue as the lower limit of normal, and made up its own thresholds |
| [Inclusion] No history of asthma, COPD, or other clinically important respiratory disease | NOT (asthma or COPD or [uncheckable]) | Always "unknown" for people without the disease; such trials can never reach "eligible" |
| [Exclusion] … gastrointestinal disease such as stage II or higher GERD … | Reflux ever, or [uncheckable: other gastrointestinal disease] | Reflux has no grade; too broad |
| [Inclusion] Non-smokers | NOT (latest smoking status = smokes every day) | The data only has "smokes every day" (same as v1; a data limit) |

## 15. v2 cost

### 1. Measured (final prompt conv2-v2, batch, repairs included)

| | v1 batch | v2 batch |
|---|---|---|
| Distinct criteria | 1,385 | 1,514 (pilot + cancer, not counting the 21 re-runs) |
| Cached prefix hit | 99.4% | 99.5% |
| Per criterion: cache read / new input / cache write / output | 2,459 / 63 / 29 / 64 tokens | 2,665 / 80 / 28 / **91** tokens |
| **US$ per criterion** | **0.00060** | **0.00078** |

Output grew by about 40%, mainly because text criteria must list dependency IDs and multi-item criteria must write `opaque`. v2 ordinary calls (development set, cache already warm) cost about US$0.0016 per criterion.

### 2. Projection (v2)

| Scope | First five diseases, 24,433 criteria | All eight diseases, 94,249 criteria |
|---|---|---|
| Batch, as measured | **about US$19** | **about US$74** |
| Batch, every request hits the cache | 16 | 63 |
| Batch, one tenth of requests miss | 29 | 111 |
| Batch, no cache hits at all | 140 | 541 |
| Ordinary calls (estimated from the development set) | about 38 | about 150 |

### 3. Spent in this round

| Use | US$ |
|---|---|
| Development set (2 prompt versions) + one repair debugging run | 0.23 |
| Pilot, 3 batches + repairs | 1.12 |
| Cancer, 1 batch | 0.12 |
| Re-run of 21 (answers that could not be read) | 0.04 |
| Independent second look | 0.07 |
| Stability re-run of 200 (batch) | 0.16 |
| **Total** | **1.74** (cap 5) |

The whole ledger (both rounds together) is US$3.77.

## 16. What is still hard for the model in v1.1

| Problem | Evidence | Suggestion |
|---|---|---|
| "Still in hospital" cannot be written | "Currently hospitalized" and "admitted to hospital at screening" both became "inpatient encounter in the past 1 day" | Encounters have a start and an end (Synthea encounters have STOP), so `encounter` could support "ongoing" |
| No "at most N times" | "First kidney transplant" was written as `not(min_count 2)` with a 100-year window, which is the wrong meaning | Add `max_count`, or state clearly in the instructions "at most N times = not(at least N+1 times)" with an example |
| Data distribution taken as the normal range | The catalogue gives p1–p99 for each lab, and the model took it as LLN / ULN 3 times | Do not write the range in the catalogue, or rename it "common range in the data (not a reference range)"; ULN stays text |
| `opaque` inside a negation | "No A, B or other significant disease" → `not(or(A, B, opaque))`, always "unknown" for healthy people | Acceptable by design, but at trial level it is best to count "inclusion criteria blocked by opaque" separately |
| Decimals faking strict inequality | 1 place left (4999.99) | The checker could warn on numbers like "x.99" |
| Unstable dependency keys | The keys of the same text criterion overlap only 68% on average between two runs | Acceptable; for more stability, the program could give "suggested dependencies" by catalogue group, and the model would only add or remove |
| Boundaries between text / unobservable / human | In the re-run of 200, 25 had different states, mostly among these three | About the same as v1 (88.6% → 87.5%); five states are not less stable than four |

## 17. v2 output and commands

| File | Content |
|---|---|
| `rules/catalogue_v2.json` / `catalogue_v2.txt` / `catalogue_stats_v2.json` | Catalogue with encounters added |
| `rules/pilot_v2/converted.jsonl` | 1,535 rows, with added `format_version`, `opaque`, `warnings`, `dep_refs` |
| `rules/pilot_v2/criteria_rules.jsonl` | 1,445 criteria, all passing the check; written to a temporary file first, then renamed |
| `rules/pilot_v2/trials.json` | Adds the `human` count and `n_partial_rules` |
| `rules/pilot_v2/stats.json` | Includes a `v2` section: v1→v2 change table, partial rules, dependency keys, stability |
| `rules/pilot_v2/sanity.json`, `second_look.json` | Running on patients, independent second look |
| `rules/pilot_v2/stability_rerun.jsonl` | Re-run of 200 |
| `rules/pilot_v2/fallback_first_try.jsonl` | The 21 records that could not be read the first time (kept as evidence) |
| `rules/dev_v2/` | Development set and results of the two prompt versions |

```powershell
.venv\Scripts\python jobs/05_convert_criteria.py --v2 catalogue
.venv\Scripts\python jobs/05_convert_criteria.py --v2 select-v2          # copy the pilot selection, build the development set and the 200-criterion stability set
.venv\Scripts\python jobs/05_convert_criteria.py --v2 convert --set dev --mode ordinary --max-usd 7 --max-tokens 6000
.venv\Scripts\python jobs/05_convert_criteria.py --v2 convert --set pilot --mode batch --max-usd 7 --ttl 1h --max-tokens 4000 --limit 470
.venv\Scripts\python jobs/05_convert_criteria.py --v2 convert --set pilot --mode batch --max-usd 7 --ttl 1h --max-tokens 4000 --limit 940
.venv\Scripts\python jobs/05_convert_criteria.py --v2 convert --set pilot --mode batch --max-usd 7 --ttl 1h --max-tokens 4000
.venv\Scripts\python jobs/05_convert_criteria.py --v2 convert --set cancer --mode batch --max-usd 7 --ttl 1h --max-tokens 4000
.venv\Scripts\python jobs/05_convert_criteria.py --v2 convert --set pilot --mode ordinary --max-usd 7   # re-run the ones that could not be read
.venv\Scripts\python jobs/05_convert_criteria.py --v2 convert --set stability --mode batch --max-usd 7 --ttl 1h --max-tokens 4000
.venv\Scripts\python jobs/05_convert_criteria.py --v2 assemble
.venv\Scripts\python jobs/05_convert_criteria.py --v2 stats
.venv\Scripts\python jobs/05_convert_criteria.py --v2 sanity
.venv\Scripts\python jobs/05_convert_criteria.py --v2 second-look --n 100 --max-usd 7
.venv\Scripts\python -m pytest tests/convert                                  # 40 tests, no network
```

`--max-usd` is still the cap for the whole ledger. The first round spent 2.03, so this round was given 7 (= 2.03 + 5).
