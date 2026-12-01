# Synthetic patients: Synthea

Written 2026-11-24. Generated data lives in `data/synthea/` and the jar in `tools/synthea/`; neither directory is in git.
All commands are run from the repository root. The script is `scripts/gen_synthea.py`.

## 1. Conclusions first

- Synthea is fast and uses little space. 20,000 patients take about 3 minutes and about 4 GB of CSV, far from 40 GB.
- Diabetes, hypertension, chronic kidney disease: many patients, with full lab tests and medications. Safe to use.
- Asthma, COPD: few patients (about 2.6% each), but medications and tests are present.
- Lung cancer, breast cancer, colorectal cancer: very few (0.9%, 1.8%, 2.0%), and most lung cancer patients have already died. They need "enrichment", see section 6.
- **The conditions table has only dates, no times.** Lab tests, medications, encounters and procedures are all precise to the second.
- Rules must not rely on a single code. For example, 40% of type 2 diabetes patients do not have 44054006, only codes such as "kidney disease caused by diabetes".

## 2. Version

| Item | Value |
|---|---|
| Version | Synthea **v4.0.0** (released 2026-03-05, the latest official release) |
| Download URL | https://github.com/synthetichealth/synthea/releases/download/v4.0.0/synthea-with-dependencies.jar |
| Location | `tools/synthea/synthea-with-dependencies.jar` |
| Size | 201,164,144 bytes |
| sha256 | `ed43c20ad40ba5c3bc724503a5af032715fe3c491620b766148e7c2361e6ecc1` |
| Java | `D:\android-dev\jdk-21\bin\java.exe` (Temurin 21.0.11). The java on PATH is 1.8 and cannot be used |

GitHub also has a `master-branch-latest`, an automatic daily build that changes, so it was not used.
The default configuration and several disease modules bundled in the jar were extracted to `tools/synthea/jar_ref/` for easy reference.

## 3. Commands

```powershell
$py = "D:\Program Files\python\python.exe"

# Trial runs with 100 and 1000 patients
& $py scripts\gen_synthea.py generate -p 100  --out data/synthea/pilot_100
& $py scripts\gen_synthea.py generate -p 1000 --out data/synthea/pilot_1000
& $py scripts\gen_synthea.py analyze data/synthea/pilot_1000   # produces profile.json and vocab/

# Production population (recommended, see section 7): change only -p and --out
& $py scripts\gen_synthea.py generate -p 16000 --out data/synthea/full_base
& $py scripts\gen_synthea.py generate -p 3000 --seed 7000 --keep-focus rare --out data/synthea/full_enriched
```

The script fixes these settings:

| Setting | Value | Why |
|---|---|---|
| Random seed `-s` `-cs` | 6893 | Reproducible. Two runs with the same seed give the same result (verified) |
| Reference date `-r` and end date `-e` | 2026-11-01 | **Both must be fixed.** With only `-r`, the simulation runs to "today", so running on a different day gives different results |
| Region | Massachusetts | Default |
| History length `exporter.years_of_history` | 10 | See section 5 |
| Export | CSV only; FHIR, C-CDA and JSON all off | |
| CSVs not exported | claims, claims_transactions, payer_transitions, imaging_studies, patient_expenses | These are billing and imaging; the rules do not use them, yet they take 2/3 of the space |
| Threads | -1 (use all cores) | |
| Memory `-Xmx` | 8g | |

Each run writes `run_meta.json` (full command, elapsed time, CPU, row count and size of each table) and `synthea.log` in the output directory.

## 4. Measured numbers

`-p` is the "number of living people". Synthea also exports the people who died along the way, so the actual count is about 13% higher.

| Scale | Exported people (dead) | Wall clock | CPU time | Average cores used | Peak memory | CSV size | Per person | Events | Events per person |
|---|---|---|---|---|---|---|---|---|---|
| -p 100 | 106 (6) | 22 seconds | 68 seconds | 3.1 | 3.5 GB | 18.5 MB | 175 KB | 95,103 | 897 |
| -p 1000 | 1,128 (128) | 22 seconds | 210 seconds | 9.5 | 7.0 GB | 205 MB | 182 KB | 1,044,095 | 926 |
| -p 5000 | 5,687 (687) | 51 seconds | 825 seconds | 16.1 | 7.5 GB | 1.09 GB | 191 KB | 5,527,022 | 972 |

"Events" = rows of conditions + lab tests/observations + medications + procedures + encounters. Startup takes about 15 seconds, then about 7 seconds per 1000 people.
Peak memory is close to 8 GB because the JVM fills its heap, not because memory is short.

Rows per table (-p 1000, 1,128 people):

| Table | Rows | Size |
|---|---|---|
| observations (lab tests, vital signs, questionnaires) | 767,475 | 135.3 MB |
| procedures | 132,415 | 26.7 MB |
| encounters | 62,033 | 20.6 MB |
| medications | 43,745 | 11.5 MB |
| conditions | 38,427 | 5.6 MB |
| immunizations | 16,574 | 2.3 MB |
| supplies | 9,103 | 1.3 MB |
| careplans | 3,760 | 0.8 MB |
| devices / patients / allergies / providers / organizations / payers | all very small | 1.1 MB in total |

Events per person are very uneven: median 559, 90th percentile 1,239, 99th percentile 8,711, maximum 26,634.
The highest are dialysis patients (dialysis three times a week, each time with procedure, lab and medication records). During replay, note that these people account for a large share of the traffic.

If the billing tables are also exported (`--all-tables`, tried with 100 people): the CSV becomes 3.1 times as large, and claims_transactions alone takes 59%.

## 5. Time and history

### Time precision of each table

| Table | Field | Precision |
|---|---|---|
| encounters | START, STOP | to the second, UTC, e.g. `2026-04-23T00:45:46Z` |
| observations | DATE | to the second |
| medications | START, STOP | to the second |
| procedures | START, STOP | to the second |
| immunizations, devices | | to the second |
| **conditions** | START, STOP | **date only**, e.g. `2026-04-22` |
| allergies, careplans, supplies | | date only |
| patients | BIRTHDATE, DEATHDATE | date only |

Impact on the system:

- Conditions have no time. During replay they must be given one. Approach: use the start time of the encounter they belong to (the `ENCOUNTER` field).
- 85% of condition dates equal the encounter start date; the rest differ by one day, because the encounter time is UTC while the condition date is a local date. So join on `ENCOUNTER`, not on the date.
- Records of the same encounter have exactly the same timestamp. On average 6.5 records share one timestamp. During replay, a batch arrives at once at the same moment.
- 63% of lab values are numbers and 37% are text (questionnaire answers, smoking status, etc.); see the `TYPE` field.

### History length

`exporter.years_of_history` controls how many years of history are exported, counting back from the reference date. It is **not a hard cutoff**: conditions and medications still active are kept, even if they started earlier.

| years_of_history | CSV per person | Events per person | Notes |
|---|---|---|---|
| 5 | 103 KB | 520 | |
| **10 (recommended)** | 182 KB | 926 | Earliest record 1917, but 85% of events are after 2016-11 |
| 0 (whole life) | 470 KB | 2,440 | |

(All -p 1000, the same people.)

At 10 years, 16% of events in the 1000-person trial run are earlier than 2016-11-01, mainly still-active chronic condition diagnoses, old dialysis records and pain scores.
Suggestion: during replay, load records from before 10 years prior to the reference date in one go as the "history at the start"; only later records are released one by one in time order.

### Deceased patients

Deceased patients **are exported**, with complete records up to the day of death. In the 1000-person trial run, 128 people died (11%).
To keep only the living you can add `--only-alive`, but this is not recommended: most lung cancer and COPD patients die, and removing them makes them even fewer.

## 6. Codes and disease coverage

### Vocabulary size

| Table | Coding system | Distinct codes (1000 people) | Distinct codes (5000 people) |
|---|---|---|---|
| conditions | SNOMED CT + ICD-10 | 456 (SNOMED 283, ICD-10 173) | 667 (SNOMED 332, ICD-10 335) |
| observations | mostly LOINC | 273 (LOINC 261) | 276 (LOINC 264) |
| medications | RxNorm | 248 | 328 |
| procedures | SNOMED CT + CDT (dental) | 597 (SNOMED 329, CDT 268) | 797 (SNOMED 371, CDT 426) |
| encounters | SNOMED CT | 53 | 58 |

Things to note:

- ICD-10 and CDT codes come almost entirely from the dental module (caries, periodontitis, etc.). They are basically unrelated to our diseases.
- The conditions table has many "social situation" codes, such as "full-time employment", "stress", "medication review due". Real diseases (ending in `(disorder)`) are only 165 (1000 people) / 191 (5000 people).
- A few lab codes are not LOINC: `DALY`, `QALY`, `QOLS`, a few SNOMED observations, and fake codes such as `X9999-1`.
- The more people, the larger the vocabulary; a 20,000-person vocabulary must be recomputed from 20,000-person data.

The full vocabulary is in `data/synthea/pilot_1000/vocab/` (one `*_vocab.csv` per table, with row count, people count and share); the top 30 are in `top30_by_rows.csv`.
The 5000-person vocabulary is in `data/synthea/scale_5000/vocab/`.

### How many people have each disease

The numbers come from the 5000-person run (5,687 people, more stable than 1000). "Newly diagnosed within 10 years" means the first diagnosis is after 2016-11; these people will "fall ill" during the replay.

| Disease | Main codes (SNOMED) | Patients | Share | Still alive | Newly diagnosed within 10 years | Assessment |
|---|---|---|---|---|---|---|
| Type 2 diabetes | 44054006, plus complication codes such as 90781000119102, 157141000119108, 368581000119106 | 714 | 12.6% | 524 | 242 | Good |
| Prediabetes | 714628002 | 2,176 | 38% | | | Unrealistically many |
| Hypertension | 59621000 | 1,292 | 22.7% | 1,039 | 382 | Good |
| Chronic kidney disease | 431855005 / 431856006 / 433144002 / 431857002 (stages 1–4), 46177005 (end stage) | 486 | 8.5% | 341 | 191 | Good |
| Asthma | 233678006 (childhood asthma); 195967001 (asthma) is rare | 149 | 2.6% | 141 | 55 | On the low side, and almost all childhood type |
| COPD | 185086009 (chronic obstructive bronchitis), 87433001 (emphysema) | 150 | 2.6% | 70 | 32 | On the low side |
| Lung cancer | 254637007 (non-small cell), 254632001 (small cell), 424132000 (stage I) | 52 | 0.9% | **9** | 16 | Very few, even fewer alive |
| Breast cancer | 254837009 | 97 | 1.7% | 66 | 35 | Few |
| Colorectal cancer | 363406005, 109838007, 93761005, 94260004 | 113 | 2.0% | 62 | 75 | Few |

Scaled to -p 20000 (about 22,700 people exported, no enrichment): lung cancer about 210 (about 35 alive), breast cancer about 410, colorectal cancer about 450, COPD about 600, asthma about 600.

Deceased patients are also useful in the replay: their records before death still arrive one by one, and during that period they can still be matched to trials.

### Lab tests and medications for each disease

The table gives "among patients with this disease, the share with this record in the last 10 years".

| Disease | Lab tests | Medications |
|---|---|---|
| Type 2 diabetes | HbA1c 4548-4: 74%; eGFR 33914-3: 82%; creatinine 38483-4: 79%; urine microalbumin/creatinine 14959-1: 49% | Metformin 29% (only 1 code, 860975); insulin 49% (only 2 codes, such as premixed human insulin 106892) |
| Hypertension | Blood pressure 8480-6 / 8462-4: everyone has it | Lisinopril 67%, amlodipine, hydrochlorothiazide |
| Chronic kidney disease | eGFR 83%; creatinine 71%; blood urea nitrogen 6299-2 | Insulin 71%, erythropoietin 205923; dialysis procedure 265764009 |
| Asthma | A panel of allergen IgE | Albuterol 100%, fluticasone, budesonide |
| COPD | FEV1/FVC 19926-5: 65% | Albuterol 98%, fluticasone/salmeterol 896209 |
| Lung cancer | No dedicated lab tests (no staging observations, no genetic tests) | Cisplatin/paclitaxel/docetaxel 88% |
| Breast cancer | ER 85337-4, PR 85339-0, HER2 immunohistochemistry 85319-2, FISH 85318-4, TNM stage 21908-9: 35% each | Tamoxifen/anastrozole/letrozole/trastuzumab 36% |
| Colorectal cancer | Fecal occult blood 57905-2, polyp size 33756-8 | Oxaliplatin + leucovorin 48% |

Lab tests the whole population has: blood pressure, BMI 39156-5, hemoglobin 718-7, platelets 777-3, white blood cells 6690-2, smoking status 72166-2.
Liver function ALT 1742-6 / AST 1920-8 / bilirubin 1975-2: about 20% of people have them.

**Completely absent** (rules on these will fall to unobservable):
- eGFR CKD-EPI codes 62238-1, 98979-8 (only MDRD 33914-3)
- HER2 48676-1, ECOG performance status 89247-1, CEA 2039-6, absolute FEV1 20150-9
- Newer diabetes drugs: SGLT2 inhibitors, DPP-4 inhibitors and semaglutide are all absent; liraglutide only in 5 people
- Immunotherapy and targeted drugs: pembrolizumab, nivolumab, osimertinib and pemetrexed are all absent

### Reminders for rule translation

- Use a set of codes for a disease, not just one. Type 2 diabetes: of 1000 people, 122 have related codes, only 72 have 44054006. The other 50 have only codes such as "microalbuminuria due to diabetes".
- Chronic kidney disease has different codes per stage; one person will have stage 1, stage 2, stage 3 in turn. The STOP field tells you when the old stage ended.
- Drug codes are specific dose forms (RxNorm SCD/SBD), not ingredients. When a rule says "metformin", map it to all codes that contain metformin.

## 7. How to get enough people with the focus diseases

Available switches:

| Switch | Parameter | Effect | Cost |
|---|---|---|---|
| Age range | `--ages 40-90` (Synthea's `-a`) | More chronic disease and cancer | Ages are spread evenly over the range, no longer like a real population. Tried `-a 0-140`: living people over 130 years old appeared. **Not recommended** |
| Sex | `--gender F` | More breast cancer | Only suitable for a small separate batch |
| Region | `--state`, `--city` | Very little effect | Changing state mainly changes the population structure |
| Keep module | `--keep-focus rare` (Synthea's `-k`) | Keeps only people who have certain diseases at the end of the simulation | Each kept person requires simulating many people, about 100 times slower; population prevalence is no longer realistic |

`--keep-focus rare` writes a keep module (`keep_rare.json`) in the output directory, with the condition: any of lung cancer, breast cancer, colorectal cancer, COPD, asthma.
Tried with -p 100 (seed 7000): 59 seconds, 170 people exported (74 dead). Of these, lung cancer 20, breast cancer 20, colorectal cancer 26, COPD 82, asthma 29.
4 slots failed (`Failed to produce a matching patient after 1000 attempts` in the log), because the age slot fell on children, and children do not get these diseases. It does not affect the others.

**Recommended approach: combine two batches.**

1. General population `-p 16000`, seed 6893. Prevalence is realistic.
2. Enriched population `-p 3000 --keep-focus rare`, **with a different seed** (7000). The same seed would generate the same people.

When merging, record a `cohort` field for each patient (base / enriched). In the report, prevalence is computed from base only; the trigger rate of experiment 1 is reported separately for the two batches.

## 8. Extrapolating to 10,000 and 20,000 people

Extrapolated from the measured per-person numbers above; not actually run.

| Option | Exported people | Time | CSV | Events |
|---|---|---|---|---|
| General -p 10000 | about 11,400 | about 1.5 minutes | about 2.2 GB | about 11 million |
| General -p 20000 | about 22,700 | about 3 minutes | about 4.3 GB | about 22 million |
| **Recommended: general 16000 + enriched 3000** | about 18,200 + 5,100 = 23,300 | about 2.5 minutes + about 20–30 minutes (the enriched part is extrapolated from the 100-person trial run, not very accurate) | about 3.5 + 1.3 = 4.8 GB | about 17.7 million + 6.2 million = 24 million |
| General -p 20000, whole-life history | about 22,700 | about 4 minutes | about 10.7 GB | about 55 million |

In the recommended option, each disease has roughly (general part using the 5000-person prevalence, enriched part using the 100-person trial run's proportions):

| Disease | General 16000 | Enriched 3000 | Total |
|---|---|---|---|
| Type 2 diabetes | 2,300 | 870 | about 3,150 |
| Hypertension | 4,100 | 1,230 | about 5,350 |
| Chronic kidney disease | 1,550 | 480 | about 2,000 |
| COPD | 480 | 2,460 | about 2,950 |
| Asthma | 480 | 870 | about 1,350 |
| Colorectal cancer | 360 | 780 | about 1,150 |
| Breast cancer | 330 | 600 | about 930 |
| Lung cancer | 170 | 600 | about 770 (about 120 alive) |

For more lung cancer, add another small batch with `--keep-focus lung` (keep only lung cancer).

Recommended settings:

- `years_of_history = 10`. 24 million events are already enough for experiments 1 and 5. If more traffic is needed, change it to 0; the space is still only about 11 GB.
- Threads -1 (all 24 cores). With 5000 people, 16 cores were used on average. If Spark is running at the same time, set `--threads 12`.
- Do not export the billing and imaging tables (script default).
- `-Xmx8g` is enough.
- After the run, convert to Parquet and then delete the CSV, per section 8 of the research plan.

## 9. What is in the data directory

| Directory | Contents |
|---|---|
| `data/synthea/pilot_100/` | 100-person trial run |
| `data/synthea/pilot_1000/` | 1000-person trial run, with `profile.json` and `vocab/` |
| `data/synthea/scale_5000/` | 5000 people, used to measure speed; can also be used for development first |
| `data/synthea/pilot_100_alltables/` | 100 people, all tables exported, used to see how large the billing tables are |
| `data/synthea/pilot_keep_rare_100/` | 100-person enriched trial run |
| `data/synthea/pilot_1000_fullhist/`, `pilot_1000_hist5/` | Only `run_meta.json` kept; the CSV has been deleted |
