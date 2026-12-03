# Synthetic patients: Synthea

How to generate the patient population and turn it into the event table the replay and the stream read. Generated data goes to `data/synthea/`, the jar to `tools/synthea/`; neither is in git. Run everything from the repository root.

## Synthea itself

| Item | Value |
|---|---|
| Version | Synthea v4.0.0 (a fixed release, not the daily `master-branch-latest` build) |
| Download | https://github.com/synthetichealth/synthea/releases/download/v4.0.0/synthea-with-dependencies.jar |
| Place it at | `tools/synthea/synthea-with-dependencies.jar` |
| sha256 | `ed43c20ad40ba5c3bc724503a5af032715fe3c491620b766148e7c2361e6ecc1` (201,164,144 bytes) |
| Java | Java 17 or newer; we use JDK 21. `scripts/gen_synthea.py` uses `--java`, else `SYNTHEA_JAVA`, else `JAVA_HOME/bin/java`, else `java` on PATH. A Java 8 on PATH will not work |

## Generate the population

Our population is two batches: a general population with realistic prevalence, and an enriched batch that keeps only people who end the simulation with lung, breast or colorectal cancer, COPD or asthma, because those are rare in the general batch.

```bash
python scripts/gen_synthea.py generate -p 16000 --threads 12 --out data/synthea/full_base
python scripts/gen_synthea.py generate -p 3000 --seed 7000 --keep-focus rare --threads 12 --out data/synthea/full_enriched
```

| Batch | Exported (alive / dead) | Time | CSV |
|---|---|---|---|
| base, seed 6893 | 18,268 (16,000 / 2,268) | 2 min 42 s | 3.63 GB |
| enriched, seed 7000 | 4,633 (2,913 / 1,720) | 12 min 17 s | 1.27 GB |
| total | 22,901 | about 15 minutes | 4.90 GB |

The enriched batch must use a different seed, or it repeats the same people. Some of its slots fail with `Failed to produce a matching patient after 1000 attempts`; those are age slots that fell on children, who do not get these diseases, and the rest of the run is not affected. Prevalence should be computed on the base batch only.

For a quick trial: `python scripts/gen_synthea.py generate -p 1000 --out data/synthea/pilot_1000`, then `python scripts/gen_synthea.py analyze data/synthea/pilot_1000` for a profile and code vocabulary.

The script fixes these settings:

| Setting | Value | Why |
|---|---|---|
| Seed (`-s`, `-cs`) | 6893 unless `--seed` | same seed, same output |
| Reference date and end date (`-r`, `-e`) | 2026-11-01 | with only `-r` the simulation runs to the current day and results change from day to day |
| Region | Massachusetts | Synthea default |
| `exporter.years_of_history` | 10 | older records are exported only if still active |
| Export | CSV only | |
| Tables not exported | claims, claims_transactions, payer_transitions, imaging_studies, patient_expenses | billing and imaging, unused by the rules and about two thirds of the size |
| Java heap | `-Xmx8g` | |

`-p` counts living people; the dead are exported as well, with full records up to death. Do not use `--only-alive`: most lung cancer and COPD patients die. Each run writes `run_meta.json` and `synthea.log` to its output folder. `--ages` and `--gender` exist, but they make the population unrealistic; we did not use them.

## Build the event table

```bash
docker compose run --rm -e SPARK_DRIVER_MEMORY=5g -e PYTHONPATH=/workspace/src spark \
  python3 jobs/04_build_patient_events.py \
  --cohort base=data/synthea/full_base --cohort enriched=data/synthea/full_enriched --out data/processed
.venv/bin/python -m pytest tests/patients
```

It takes about 9 minutes with `local[8]` (change with `SPARK_MASTER` and `SPARK_DRIVER_MEMORY`). `--out /scratch/<name>` writes to the Docker volume instead of `data/processed`.

| Output | Content |
|---|---|
| `data/processed/patients/` | one row per patient |
| `data/processed/events/phase=<history\|replay>/ym=<YYYY-MM>/` | events, one file per month, sorted by time, patient and event id |
| `data/processed/events/_MANIFEST.json` | row counts, checks, fingerprints, timings |
| `data/processed/vocab/` | the code vocabulary, also as one CSV per group |

The result is 22,901 patients and 26.59M events. The 19.19M events from 2016-11-01 to 2026-11-01 form the replay; the earlier ones are each patient's history at the start. Two runs on the same input give identical output.

## Things to know about the data

- **Time precision.** Encounters, labs, medications and procedures have times to the second. Conditions, birth and death have dates only; a condition takes the start time of its encounter (join on `ENCOUNTER`, not on the date, because encounter times are UTC and condition dates local). Records of one encounter share a timestamp and arrive together as one batch.
- **Codes.** Conditions are SNOMED CT (plus ICD-10, almost all dental), labs mostly LOINC, medications RxNorm dose forms (not ingredients), procedures SNOMED CT and dental CDT. Many condition codes are social findings such as "full-time employment", not diseases.
- **Use code sets, not one code.** Many type 2 diabetes patients carry only a complication code such as "microalbuminuria due to diabetes", not 44054006. Chronic kidney disease has one code per stage, and the `STOP` field shows when a stage ended. A rule on "metformin" must cover every dose form that contains it.
- **What is missing.** No CKD-EPI eGFR (only MDRD, 33914-3), no HER2 48676-1, no ECOG status, no CEA, no absolute FEV1; no SGLT2 or DPP-4 inhibitors or semaglutide; no immunotherapy or targeted cancer drugs. Rules on these become "not in the data".
- **Uneven load.** A few patients, mostly on dialysis, produce far more events than the rest; they dominate the replay traffic.
