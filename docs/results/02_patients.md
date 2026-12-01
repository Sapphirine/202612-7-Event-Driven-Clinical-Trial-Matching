# Patient event table: from Synthea CSV to replayable events

Written 2026-11-24. Code: `jobs/04_build_patient_events.py`, `src/ctm/patients/`, tests `tests/patients/`.
All numbers come from `data/processed/events/_MANIFEST.json` (the job rewrites it on every run).

## 1. Conclusions first

- 22,901 patients in total, 26.59 million events. Of these, 19.19 million (72%) fall in the replay window and are played one by one in time order.
- The replay window is 2016-11-01 to 2026-11-01, 3,652 simulated days. On average 5,254 events per day, from about 372 patients.
- Events are bunched: the same patient in the same second gets 6.5 events on average, and 75% of events belong to a batch of 10 or more. The top 1% of patients produce 13% of events.
- Parquet is 1.42 GB, 30% of the CSV (4.79 GB). The whole job takes about 8–9 minutes.
- All data checks pass. Two runs on the same input give identical output.
- Drug ingredient parsing: of 394 drug codes, 392 parse cleanly and 2 have no strength but still get the right ingredients. None fail.

## 2. Generating patients

Following the recommended approach in section 7 of `docs/setup/03_synthea.md`: two batches, both with 12 threads.

| Batch | Key command options | Patients exported (alive / dead) | Time | CSV |
|---|---|---|---|---|
| base (general population) | `-p 16000`, seed 6893 | 18,268 (16,000 / 2,268) | 2 min 42 s | 3.63 GB |
| enriched | `-p 3000 --seed 7000 --keep-focus rare` | 4,633 (2,913 / 1,720) | 12 min 17 s | 1.27 GB |
| Total | | 22,901 (18,913 / 3,988) | about 15 minutes | 4.90 GB |

- In the enriched batch, 88 slots failed (log: `Failed to produce a matching patient after 1000 attempts`). As in the trial run, these were age slots that fell on children. So there are only 2,912 living patients. The table says 2,913 because 1 person died on 2026-11-05 and counts as alive at the end of the window (see section 4).
- Patients in the enriched batch are older and sicker: 1,358 events per person, versus 1,011 in the base batch.
- The two batches have no duplicate patient IDs (checked).

## 3. Where the output is and what it looks like

| Path | Content |
|---|---|
| `data/processed/patients/` | One row per patient, one Parquet file, sorted by `patient_id` |
| `data/processed/events/phase=<history\|replay>/ym=<YYYY-MM>/part-*.parquet` | Events. One file per month, sorted within the file by `ts, patient_id, event_id` |
| `data/processed/events/_MANIFEST.json` | Row counts, check results, fingerprints, statistics, timings |
| `data/processed/events_sample.jsonl` | The earliest 2,000 events of the replay phase, in Kafka message format |
| `data/processed/vocab/vocab.parquet` | Vocabulary, one file |
| `data/processed/vocab/vocab_{cond,lab,med,proc,enc}.csv` | The same vocabulary split into CSVs by group, for easy viewing |

### Event fields

Field names and types follow the agreed contract, with nothing extra and nothing missing:
`event_id, patient_id, ts, kind, system, code, display, value_num, value_text, unit, encounter_id, phase`.

- `ts` is UTC time to the second (in Parquet it is `timestamp[us, tz=UTC]`).
- `phase` and `ym` are directory names, not stored inside the files. Reading the whole directory with Spark `spark.read.parquet("data/processed/events")` or pyarrow `ds.dataset(..., partitioning="hive")` adds these two columns automatically. Reading a single file directly does not give these two columns. `ym` is a string, for example `"2020-01"`.
- `system` values: conditions `SNOMED` / `ICD10`; labs `LOINC` / `SNOMED` / `SYNTHEA`; drugs `RXNORM`; procedures `SNOMED` / `CDT`; encounters `SNOMED`. For death events, `system` and `code` are both empty and `display` is `Death`.
- Labs have no code-system field, so the system is judged from the shape of the code: codes like `8302-2` are LOINC; pure digits are SNOMED; the rest (codes Synthea made up, such as `QALY`, `DALY`, `QOLS`, `X9999-1`) are recorded as `SYNTHEA`.
- `value_num` has a value only for numeric labs, `value_text` only for text labs. Never both.
- `encounter_id`: for drug-stop and condition-resolved events, it is the encounter of the original row (that is, the encounter at the start).
- `event_id` = sha1(`patient_id|kind|system|code|ts|source-row`). Source row = table name + sha1 of the whole raw row. So as long as the CSV content does not change, a re-run gives the same IDs, independent of row order. If two rows are fully identical, the second one gets a sequence number added and the sha1 is computed again.

### How replay reads the data

Sort by the `ym` directory name and read the files one by one; each file is already sorted. Together they give the global time order, with no further sort needed.
The history part has 1,189 month directories (the earliest in 1916), with a median file size of only 94 KB. Read them all at once at start-up. The replay part has exactly 120 files, each 6–12 MB.

## 4. How times are set (fields with only a date)

Synthea's diagnoses and deaths have only a date, and it is a Massachusetts local date (measured: for encounters at 0–3 o'clock UTC, the diagnosis date is the day before). The other tables are precise to the second.

| Event | How the time is set | What actually happened (full data) |
|---|---|---|
| Condition onset | Use the start time of its encounter, if the encounter's local date and the diagnosis date differ by at most 1 day. Otherwise use 00:00:00Z of the diagnosis date | 7,631 of 828,471 (0.9%) used the latter. These diagnoses point to an old encounter from days to years earlier; using the encounter time would be absurdly early |
| Condition end (STOP has only a date) | Find this patient's first encounter on the STOP day (local date) that is not earlier than the start time, and use its start time. If none is found, use 00:00:00Z of STOP. Then make sure it is not earlier than the start | Of 602,985, 84.4% found an encounter that day; 15.6% used 00:00:00Z |
| Drug stop | STOP is already to the second. If it is earlier than the start, set it equal to the start | 1,491 were earlier than the start |
| End and start in the same second | Move the end 1 second later | Conditions 79,555 (13%); drug stops 471,783 (39%, mostly drugs given once during the encounter) |
| Death | 00:00:00Z of the death date; if the patient's last clinical record is later than that, place it 1 second after that record | 788 of 3,989 people were moved later |
| Cut-off | Drop everything at or after 2026-11-01T00:00:00Z | Removed 3,668 labs, 5 encounters, 1 death |

Why "same second" gets moved 1 second: the agreed sort order is `ts, patient_id, event_id`, and `event_id` is a hash, so its order is random. If start and end fall in the same second, replay might deliver "end" before "start" and the state would be wrong. After the 1-second move, time alone guarantees start comes before end.

Some Synthea quirks:
- Synthea simulates a few days past the end date. Some yearly QALY / DALY / QOLS scores fall in late November; and 1 enriched patient died on 2026-11-05. All of these were dropped. That patient's `death_date` in `patients` is also set to null, because he was still alive at the end of the window.
- About one week after death, Synthea writes a "Death Certification" encounter and a "cause of death" lab. QALY-type scores also continue after death. These rows are kept (they are real rows in the CSV, and the counts must match), so some patients have events after their death event. See section 9.
- When placing the death time, the death-certificate encounter and its lab are ignored, and so are QALY-type scores with no encounter ID.

## 5. Scale

### People

| | Alive | Dead | Total |
|---|---|---|---|
| base | 16,000 | 2,268 | 18,268 |
| enriched | 2,913 | 1,720 | 4,633 |
| Total | 18,913 | 3,988 | 22,901 |

"Dead" means died before 2026-11-01. Of the 3,988 dead, 2,477 died before 2016-11 and appear only in history; 1,511 died inside the replay window.

### Events

| Kind | history | replay | Total |
|---|---|---|---|
| observation (labs, vital signs, questionnaires) | 4,785,773 | 13,219,549 | 18,005,322 |
| procedure | 813,367 | 2,400,421 | 3,213,788 |
| encounter | 480,190 | 938,292 | 1,418,482 |
| medication_start | 468,458 | 821,505 | 1,289,963 |
| medication_stop | 420,682 | 802,944 | 1,223,626 |
| condition_onset | 315,586 | 512,885 | 828,471 |
| condition_resolved | 114,233 | 488,752 | 602,985 |
| death | 2,477 | 1,511 | 3,988 |
| Total | 7,400,766 (27.8%) | 19,185,859 (72.2%) | 26,586,625 |

By batch: base 19,736,014 events, enriched 6,850,611 events.
History is 28%, more than the 16% in the trial run, because drug stops and condition resolutions now also count as events, and the enriched patients are older with more diseases.

### Size and time

| Item | Size |
|---|---|
| All CSV | 4.90 GB |
| The 6 CSV tables used | 4.79 GB |
| Event Parquet | 1.42 GB (history 0.41 GB, replay 1.01 GB), 30% of the CSV |
| Patient Parquet | 0.9 MB |
| Vocabulary | 0.4 MB |

`event_id` is a 40-digit hexadecimal hash that does not compress, and takes 76% of the event Parquet (1.07 GB). All the other columns together are only 0.34 GB.

The job used 8 cores and 5 GB of driver memory. It ran on the full data three times: 477 s, 530 s, 444 s (about 7.5–9 minutes, depending on other jobs running at the same time). In the last run: building tables and writing events 205 s, data checks 128 s, sample, vocabulary and statistics 106 s.

## 6. Replay traffic

### Per simulated day (UTC)

| | Mean | Median | 95th percentile | Max | Min |
|---|---|---|---|---|---|
| Events | 5,254 | 5,150 | 6,470 | 11,521 | 945 |
| Patients with events | 372 | 368 | 448 | 620 | 184 |

None of the 3,652 days is empty. The busiest days are all in April (2026-04-26 is the highest).
By year, 2017–2025 have 1.70 million to 2.05 million events per year, fairly steady (2016 has only 2 months, 2026 only 10 months).

### Per patient

| | Median | 90th percentile | 99th percentile | Max | Share of top 1% of patients |
|---|---|---|---|---|---|
| All events | 621 | 1,958 | 11,483 | 30,510 | 13.3% (229 people) |
| Replay only | 497 | 1,208 | 9,118 | 30,436 | 16.2% |

2,450 people have no events at all in replay (they died before 2016-11). The people with the most events are dialysis patients.

### Arrivals in batches at the same moment

Events of the same patient in the same second count as one batch (replay only):

| Batches | Mean per batch | Median | 90th percentile | 99th percentile | Max |
|---|---|---|---|---|---|
| 2,952,285 | 6.5 events | 2 events | 22 events | 59 events | 102 events |

- Only 5% of events arrive alone. 75% of events are in batches of 10 or more. The reason is that the labs, drugs and diagnoses of one encounter all use the same time.
- Across all patients, replay has 2,854,458 distinct seconds, 6.7 events per second on average, at most 193.

So stream processing should handle the events of the same patient in the same second "batch by batch", not recompute event by event.

## 7. Focus diseases

A disease is identified by "a set of codes" (the code sets are in section 10). "Newly diagnosed" = the disease first appears inside the replay window. "Alive" = still alive on 2026-11-01.

| Disease | base ever had | base alive | base newly diagnosed | enriched ever had | enriched alive | enriched newly diagnosed | Total ever had | Newly diagnosed and alive (total) |
|---|---|---|---|---|---|---|---|---|
| Type 2 diabetes | 2,626 | 1,949 | 801 | 762 | 321 | 175 | 3,388 | 895 |
| Hypertension | 4,088 | 3,229 | 1,067 | 1,230 | 590 | 213 | 5,318 | 1,212 |
| Chronic kidney disease | 1,673 | 1,138 | 583 | 521 | 163 | 143 | 2,194 | 639 |
| Asthma | 471 | 449 | 155 | 996 | 876 | 507 | 1,467 | 657 |
| COPD | 519 | 249 | 110 | 2,058 | 1,264 | 724 | 2,577 | 734 |
| Breast cancer | 310 | 223 | 99 | 769 | 593 | 299 | 1,079 | 344 |
| Colorectal cancer | 339 | 185 | 212 | 517 | 173 | 284 | 856 | 329 |
| Lung cancer | 176 | 32 | 43 | 444 | 71 | 180 | 620 | 91 |

- Enrichment helps a lot: the counts for asthma, COPD and the three cancers all grew 2–4 times.
- Lung cancer is still small: 103 alive in total, and only 91 newly diagnosed in replay and alive.
- Prevalence is computed from base only. For example hypertension 4,088 / 18,268 = 22.4%, type 2 diabetes 14.4%.

## 8. Vocabulary

One row = one (group, code system, code). Shared columns: `display` (the most common wording), `n_patients`, `n_events`, `first_year`, `last_year`. In addition:

- Conditions (cond): `semantic_tag` (the tag in SNOMED's parentheses), `is_disorder`, `focus` (which focus disease it belongs to).
  `is_disorder` rule: for SNOMED, check whether the tag is `(disorder)`; for the few SNOMED wordings without a tag, check whether the text contains a disease word; for ICD-10, everything counts except chapters R, V–Y and Z.
  Result: of 352 SNOMED condition codes, 234 are disorders (206 with the tag, 28 without a tag but with a disease name in the text). The rest are finding 62, situation 22, and so on.
- 301 lab codes: 208 numeric, 93 text. The 7 `SYNTHEA` ones are QALY / DALY / QOLS (almost one per person per year) and fake codes such as `X9999-1/-2`, `99999-10/-11`.
- Labs (lab): `value_type` (numeric / text, by majority), `n_numeric`, `n_text`, the most common `unit`, p1 / p50 / p99 of numeric values (exact quantiles).
- Drugs (med): `ingredients` (ingredients, lowercase array), `ingredient_parse` (ok / no_strength / failed).

### Size, compared with the 5,000-person trial run

| Group | Full data (22,901 people) | 5,000-person trial run (5,687 people) | Extra |
|---|---|---|---|
| cond | 950 (SNOMED 352, ICD-10 598) | 667 (SNOMED 332, ICD-10 335) | Mostly ICD-10 (dental); SNOMED only 20 more |
| lab | 301 (LOINC 289, SNOMED 5, SYNTHEA 7) | 276 (LOINC 264, SNOMED 5, SYNTHEA 7) | +25 |
| med | 394 | 328 | +66 |
| proc | 939 (SNOMED 401, CDT 538) | 797 (SNOMED 371, CDT 426) | Mostly CDT (dental) |
| enc | 63 | 58 | +5 |

With 4 times as many people, SNOMED conditions relevant to our diseases grew by only 20, and LOINC by 25. The vocabulary is close to saturation; the extra codes are mostly dental.

### Drug ingredient parsing

Uses only the drug name text; RxNorm is not downloaded. Method: lowercase, remove brand names in square brackets, split combination drugs (` / `), parse each parenthesis inside a pack `{...}` separately, remove leading prefixes such as "1 ML", "120 ACTUAT", "24 HR", "NDA020503", take the part before the number as the ingredient name, then remove trailing salt names (hydrochloride, sodium, acetate, and so on; but a salt that is itself the drug, such as ferrous sulfate, is kept).

Result: 394 codes, 392 `ok`, 2 `no_strength` (no strength in the drug name; the ingredients are still right), 0 failed:

| Code | Drug name | Parsed ingredients |
|---|---|---|
| 235389 | Mestranol / Norethynodrel | mestranol, norethynodrel |
| 999970 | amlodipine / hydrochlorothiazide / olmesartan Oral Tablet [Tribenzor] | amlodipine, hydrochlorothiazide, olmesartan |

Note: insulin parses to `insulin regular human` and `insulin isophane human`. When a rule says "insulin", match by the prefix `insulin`.

## 9. Data checks

After the job writes its output, it reads the written files back to check them. If any check fails, it exits with an error. All three full runs passed every check (in the first trial run, the check "everyone with a death date has a death event" caught the patient who died on 2026-11-05, which led to the handling in section 4):

| Check | Result |
|---|---|
| Events of each kind + events dropped at the cut-off = rows in the source CSV (condition ends and drug stops count only rows with STOP; deaths count only people with a death date) | All 8 kinds match. The CSV row counts were also checked against the row counts recorded at generation time (`run_meta.json`) |
| No nulls in `patient_id`, `ts`, `kind`, `event_id`; no nulls in `system`, `code` except for deaths | 0 |
| Every event's patient is in `patients`; everyone with a death date has a death event | 0 exceptions |
| `event_id` is unique | 26,586,625 events, 26,586,625 distinct IDs |
| Condition end ≥ onset, drug stop ≥ drug start | 602,985 and 1,223,626 pairs, 0 earlier, 0 in the same second |
| Time range: nothing ≥ 2026-11-01; `phase`, `ym` agree with `ts`; all whole seconds | Earliest 1916-04-27, latest 2026-10-31 23:52:44 |
| Each month directory has exactly one file; within a file, strictly increasing by (ts, patient_id, event_id), never crossing a month | All 1,309 directories pass |
| A second run on the same input gives the same content (row count + sum of row hashes per partition; same for the patient table) | Runs 2 and 3 are each identical to the run before |

Unit tests on the host: `.venv\Scripts\python -m pytest tests/patients`, all 77 pass (3 of them read `data/processed` to check the output format).

### Events after death

The checks do not forbid this case, but it should be known: 9,974 events come after the patient's own death event.

| Source | Events |
|---|---|
| Death-certificate encounter (encounter 308646001) | 3,873 |
| Cause-of-death lab (observation 69453-9) | 3,873 |
| QALY / DALY / QOLS yearly scores | 737 each, 2,211 in total |
| Drug stops, condition resolutions (Synthea writes the stop date of a few drugs a few days after death) | 17 |

The replay side can simply "stop matching a patient after death". Whether to delete these rows from the table directly still needs a decision (see the report).

## 10. Code sets for the focus diseases

Computed automatically from the vocabulary (`src/ctm/patients/focus.py`): SNOMED by text match, and it must be a disorder; ICD-10 by code prefix. The number in parentheses is the patient count in the full data.

| Disease | Codes (patients in full data) |
|---|---|
| Type 2 diabetes | SNOMED 127013003 kidney disease due to diabetes (2,251), 90781000119102 microalbuminuria (1,855), 44054006 type 2 diabetes (1,724), 157141000119108 proteinuria (1,296), 368581000119106 neuropathy (510), 1551000119108 nonproliferative retinopathy (405), 97331000119101 macular oedema (39), 1501000119109 proliferative retinopathy (23), 60951000119105 blindness (3) |
| Hypertension | SNOMED 59621000 essential hypertension (5,318) |
| Chronic kidney disease | SNOMED 431855005 / 431856006 / 433144002 / 431857002 (stages 1–4: 2,023 / 1,708 / 1,140 / 651), 46177005 end stage (356) |
| Asthma | SNOMED 233678006 childhood asthma (1,216), 195967001 asthma (251) |
| COPD | SNOMED 87433001 emphysema (1,452), 185086009 chronic obstructive bronchitis (1,125) |
| Breast cancer | SNOMED 254837009 (1,060); ICD-10 C50.x, 8 codes in total (1–11 people) |
| Colorectal cancer | SNOMED 363406005 (327), 109838007 (287), 94260004 metastasis to colon (121), 93761005 (106); ICD-10 C18.9, C18.0, C19, C20 (2–9 people) |
| Lung cancer | SNOMED 254637007 non-small cell (498), 424132000 non-small cell stage I (498), 254632001 small cell (94), 67811000119102 small cell stage I (94); ICD-10 C34.x, 8 codes in total (1–11 people) |

The full list is in the `focus` column of `vocab.parquet` and in `focus_code_sets` of `_MANIFEST.json`.

Note:
- The type 2 diabetes code with the most patients is 127013003 "kidney disease due to diabetes" (2,251 people), more than 44054006 itself (1,724 people). Its text does not say which type, but Synthea only simulates type 2, so it is included.
- Hypertension has only one code, 59621000.
- Breast, lung and colorectal cancer each have about ten ICD-10 codes, with very few people (1–11 each). C79.81, metastasis to the breast, is not counted as breast cancer.
- "Suspected lung cancer" (situation) and colon polyps are not counted.

## 11. How to re-run

```powershell
# Generate (Java on the host, about 15 minutes)
& "D:\Program Files\python\python.exe" scripts\gen_synthea.py generate -p 16000 --threads 12 --out data/synthea/full_base
& "D:\Program Files\python\python.exe" scripts\gen_synthea.py generate -p 3000 --seed 7000 --keep-focus rare --threads 12 --out data/synthea/full_enriched

# Build the event table (Spark in Docker, about 9 minutes)
docker compose run --rm -e SPARK_DRIVER_MEMORY=5g -e PYTHONPATH=/workspace/src spark `
  python3 jobs/04_build_patient_events.py `
  --cohort base=data/synthea/full_base --cohort enriched=data/synthea/full_enriched --out data/processed

# Unit tests
.venv\Scripts\python -m pytest tests/patients
```

The job defaults to `local[8]` and 5 GB of driver memory, with intermediate results in Docker's `/scratch`. Change these with `SPARK_MASTER` and `SPARK_DRIVER_MEMORY`.
`--out /scratch/xxx` writes the results to the Docker disk for experiments, without touching `data/processed`.
