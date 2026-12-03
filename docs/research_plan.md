# Research plan (detailed version)

Project: Event-Driven Clinical Trial Matching
Course: EECS E6893 Big Data Analytics, Fall 2026
Written on 2026-11-24, following the class proposal of November 13.
Updated the same day with the measured results of layers 0 and 1 (data, runtime environment, models, criterion splitting, patient events, rule format, translation pilot, local replay, spending); later updated with layer 1.5 (rule format v1.1, translator v2, replay v2) and layer 3 (streaming), the web pages, the large-model judging service, asynchronous answers, the full conversion, the full-rule replay (R5), the measurements of the Haiku 5.5 judge (thinking off and thinking on), the team's decisions of November 25, streaming with the full rules and the batch wrap-up channel, as well as streaming over all patients and judging the pairs with ≤2 items left across all patients (2026-11-28), the paid TREC 2021 ranking run (2026-11-29), the registry-wide Experiments 6 and 4 (2026-12-01), and Experiment 2 on the full rule set, the trial update stream including its streaming path, the TREC 2021 scoring analysis and the demo bundle (2026-12-01), and the conversion of the trial-update texts and the Experiment 4 agreement checks and registry subsample labelling (2026-12-02). Measured details are under [setup/](setup/), [results/](results/) and [design/](design/); the numbers there take precedence.

This document answers three things: what software we are actually building, which questions we want to answer, and how each question is measured.
The schedule by date is in [roadmap.md](roadmap.md).

Places marked "proposed, pending team confirmation" are not yet decided; everything else is decided.

---

## 1. In one sentence

Continuously watch the records of about twenty-three thousand synthetic patients. When a patient gets a new record, or a new trial is published, the system updates "who can join which trial", and it re-checks only the few eligibility criteria that the new information affects.

## 2. What we deliver in the end

| Deliverable | Content |
|---|---|
| Offline pipeline | Spark reads all trials, splits criteria, computes statistics; a large model translates the criteria of the focus diseases into rules; build the index |
| Online pipeline | Kafka replays patient records and trial updates; Spark Structured Streaming finds the affected criteria and re-checks them; results are written to PostgreSQL |
| Large-model service | Rules are evaluated first. The text criteria that rules cannot decide go in bulk to Haiku 5.5 (thinking on); answers that would rule a patient out are reviewed by Sonnet 5.5, and another share is reviewed at random; the local model is kept for the online path and the three-way comparison. With caching, and with call and cost records |
| Web pages | Dashboard, patient page, query page. Each (patient, trial) is shown as "ruled out" (at least one criterion not met) or "candidate, N items left to confirm", with the items left to confirm split by kind: waiting for the large model, only a human can confirm, not in the data, the part a rule cannot query, rule evaluated to "unknown". "Fully eligible" will be rare (see 4.6). The demo shows how one trial's candidate list changes month by month |
| Experiments | Numbers and figures for six experiments (see section 6) |
| Report, code, video | Due December 18 |

## 3. Numbers measured today (2026-11-24)

The estimates in the proposal are replaced by the measured numbers below.

### 3.1 Trial registry

The whole registry is downloaded (details in [setup/01_data.md](setup/01_data.md)).

| Item | Value |
|---|---|
| Total trials | 613,368 |
| Archive | 2.80 GB |
| After splitting into 100 JSON lines parts | 10.63 GB, on average 17.3 KB per record |
| Trials with eligibility criteria text | 612,288 |
| Eligibility criteria split out | **7,464,625 criteria**, on average 12.2 per trial; inclusion 41.5%, exclusion 57.8%, unclear 0.7% |
| Distinct texts among them | **5,098,129** (by hash after normalization); deduplicating exactly identical texts saves only about one third |
| Trials currently recruiting | 65,372 |
| Snapshot data date | 2026-11-24 |
| Trials updated per working day | About 900 to 1,600 (1,166 on November 23, 1,625 on the 24th) |
| Trials newly registered per working day | About 150 to 270 |

**The real trial update stream counts from 2026-11-25.** The updates of the 23rd and the 24th are all already contained in the snapshot (compared record by record).

**How criteria are split** (details in [results/01_registry.md](results/01_registry.md)): one row per top-level item; indented sub-items stay in their parent item. The layer 0 estimate of about 7.9 million, based on "lines starting with a bullet", also counted sub-items as separate rows, so it is higher than the 7.46 million here. Splitting the whole registry takes about 1 minute in Spark.

How accurate the split is:

| Check | Result |
|---|---|
| The 1,007 criterion texts in the TrialGPT labels | 90.3% are exactly identical to one of our rows, 8.5% are contained in one of our rows (mostly sub-items merged into the parent item, on purpose), 98.8% in total; of the 995 matched, 994 agree on direction (inclusion/exclusion) |
| 3,000 random TREC trials (2021 texts) | 96.5% of their items match or are contained |
| Manual inspection of 30 random trials | 27 have correct boundaries and direction on every row; direction is correct for all 30. The 3 wrong ones: an old cancer format with a whole section on one line that cannot be split, an explanatory paragraph taken as a criterion, boilerplate taken as a criterion |

**Number of trials per disease.** The table below uses two counting methods, and the numbers differ a lot:

- Loose: recruiting trials found by searching the disease name in the ClinicalTrials.gov API (2026-11-24, the numbers in the first version of the plan). The search also pulls in synonyms and related diseases; used only to show scale.
- Strict: only interventional trials with status RECRUITING whose `conditions` text or official MeSH terms clearly match the disease (rules in section 6 of results/01). **The translation scope and costs below all use the strict method.**

The split into three tiers is **proposed, pending team confirmation**:

| Disease | Loose search | Strict: trials | Strict: criterion rows | Strict: distinct texts | Proposed tier | Why |
|---|---|---|---|---|---|---|
| Type 2 diabetes | 1,977 (searching "diabetes") | 604 | 9,539 | 8,562 | Primary | Many patients in Synthea, lab tests and medications complete |
| Hypertension | 1,200 | 379 | 5,149 | 4,742 | Primary | Same as above |
| Chronic kidney disease | 578 | 385 | 6,154 | 5,751 | Primary | Same as above |
| Asthma | 376 | 236 | 3,583 | 3,258 | Secondary | Few patients in base; topped up by the enriched population |
| COPD | 453 | 303 | 4,469 | 4,125 | Secondary | Same as above |
| Breast cancer | 2,452 | 1,805 | 34,216 | 29,708 | Sample only | Most of the new drugs and markers the trials require are missing |
| Colorectal cancer | 1,571 | 1,192 | 23,648 | 20,688 | Sample only | Same as above |
| Lung cancer | 2,339 | 1,694 | 35,187 | 30,245 | Sample only | New drugs and genetic markers are missing; only about 100 living lung cancer patients |
| **First five combined** | | **1,795** | **27,331** | **24,433** | | A trial may belong to several diseases; it is counted once in the totals |
| **All eight combined** | | **6,042** | **111,569** | **94,249** | | |

- The first five (primary + secondary) are all translated into rules and enter matching.
- For the three cancers, only a sample of trials is translated, used only for the statistics of Experiment 4. **We decided this on 2026-11-24 (option A, see 8.1).**
- Among the cancers there are quite a few "basket trials" that enroll several solid tumors at once; they count toward all three cancers.

### 3.2 Synthetic patients

Generated with Synthea 4.0.0 (details in [setup/03_synthea.md](setup/03_synthea.md)). The main population is generated and converted into an event table (details in [results/02_patients.md](results/02_patients.md)).

| Population | How generated | Patients (including deceased) | CSV | Events | Used for |
|---|---|---|---|---|---|
| Main population (generated) | base: 16,000 regular, seed 6893; enriched: 3,000 extra, keeping only people with asthma, COPD or one of the three cancers, seed 7000 | **22,901** (base 18,268 + enriched 4,633; of these, 3,988 died before 2026-11-01) | 4.90 GB | **26,586,625**; events Parquet 1.42 GB | Experiments 1, 2, web demo |
| Throughput test population (planned, not generated) | 100,000 regular, generated separately | About 110,000 | About 22 GB (estimate) | Over 100 million (estimate) | Experiment 5 only; replaced by copies of the main population under new ids (load-test data only, see Experiment 5) |

- The reference date is fixed at 2026-11-01, exporting 10 years of history.
- Records before 2016-11-01 are treated as "history at the start" and loaded in one go: 7.4 million (28%). Records from 2016-11-01 to 2026-11-01 are replayed one by one in time order: **19.19 million (72%)**. Here stopping a medication and recovering from an illness also count as events, so the share of history is higher than the 16% in the trial run.
- The replay window is 3,652 simulated days, on average 5,254 events per day, from about 372 patients; the busiest day has 11,521 events, and no day is empty.
- Events arrive in bursts: the same patient has on average 6.5 events in the same second, and 75% of events are in a burst of 10 or more (the lab tests, medications and diagnoses of one encounter share one timestamp). So processing the stream "per burst" fits better than one event at a time.
- The top 1% of patients produce 13% of events; the most are dialysis patients.
- Each patient has a `cohort` field (base / enriched). Prevalence is computed on base only; the trigger rates of Experiment 1 are reported separately for the two groups.
- Deceased patients are kept. Their records before death are replayed as usual. After death Synthea still writes about 10,000 records (death certificate encounters, annual scores); the replay side treats them as "no more matching after death".

Patients per disease (disease decided by a code set; "newly diagnosed" = first appears in the replay window):

| Disease | base ever | base alive | enriched ever | enriched alive | Total ever | Newly diagnosed in replay and alive |
|---|---|---|---|---|---|---|
| Type 2 diabetes | 2,626 | 1,949 | 762 | 321 | 3,388 | 895 |
| Hypertension | 4,088 | 3,229 | 1,230 | 590 | 5,318 | 1,212 |
| Chronic kidney disease | 1,673 | 1,138 | 521 | 163 | 2,194 | 639 |
| Asthma | 471 | 449 | 996 | 876 | 1,467 | 657 |
| COPD | 519 | 249 | 2,058 | 1,264 | 2,577 | 734 |
| Breast cancer | 310 | 223 | 769 | 593 | 1,079 | 344 |
| Colorectal cancer | 339 | 185 | 517 | 173 | 856 | 329 |
| Lung cancer | 176 | 32 | 444 | 71 | 620 | 91 |

Enrichment multiplied the counts for asthma, COPD and the three cancers by 2 to 4. Lung cancer is still small: 103 living patients in total.

### 3.3 Evaluation data

| Data | Content | Note |
|---|---|---|
| TrialGPT per-criterion expert labels | 1,015 criteria, 53 patients, 103 trials | Patients come from the older SIGIR 2016 patient set, **not TREC** |
| TREC 2021 | 75 patients, 35,832 labels | The ranking evaluation uses the 2021 trial texts bundled with the evaluation package, **not today's trial registry** |
| TREC 2022 | 50 patients, 35,394 labels | Backup |

### 3.4 3V

| | Content |
|---|---|
| Volume | Trial registry 10.6 GB, 7.46 million eligibility criteria; patient record events 26.59 million in the main population, over 100 million for the throughput test |
| Velocity | About 900 to 1,600 trials updated per working day; patient records replayed in time order, at original speed on average 5,254 per simulated day, with adjustable speed; Experiment 5 speeds up step by step until it breaks |
| Variety | Trials are nested JSON plus free text; patient records are coded tables (SNOMED CT, LOINC, RxNorm); TREC patients are a paragraph of text |

The proposal's claim of "tens of GB of synthetic patient records" is wrong: the main population CSV is only 4.9 GB, and 1.42 GB after converting to Parquet. Volume is shown mainly by the trial registry and the event counts.

## 4. System design

### 4.1 How data flows

```
Offline, run once
  Trial registry JSON ──Spark──> trial table, criteria table (Parquet)
  Criteria table ──large model──> rules (focus diseases)
  Rules ──> dependency index: data type and code → criteria that use it

Online, always running
  Record events ──Kafka──> Spark Streaming ──index lookup──> affected criteria
  Trial updates ──Kafka──┘                                   │
                                                             ├─ rule: evaluate directly
                                                             └─ text: Haiku → (those that would rule out) Sonnet review
                                                             ↓
                                       PostgreSQL: record facts, criterion state, match state, run metrics
                                                             ↓
                                       FastAPI + web pages
```

### 4.1a Streaming: the finished design (layer 3)

Kafka → Spark Structured Streaming → PostgreSQL runs end to end; details in [results/05_streaming.md](results/05_streaming.md). The matching logic is unchanged; for each patient the stream calls layer 1's "one step per patient" (`patient_step`).

**The result first**: the streaming results are identical, row by row, to the offline replay (R4). Both 1,000 patients (with two forced interruptions midway) and all 22,901 patients were compared, with 0 differences.

| Question | Decision | Why |
|---|---|---|
| How many partitions for `patient-events` | **1** | Spark's watermark is global and takes the **maximum** event time seen across partitions. When the topic has a large backlog, each batch reads from each partition in proportion to record counts, so the simulated times read from different partitions drift apart. With ten years compressed into a few minutes of replay, the drift is months: simulation shows that 4 partitions need a watermark delay of 93–182 days and 32 partitions need 219–1,237 days, or normal events are dropped as late. One partition is one time-ordered log, so the watermark is exact |
| Where parallelism comes from | Not from Kafka partitions | Spark splits this one partition into several read tasks; each patient's computation runs in parallel in the shuffle partitions of the stateful operator. The replayer writes about 130,000 events per second, much faster than the stream processing, so one partition is enough |
| Per-patient state | Stateful operator (state API v2, `transformWithState`), one JSON state per patient, stored in RocksDB | Maps one to one to layer 1's pure function; works even when the state is larger than memory; with the JSON compressed by zlib, it is faster overall as the state grows |
| Timers | One event-time timer per patient, set at the next change time given by the engine | The engine fires at the exact times one by one; the timer only decides "when to write out", and does not affect the results |
| Watermark delay | 1 second | Spark treats everything with "event time ≤ the previous batch's watermark" as late (equal counts too). With a delay of 0, if a same-second burst is split and an empty batch runs in between, the second half is dropped. The only cost of 1 second is that time-driven changes are written out 1 simulated second later |
| A same-second burst split across micro-batches | Every message carries `burst_n` (how many events are in this burst); incomplete bursts are kept in state and computed once complete | Guarantees the engine always sees a complete burst, the same as offline "per batch" |
| Database writes | One transaction per micro-batch: first delete the rows this batch wrote before, then write; each pair's state uses upsert | Results do not change when Spark reruns the same batch (idempotent). The acceptance test deliberately exits when "the database has committed but Spark has not recorded it"; the rerun replaced 3,860 rows and the results did not change |
| Initial state | Computed first in batch (38 seconds for all patients) and loaded into the stream as the initial state | Same function as the initial load of the offline replay; sending the 7.4 million history records through the stream as well would take several minutes more, and would need an extra "record only, do not compute" mode |
| Large model | Every time it needs to ask, write a row to `judge_requests` (with a hash of the dependent facts) and store the facts view in `judge_tasks`; answers come back asynchronously (see 4.1c) | The engine never waits for the model |
| Data the web pages need | One summary per pair (state, items left, items left to confirm by kind, the criterion that ruled it out); no JSON state stored | About 0.3 GB for all patients; the web pages just query one table, with no engine attached |

### 4.1b Web pages: the finished part

Built on 2026-11-24, ahead of plan. Details in [results/08_web.md](results/08_web.md).

| Item | Content |
|---|---|
| Service | Read-only FastAPI, bound only to 127.0.0.1:8893. The database connection is set to read-only, with a 5-second statement timeout. Which schema is read is a setting (the `web_dev` snapshot for development; the demo can read directly the tables the stream is writing) |
| Dashboard | Simulated clock, throughput, latency, pair counts per state, changes in the most recent simulated month, the latest state changes (stating which record caused them). Polls every 2 seconds; uses a cache when there is no new batch |
| Patient page | Records per month, key moments, each trial "ruled out" or "candidate, N items left to confirm". Ruled-out pairs show evidence: which value, at what time, the threshold it was compared against |
| Query page | Trial list and details (candidate patients, candidates per month, how many pairs each criterion ruled out), plus trial registry statistics (upper age limits, pilot conversion, full replay) |
| Speed | Measured on the real streaming results for all 22,901 patients (3 simulated years run at demo speed, 580,000 state changes, 134,000 pairs, answers from the stub): apart from the dashboard's first computation at 173 milliseconds, every call is within 50 milliseconds at the 95th percentile, 66 milliseconds at most. On the 1,000-patient data, patient detail is 83 milliseconds at the 95th percentile, the rest within 60 milliseconds |

To state honestly:

- **The dashboard's auto-refresh has not yet been watched while streaming is actually running.** It has only unit tests; the script meant to simulate a live replay was not run, because it needs to create a temporary schema.
- **The model answers now visible on the pages come from a stub (`stub-v1`), not a real large model.** Every stub answer and every change it caused carries a prominent "TEST ANSWER · NOT A MODEL" mark, and every page has a yellow warning bar at the top.
- The event table for all 22,901 patients was not loaded into the database (about 9 GB); the patient page is currently complete only for the 1,000 patients whose events are loaded.
- "Paste a free-text case description and match it on the spot" is not done yet; the current query page queries by trial.

### 4.1c Large-model judging service and asynchronous answers: the finished part

Built on 2026-11-24. Details in [results/06_judging.md](results/06_judging.md) and [results/07_async_judging.md](results/07_async_judging.md).

**The description of the design must change.** The proposal said "the local model judges first, and goes to the cloud when the local model is unsure". The data does not support this: the local model's most common error is saying "not met" when the answer is "unknown", and in those cases its confidence and logprob are close to the maximum, so no confidence threshold catches them (see Experiment 3).

On 2026-11-25 we also measured Haiku 5.5 (see Experiment 3). The current description is:

- Rules are evaluated first;
- The bulk of text criteria go to **Haiku 5.5**, configured with **thinking on (adaptive), effort low**;
- **Sonnet 5.5 does only a small share**: a random sample for auditing, plus reviewing the answers that would rule a patient out (inclusion criterion "not met", exclusion criterion "met") among the pairs closest to confirmation, because this kind of error has the largest consequence;
- The local model is kept for the online path and the three-way comparison, not for bulk processing; conclusions from local answers alone are not reported as "correct".

**We decided on 2026-11-25**:

- The cloud spending cap for the whole project is **US$60**;
- Haiku does the bulk of judging, Sonnet only a small share (a random audit sample, plus answers that would rule a patient out among the pairs closest to confirmation);
- Judging all patients and trials is not a goal, and the proposal never promised it.

**Judging service** (`src/ctm/judge/`): cache → when there is no relevant record at all, answer directly by rule (exclusion criterion "not met", inclusion criterion "unknown"; identical to the cloud's answers on 164 criteria) → first-tier model (local qwen3 or cloud Haiku, selectable) → review by cloud Sonnet per the rules above. Every call is recorded in the ledger, and there is a spending cap. The answer cache key includes the service configuration (which local model, which cloud model, escalation rules, shortcuts), so answers from different models are never mixed.

**How answers get back into the stream**:

| Question | Approach |
|---|---|
| Does the engine wait for the model | No. A text criterion without an answer is "unknown" (waiting for the model), and a request is sent at the same time; the same criterion with the same set of facts is asked only once |
| Which path answers take | The same topic and the same key (patient) as events, without an event time, so they **never advance the watermark** and are never dropped as late |
| Answer arrives late and the record has changed | The answer carries the hash of the facts at the time of asking; if it differs from the current one, the answer is dropped and recorded as "stale" |
| Bridge (`jobs/11_judge_bridge.py`) | The judge is swappable; only the latest request per (patient, criterion) is answered, older ones are marked "superseded" and not judged; pairs closest to "eligible" are answered first; an hourly cap can be set |

**Verified** (**every answer-related number below comes from the stub judge `stub-v1`, not a model**. The stub's verdict depends only on the criterion and the facts hash, not on the patient's real situation):

- Engine plus answers = recomputing from scratch: 1,000 patients, answer delays of 0 and 7 days, 0 disagreements; all patients (5% sampled) also 0. Without answers everything is as before (R4 at full scale identical item by item).
- Streaming = offline fed the same answers: 1,000 patients, four interruptions midway (hard exit after the stream wrote to the database, `docker kill`, the bridge crashing twice); state changes 74,626 / 74,626, every final pair 7,705 / 7,705, all counts identical.
- All patients rerun with the default watermark delay of 1 second (without answers): fully identical to offline R4 (687,859 state changes, 186,367 pairs). This fills the gap that the earlier full-scale comparison only used a delay of 0. This run took 813 seconds versus 648 seconds last time, about 20% slower; the cause was not investigated.
- Demo speed (all patients, one simulated month in about 10 seconds, stub judge): from request sent to answer taking effect, median 10 seconds, 95th percentile 65 seconds; event-to-result latency median went from 1.8 seconds to 7.2 seconds; 26% of answers were already stale on arrival.
- With stub answers, the number of requests fell by about one third (an answer of "not met" rules a pair out, and the cascade then stops asking the rest). **This depends entirely on the share of answers the stub gives; it is not a result.**

### 4.1d Trial update stream: consumer logic and streaming path done (2026-12-01)

Details in [results/19_trial_updates.md](results/19_trial_updates.md); code in `src/ctm/trialupd/` and `jobs/13_trial_updates.py`.

| Part | Design |
|---|---|
| Input | Each day's changed studies from the registry API (`scripts/fetch_trial_updates.py`), one `trial-updates` message per study (key = trial id) |
| Trial version | Scope as the full conversion (interventional, recruiting, one of the five diseases, at least one criterion); a hash over the gate fields and the criterion records. Outcomes: new, changed, same as the base rule set, unchanged, left scope, out of scope, superseded (only the last message per trial in a micro-batch counts) |
| Rules of a criterion | Base rule set (same id and text) → conversion cache (same text) → "not yet converted" (a text criterion that is always pending, counted per pair). No model is called |
| Patient state | Every patient's state at one simulated time, 2026-11-01 (the end of the replay window), built once as a snapshot; the candidate gate is checked first, the full state decoded only for admitted patients |
| Output | PostgreSQL, own schema: trial versions, their criteria, pair results, pair changes (new / changed / removed), a per-message log; one transaction per micro-batch, a committed batch id is never written again |

**Measured on the host, in-memory store (not through Kafka, Spark or PostgreSQL):**

- Real updates of 2026-11-25 to 11-30: 3,561 trials, 35 in-scope versions (26 same as the base rule set, 2 changed, 7 new), 2 trials left the scope. Of 552 criteria, 424 come from the base rule set, 24 from the conversion cache and 104 are not yet converted; none of the 9 new or changed trials could be matched completely without a new conversion. The count before the run said about US$0.09 (pessimistic 0.11) to convert the 104 texts.
- Correctness: the consumer's pairs equal a from-scratch evaluation of the same versions, 0 differences, at 1,000 and at 22,901 patients (53,341 pairs for 11-25 to 11-30; 60,657 for 11-23 and 11-24 plus three constructed edits of real trials). Replaying a day and re-running a committed batch id change nothing.
- Cost at 22,901 patients: about 4 minutes for the snapshot, 6.6 to 19.1 seconds per batch of 3 to 25 evaluated versions, peak 4.11 to 4.14 GB.

**Measured on the streaming path, Kafka → Spark Structured Streaming → PostgreSQL** (2026-12-01, section 6b of results/19), on the real update days 2026-11-23 to 11-30 plus the three constructed edits:

- Correctness: 5,075 pairs at 1,000 patients and 112,049 at 22,901 patients, equal to the from-scratch reference (0 differences, 0 versions differing).
- Crash and restart: a hard kill before the database commit and one after it leave the same tables as an uninterrupted run (the committed batch is found in `tu_batches` and not written again); a replayed day changes nothing.
- Latency at 22,901 patients: one day's updates (998 messages, 14 trial versions) went from message to committed rows in 8.2 seconds, of which 6.1 seconds is the evaluation on 8 cores; the Spark snapshot of all patients takes 86 seconds.
**Conversion of the 104 outstanding texts** (2026-12-02, section 7 of results/19, paid): one batch of 13 requests plus 1 repair, 104 written, US$0.17317 (translation ledger 24.27829 → 24.45145). 41 rule (32 full, 9 partial), 20 text, 22 unobservable, 18 human, 3 not_patient. All 35 in-scope trials of 2026-11-25 to 11-30 are now fully matchable (before: 26); 0 texts not yet converted. Reruns: 0 differences against the from-scratch reference on the host at 1,000 patients (2,373 pairs) and 22,901 patients (53,341 pairs), and on the streaming path at 1,000 patients (5,075 pairs). The full-scale streaming run, the crash/restart test and the live latency run were not repeated with the converted rules. The cost was above the count because a repair sent outside the batch pays a full prompt-cache write of its own (US$0.056 for one text), on top of the batch's own cache write, neither of which the per-text average contained.

Updated trials are not part of the per-patient stateful operator (limits in section 10).

### 4.2 What a rule looks like (format v1.1, implemented)

Layer 1 first built v1; layer 1.5 changed it to v1.1 based on the problems found in the translation pilot. The format and the matching core are written and tested; details in [design/rule_format.md](design/rule_format.md). The core code uses only the Python standard library and can be placed as is into Spark tasks and the web backend.

**One record per criterion.** Main fields: `criterion_id` (e.g. `NCT01234567:inc:3`), the original `text`, the category `status`, the expression `expr` (only for the `rule` category). Which data it depends on and whether it is time-dependent are computed by code from the expression; the large model does not fill these in.

Example: "HbA1c 7% to 10% within the past 6 months"

```json
{"criterion_id": "NCT00000001:inc:2", "text": "HbA1c 7-10% within 6 months", "status": "rule",
 "expr": {"type": "lab", "concept": "Hemoglobin A1c", "codes": ["LOINC:4548-4"],
          "select": "latest", "lookback_days": 180, "min": 7, "max": 10, "unit": "%"}}
```

**The most important convention: the expression states only what the original text says, whether it is inclusion or exclusion.** The expression for "Exclusion: currently using insulin" is just "currently using insulin"; negation is done uniformly at the trial level.

**An expression is made of three kinds of logic nodes and six kinds of atoms:**

| Kind | Which | Notes |
|---|---|---|
| Logic | `and`, `or`, `not` | Strict inequalities are written with `not`, e.g. "eGFR < 30" = `not(eGFR ≥ 30)`. At most 8 levels and 64 nodes |
| Age, sex | `age` (whole years, inclusive bounds), `sex` | Computed by completed years |
| Diagnosis | `condition` | States: present now / present within the window / newly diagnosed within the window; can add "has had it for at least N days" |
| Medication | `medication` | States: currently using / used within the window / newly prescribed within the window |
| Procedure | `procedure` | Done within the window |
| Lab tests and observations | `lab` | Select the latest / any / minimum / maximum value; compare a numeric range (unit required), compare text, or "any result is enough" |

**v1.1 added these** (layer 1.5):

| What was added | What it solves |
|---|---|
| Strict inequalities `min_exclusive` / `max_exclusive` | No more need to write `not` or decimals like 69.99 |
| Count `min_count` | "At least 2 hospitalizations in the past year" |
| "Earliest occurrence at least N days ago" `first_before_days` | "On maintenance dialysis for at least 3 months" |
| Encounter atom `encounter` | Inpatient, emergency, outpatient |
| Per-atom setting for how to treat missing data, `if_missing` | "Has had an HIV diagnosis or a positive HIV test": no test record counts as "no", instead of almost everything being "unknown" |
| Age by month; race, ethnicity | "6 months to 2 years", "Black" |
| `opaque` atom | When a criterion lists several things and one of them cannot be queried, the one that cannot be queried is written as `opaque` (always "unknown") and must not be silently deleted. A rule containing `opaque` is called a "partial rule" |
| New category `human` | Things only a human can confirm: willingness, ability to comply, informed consent, language, investigator judgment, life expectancy. Never sent to the large model |

So the categories went from four to five: rule (full or partial), text, unobservable, human, not_patient. The engine also gained two things: the cascade (`lazy_text`, see Experiment 1) and "stop tracking a patient after death".

**Codes are always a set, never a single code.** This was decided after measuring on Synthea:

- The same disease is written as several codes. In the full patient population, "kidney disease caused by diabetes" 127013003 has 2,251 patients, more than type 2 diabetes itself, 44054006 (1,724 patients). So "type 2 diabetes" has to map to a set of 9 diagnosis codes. When codes in a set appear one after another, their time spans are joined.
- Chronic kidney disease has different codes by stage, and one person may have stage 1, stage 2 and stage 3 in turn.
- Drug codes are specific product formulations (RxNorm product-level codes), not ingredients. A rule that says "metformin" has to map to all product codes that contain metformin. The event table already parses the ingredients from the drug names (all 394 drug codes parsed successfully). Insulin is matched by the prefix `insulin`.

**Four categories:**

| Category | Meaning | How it is handled at run time |
|---|---|---|
| rule | Can be written as an expression, and the records have the matching data | Evaluate directly |
| text | The format cannot express it, or it is too vague | The large model reads the original text; at translation time it is given a set of coarse dependency keys (e.g. "any diagnosis"), and it is asked again only when that data changes |
| unobservable | Understandable, but the synthetic records have no such data (see 4.5) | Always "unknown" |
| not_patient | Not about the patient, e.g. "the study site must have some equipment" | Skipped |

**Three-valued logic.** Every node's result is one of "met", "not met", "unknown". For `and`, one "not met" makes it "not met", otherwise one "unknown" makes it "unknown"; `or` is the reverse; `not` leaves "unknown" unchanged.

**How missing data is treated** (default approach; can be swapped as an experiment parameter):

| Case | Default result |
|---|---|
| No record of this diagnosis, medication or procedure | Not met (no record is treated as absent) |
| A lab test that needs a numeric or text comparison has no result within the window | Unknown (not tested does not mean normal) |
| Lab unit does not match or is missing | Unknown (units are only compared, not converted) |
| Date of birth or sex unknown | Unknown |

**Trial level:** an inclusion criterion that is not met, or an exclusion criterion that is met, is a "failure"; a result of "unknown" is "pending"; a criterion whose inclusion/exclusion direction is unclear is always pending. Any failure → not eligible; no failure but some pending → possibly eligible; all passed → eligible. After a patient dies, all trials are not eligible. `failures + pending = 1` gives the list of "only one item away from eligible".
The external wording (web pages and demo) is fixed: a pair is either "ruled out" (at least one criterion not met) or "candidate, N items left to confirm". The items left to confirm are split by kind: waiting for the large model, only a human can confirm, not in the data, the part a rule cannot query, rule evaluated to "unknown".

What it looks like at the end of the R4 replay (2026-11-01, 156,857 pairs):

| | Pairs |
|---|---|
| Ruled out | 79,896 |
| Candidate | 76,961 |
| Of which nothing left to confirm | 2,266 |
| 1 item left | 4,825 (half of them have only one "only a human can confirm" item left) |
| 2 items left | 5,776 |
| 3 or more items left | 64,094 |

Items left to confirm among candidates: waiting for the large model 182,000, only a human can confirm 171,000, not in the data 209,000, the part a rule cannot query 62,000, rule evaluated to "unknown" 13,000. A typical trial (the one with the median candidate count) went from 130 candidates at the start of the replay to 463 at the end, with changes in 118 of 119 months. The demo uses this kind of month-by-month candidate list.

**Timers.** On every evaluation, each atom also reports "if no new event comes, the earliest moment it could change": a birthday, a lab result leaving the window, a stopped drug reaching the window length, a diagnosis reaching its minimum days, and so on. Then the whole expression is re-evaluated moment by moment from that point on until the result really changes, so what it gives is the exact change time, not just a lower bound. It is re-evaluated when the time comes.

**What the format cannot express (goes to text):** times measured from another event ("at least 4 weeks after the last chemotherapy"), counts ("at least 2 hospitalizations in one year"), trends ("eGFR fell by more than 25% within one year"), values that need unit conversion or must be computed (e.g. BMI from height and weight), dose and course of treatment, ages in months or weeks, the future and willingness ("able to comply with follow-up"), the investigator's subjective judgment.

**Measured (2026-11-24):**

| Item | Result |
|---|---|
| Unit tests | 278 in total across rules, state and matching, all pass |
| Random comparison | Random rules, random event streams (same-second bursts, duplicates, late events, deaths); every 100 events the incremental engine is compared with full recomputation from scratch: fully consistent |
| Timers turned off | The same random test shows over a thousand disagreements, **all on time-dependent rules**; rules without time remain fully consistent |
| Speed (single thread, 300 patients, 728,000 events, 13 criteria) | Incremental engine about 170,000 events/second, 75,000 criterion evaluations; re-check everything about 55,000 events/second, 1.32 million criterion evaluations |
| Patient state | Stored as JSON, median 48 KB, maximum 1.3 MB (dialysis patient) |

### 4.3 Five design points added after the proposal

These five points were found to be necessary during the detailed planning; they are also the main content of the methods section of the report.

**1. Time makes results change on their own.**
"Age ≥ 65" changes on a birthday; "no insulin in the past 6 months" changes once 6 months have passed. In neither case does a new record come in. Approach: every time such a rule is evaluated, also compute the earliest day its result can change, register a timer, and re-check when it expires. In Experiment 2 these rules are reported separately.

**2. Medical terms in criteria must match the codes in the records.**
A criterion says "type 2 diabetes"; the record has SNOMED code 44054006 and a few complication codes. Approach: first list every code that appears in the synthetic records as a vocabulary, and when translating rules have the large model pick a set of codes from this vocabulary. Anything it cannot pick goes to unobservable. The main population's vocabulary is computed: 950 diagnoses (SNOMED 352), 301 lab tests, 394 drugs, 939 procedures. Compared with the 5,000-patient trial run, there are 4 times as many patients, but only 20 more relevant SNOMED diagnoses and 25 more LOINC codes; the extras are mainly dental codes. The vocabulary is close to saturated.

**3. Candidate gate first, then detailed check.**
Not every patient needs to be checked criterion by criterion against thousands of trials. First filter coarsely by disease, age and sex; only "patient-trial pairs" that pass this cheap check (the candidate gate) get per-criterion state. The candidate gate is itself a rule and is also attached to the index.

**4. Baselines do not really spend money.**
If "re-check everything on every new record" really called the large model, the cost would be very high. Approach: all approaches run on the same event log; the baselines only record "how many calls would be needed"; in addition, a small share is run for real to verify the count is correct.

**5. Replay times must be unified.**
Synthea's diagnosis table has only dates, no times; lab tests, medications, procedures and encounters are precise to the second. Approach (implemented): a diagnosis uses the start time of its encounter (joined by the `ENCOUNTER` field, not by date, because encounter times are UTC while diagnosis dates are local dates). A few diagnoses point to an old encounter days to years earlier (0.9%); these use 00:00 on the diagnosis date instead. When an end falls in the same second as a start, the end is moved 1 second later, so the replay has start before end. Records from the same encounter have exactly the same timestamp and arrive as one burst during replay.

### 4.4 Technology choices

Already decided, installed and tested in layer 0 (details in [setup/02_runtime.md](setup/02_runtime.md) and [setup/04_models.md](setup/04_models.md)).

| Stage | What we use | Notes |
|---|---|---|
| Batch processing | PySpark 4.2.1, **running in a Docker container**, 24 cores | Spark on native Windows cannot write Parquet: it needs `winutils.exe`, which Apache does not provide officially and is only available as a third-party file, so we do not use it |
| Message queue | Kafka 4.3.2, single node, running in Docker | Reached from Windows at `127.0.0.1:9092` |
| Stream processing | Spark Structured Streaming, same container | Each micro-batch: index lookup, rule evaluation, database write. Restarts from the checkpoint after a stop; tested to not write duplicates |
| Database | PostgreSQL 18.7, running in Docker | Local port **5434** (5432 and 5433 are taken by other programs) |
| Synthetic patients | Synthea 4.0.0 | Runs with JDK 21 |
| Local model | Qwen3 8B, 4-bit quantized, 8K context, run through Ollama | Entirely on the GPU, using 6.3 GB of VRAM; about 0.8 seconds per criterion |
| Cloud model | Claude Sonnet 5.5 (`claude-sonnet-5-5`), chosen by the team | Usage in the table below |
| "Translatable or not" classifier | Spark MLlib: term-frequency features plus logistic regression | Runs entirely in Spark, uses no GPU; the sentence-embedding version is compared only on a sample. As built for Experiment 4 (2026-12-01): TF-IDF (words and characters) plus logistic regression in scikit-learn on the host, reading the criteria in pyarrow batches; no Spark and no sentence embeddings (see [results/17](results/17_translatable_share.md)) |
| Backend and web pages | FastAPI plus a single-page web app | Runs in a Python 3.13 virtual environment on native Windows |

The cloud model is used in two ways:

| Scenario | How it is called | Why |
|---|---|---|
| Offline bulk: translating criteria into rules, labeling, evaluation | Batch API + prompt caching, about 10 criteria per request | Batch is half price, and caching saves more; measured, a batch of 5 takes about 5 minutes, which does not matter for offline work |
| Online: reviewing local answers that would rule a patient out during streaming, live queries on the web pages | Regular calls + prompt caching | Results are needed within seconds; batch is too slow. About US$0.0028 per structured record (measured) |

### 4.5 Data the synthetic records do not have

The following are completely absent from Synthea (details in section 6 of [setup/03_synthea.md](setup/03_synthea.md)). Criteria that use them all go to unobservable, with the result "insufficient information":

| Category | What is missing |
|---|---|
| Kidney function | The CKD-EPI eGFR codes (62238-1, 98979-8); only 33914-3 from the MDRD formula |
| Cancer-related tests | HER2 48676-1, ECOG performance status, CEA; lung cancer has no staging observations and no genetic tests |
| Lung function | Absolute FEV1 (only the FEV1/FVC ratio) |
| Newer glucose-lowering drugs | No SGLT2 inhibitors, no DPP-4 inhibitors, no semaglutide; liraglutide is very rare |
| Immunotherapy and targeted drugs | No pembrolizumab, nivolumab, osimertinib or pemetrexed |
| Text information | The records have only tables, no progress notes; many "physician judgment" criteria have nothing to go on |

Some other data exists but is skewed: prediabetes is 38%, unrealistically high; asthma is almost all the childhood type; metformin and insulin each have only one or two codes. The report must state these.

### 4.6 Layer 1 translation pilot (100 trials)

Details in [results/03_conversion_pilot.md](results/03_conversion_pilot.md). For each of the first five diseases, 20 random recruiting interventional trials, 1,445 criteria in total (1,385 distinct texts), all translated in batch with Sonnet 5.5.

| Category | Share | Notes |
|---|---|---|
| rule (directly executable) | **21.1%** | Inclusion criteria 29%, exclusion criteria 17% |
| unobservable (can be written, but the data does not have it) | 26.1% | A very long tail: 372 missing concepts, 332 of which appear only once |
| text (the format cannot write it) | 39.5% | Most common reasons: investigator judgment, too general; next: the future and willingness, dose and course of treatment, counts |
| not_patient | 13.3% | Informed consent, willingness to comply, etc. |

- Leaving out not_patient, 54% of the criteria about the patient can be written in this format (rule + unobservable). This is close to the 55% to 74% previously reported on small samples.
- A separate sample of 150 criteria from the three cancers: rule only 13%, text 54%.
- Of the 100 trials, only 2 have "all criteria about the patient are rule". So most (patient, trial) pairs end up as "candidate, a few items left to confirm", not "fully eligible".

Quality:

| Check | Result |
|---|---|
| Format check | 99.5% pass on the first try; 99.9% after one fix; the 2 that could not be fixed fall back to text |
| Independent re-check of 100 rules in a separate call | 61 have the same meaning, 39 partly the same, 0 different. Of the 39, about 15 are real errors |
| Common error | A criterion lists several things, and the model keeps only the ones it can write and silently drops the rest (e.g. "insulin, weight-loss drugs, antibiotics, probiotics" left with only insulin and antibiotics) |
| Running all rules on 2,000 patients | No rule has its meaning reversed; 21 are met by nobody, mostly because Synthea's values are too narrow (HbA1c at the 99th percentile is only 7.1%) |
| Local 8B model doing the same classification | Agrees with Sonnet only 48% of the time. **So translation uses only the cloud model**; the local model takes no part |

Where the v1 format was hard for the model: no strict inequalities, procedures had no "count" or "how long it has lasted", no encounter atom, and the missing-data rules for "diagnosis or lab test" were mixed together. These were changed in layer 1.5.

**Layer 1.5: the same 100 trials re-translated with format v1.1 and translator v2** (details in part two of results/03):

| | rule | of which full | of which partial | text | unobservable | human | not_patient |
|---|---|---|---|---|---|---|---|
| v1 | 21.1% | 21.1% | — | 39.5% | 26.1% | — | 13.3% |
| **v2** | **34.3%** | 23.9% | 10.4% | **22.0%** | 22.3% | 16.8% | 4.6% |

- Executable rules went from 21% to 34%, of which about one third are partial rules. Full rules rose by less than 3 percentage points. The gain is mainly that, of what used to go to the large model as a whole, part can now be decided by rules first.
- **Dependencies of text criteria: those written as "any event" (`*`) went from 285 to 0.** Only 9 depend on a whole category (e.g. "any abnormal lab result"), all of which truly concern every record in the original text. This is the main reason large-model calls dropped sharply in Experiment 1.
- 150 cancer criteria: rule 16.7% (v1 12.7%), text 35.3% (v1 54.0%).
- Quality: 100% pass the format check after one fix; independent re-check of 100 rules: 60 the same, 40 partly the same, 0 different, about 10 real errors (v1 about 15). The typical v1 errors (dropped list items, urinary tract infection too narrow, "currently on dialysis" written as "has had dialysis", strict inequalities) are all fixed. The new errors are mainly concepts that are too broad and made-up numeric thresholds.
- Running the same prompt twice, the status agrees 87.5% (v1 88.6%); disagreements are mostly among text, unobservable and human.
- US$0.00078 per criterion in batch (v1 0.00060), because output grew by about 40% (dependencies and `opaque` must be listed).

**Small issues fixed before the full translation** (done, see 4.7): "at most N times" got example phrasings in the prompt; the wording of lab value ranges in the catalog was changed to state that they are not reference ranges; the validator warns on thresholds like x.99; `opaque` inside a negation is counted separately. "Currently hospitalized" (encounter not yet ended) was not done and is recorded as a known limitation.

### 4.7 Full conversion (option A): done

Done on 2026-11-24. Details in [results/09_full_conversion.md](results/09_full_conversion.md). Everything uses the same prompt version, `conv3-v1`.

**Scope**: five diseases, 1,795 trials, 27,331 criteria, 24,433 distinct texts, exactly the counts computed when the scope was chosen. Every criterion passed the validator. A separate cancer sample of 150 trials and 2,812 criteria is reported on its own and not mixed with the five diseases.

**Status distribution** (five diseases, by row):

| | Full rule | Partial rule | text | unobservable | human | not_patient |
|---|---|---|---|---|---|---|
| Five diseases combined | **25.6%** | **10.5%** | 19.8% | 24.8% | 16.6% | 2.7% |
| Type 2 diabetes | 29.0% | 10.8% | 17.8% | 24.4% | 15.7% | 2.3% |
| Hypertension | 28.1% | 10.9% | 17.7% | 23.2% | 17.3% | 2.8% |
| Chronic kidney disease | 26.4% | 10.7% | 18.0% | 25.4% | 16.7% | 2.8% |
| Asthma | 19.2% | 10.1% | 25.0% | 24.4% | 17.3% | 4.0% |
| COPD | 20.4% | 9.7% | 24.4% | 26.0% | 16.9% | 2.5% |
| Cancer sample | 13.9% | 7.4% | 26.2% | 31.1% | 18.2% | 3.1% |

- By row count: rule 9,863, text 5,420, unobservable 6,773, human 4,539, not_patient 736.
- Asthma and COPD have fewer rules and more text, because lung function (FEV1 % predicted), symptom scores and "exacerbations" are all missing from the data. Cancer is lower still: staging, ECOG, imaging, lines of therapy, and lab thresholds relative to the upper limit of normal are all missing.
- 1,738 of the 1,795 trials have at least one rule.

**Cost**: this step cost US$20.51 (batch 18.66 + repair 1.85), about US$0.000725 per distinct text; the batch for the five diseases finished in 47 minutes. A pipeline bug caused 761 texts to be paid for twice (about US$0.55); it is fixed.

**Re-check of 60 newly sampled rules** (an internal re-check, not an expert judgment): 50 correct, 9 debatable, 1 wrong. The wrong one silently dropped the defibrillator from "pacemaker or defibrillator". Kinds of debatable ones: adding a time window or threshold not in the original text, "and" written as "or", approximations that are too coarse (e.g. hospitalization within 30 days standing in for "exacerbation"), rounding at whole-year boundaries.

**Limits, stated honestly**:

- **215 rules (256 lab atoms) can never hold for our synthetic patients**: their thresholds fall outside the value range that any patient ever has (e.g. potassium ≥ 5.5, while patients' potassium is only 3.7–5.2). This is not a conversion error; Synthea's data is too narrow.
- **52 rules can never be "met"**: there is a part that cannot be queried under `not` (typically an inclusion criterion "no A, B or other serious disease").
- Of the 9,863 rules, 1,406 look only at age, sex or race.
- "At most N times" and "currently hospitalized" are rare in scope A (only 5 and 3 texts respectively), so these two gaps in the format have very little practical effect.
- For the 1,393 texts that overlap with pilot v2, the status agrees 86.5% between the two runs, with no direction of systematic degradation.

## 5. Questions to answer

| ID | Question | Confidence |
|---|---|---|
| Q1 | Where do the savings in large-model calls, rule evaluations and cost come from? How much slower or faster are match updates? | Data already in. Large-model calls are pushed down by "writing dependencies explicitly at translation time" and the "cascade"; against a baseline that gets the same dependency information, we no longer ask the large model fewer times; the benefits of the dependency index are fewer rule evaluations, no latency, and no missed time-based changes |
| Q2 | Do the results of this approach agree with re-checking everything? | Fairly high. Time-dependent rules are the risk |
| Q3 | Are the matches accurate? | Medium. Existing expert labels are available for comparison |
| Q4 | Of the eligibility criteria in the whole registry, how many can be translated into rules? How is this distributed by disease and year? | Fairly high. Prior work computed this on only a few dozen trials |
| Q5 | Which patients do trials often exclude, and has this changed over the years? | Very high. The upper age limit is a structured field, so a chart is guaranteed |
| Q6 | How many records per second can the system process, and where is the bottleneck? | Very high. There will certainly be numbers |

## 6. Experiments

### Experiment 1: how much is saved (Q1)

- **Data**: the main population of 22,901 synthetic patients. The 7.4 million events before 2016-11-01 are the history at the start; the 19.19 million events from 2016-11-01 to 2026-11-01 are replayed. The trials are the 1,795 trials of the first five diseases (strict method). base and enriched are reported separately.
- **Tracked criteria**: all criteria in every (patient, trial) pair that passes the candidate gate. "Tracked criteria" below always means these.
- **Definition of "a batch"**: all records of the same patient with the same timestamp (the same second) count as one batch. In the replay a batch has 6.5 records on average.
- **Approaches compared** (decided):

| ID | Approach | When to re-check | Which criteria to re-check |
|---|---|---|---|
| B1 | Re-check everything per record | On every record | All criteria tracked for this patient |
| B2 | Re-check everything per batch | On every batch of records (same patient, same second) | All criteria tracked for this patient |
| B3 | Nightly batch | Once a day | All tracked criteria for every patient with any record that day |
| Ours (per record) | Dependency index lookup | On every record | Re-check only criteria whose dependency keys match, plus timers that are due |
| Ours (per batch) | Dependency index lookup | On every batch of records | Same as above; each affected criterion is evaluated only once per batch |

- **B1 to B3 are only counted, not really run**: their criterion check counts and the large-model calls they need (the number of times `text` criteria are re-checked) are computed from the event log, without really calling the large model. To prove the counts are right, B1 to B3 are really executed on a small set of patients and trials, and the counts are checked against the real runs.
- **What is measured**: criterion check counts, large-model call counts, tokens and cost, latency from record creation to match update. B3's latency is counted as "record creation to that night's recomputation".
- **Figures**: several cumulative curves; split by record type (diagnosis, lab test, medication, encounter), the average number of criteria each record triggers.
- **What must be stated honestly**: the synthetic records have a limited variety of codes, so many rules are never triggered and the saved share will be inflated. So we also report the results "counting only criteria triggered at least once".

**Results** (local replay without Kafka: all 22,901 patients, 10 simulated years, the 100 pilot trials; details from section 14 of [results/04_local_replay.md](results/04_local_replay.md) onward). Text criteria do not really call the large model; they are always "unknown", and we only record "one question would be asked here".

**Table 1: five runs, and what each step bought** (large-model calls are all for "ours (per batch)", including the initial computation at the start):

| Run | Rules | Candidate gate | After death | Cascade | Large-model calls | Versus previous step | Per tracked patient per year | At cloud prices |
|---|---|---|---|---|---|---|---|---|
| R0 | v1 | window (used future information) | Keep tracking | Off | 183 million | | 2,938 | About US$200,000 |
| R1 | v1 | now | Not tracked | Off | 177 million | −3.7% vs R0 | 2,841 | About US$190,000 |
| R2 | v1 | now | Not tracked | On | 94.29 million | −47% vs R1 | 1,517 | About US$100,000 |
| R3 | v2 | now | Not tracked | Off | 11.66 million | **−93%** vs R1 | 188 | About US$13,000 |
| R4 | v2 | now | Not tracked | On | **3.73 million** | **−68%** vs R3 | **60** | **About US$4,100** |

"Cascade": once a pair has been ruled out by a rule, its text criteria are not sent to the large model; they are asked later if it stops being ruled out. Cheap rules are evaluated first.

**Table 2: R4 versus the baselines** (large-model call counts, including the initial computation):

| Approach | No cache | Whole-record cache | Dependency-based cache | Cascade + dependency-based cache |
|---|---|---|---|---|
| B1 re-check everything per record | 1.297 billion | 1.297 billion | 37.48 million | 11.76 million |
| B2 re-check everything per batch | 164 million | 164 million | 11.66 million | **3.69 million** |
| B3 nightly batch | 60.29 million | 60.28 million | 10.90 million | 3.50 million |
| Ours (per record) | | | | 11.77 million |
| Ours (per batch) | | | | **3.73 million** |

"Whole-record cache": the previous answer is reused only if the patient's record has not changed at all. "Dependency-based cache": the previous answer is reused if the data this criterion depends on has not changed.

**Table 3: other workload in R4** (replay part):

| Approach | Criterion evaluations | Of which rules | Ours (per batch) as a share |
|---|---|---|---|
| B1 | 5.99 billion | 2.21 billion | 0.20% |
| B2 | 751 million | 276 million | 1.6% (rules 3%) |
| B3 | 272 million | 99.09 million | 4.3% |
| Ours (per batch) | 11.76 million | 8.14 million | |

**Conclusions, written in this order:**

1. **How large-model calls were pushed down.** Step one: at translation time, write concrete dependencies for text criteria instead of "any event": 93% fewer. Step two: the cascade: another 68% fewer. Together, for 22,901 patients, 100 trials and 10 simulated years, from 183 million calls down to 3.73 million, about 60 per tracked patient per year. At cloud prices about US$4,100, or about 35 GPU days with the local model (0.8 seconds each; about 14 minutes per simulated day).
2. **Versus naive re-checking that does not know the dependencies**: re-checking everything per batch needs 164 million calls, per record 1.3 billion. The "whole-record cache" saves almost nothing, because the patient has just received a new record before every re-check.
3. **Versus baselines that get the same dependency information and the same cascade**: re-checking per batch (B2) asks the large model as many times as we do (3.69 million versus 3.73 million); the nightly batch (B3) asks about 6% fewer (3.5 million), at the cost of every record taking effect on average 12 hours later, and the result changes it sees arriving on average about 9 days later. **So we do not claim "fewer large-model calls than this kind of baseline".** Moreover, the "which data each criterion depends on" that such a baseline needs is exactly what our translation format provides.
4. **What the dependency index itself adds**: rule evaluations are only about 3% of B2's, all criterion evaluations only 1.6% of B2's; results have no latency; time-driven changes are handled correctly. With timers turned off, the R4 configuration on the 1,000-patient sample has 1,779 wrong criterion results and 1,427 wrong trial states, all from time-dependent rules (with the layer 1 v1 rules it was 1,820 and 1,551).
5. The counts are right: for all five configurations, every baseline, every cache mode and the cascade on and off were really run on 300 patients, and each group's 67 numbers are identical item by item.

**The large-model calls that remain**: 89.5% come from a record touching data that a text criterion depends on. The most frequent are common, repeated records: dialysis, antihypertensive refills, eGFR, blood pressure, outpatient visits. Reducing further would require translating these text criteria into rules, or making them depend less on high-frequency data.

**What must be stated honestly**:

- Text criteria are always "unknown" here. Real large-model answers would rule some pairs out (the cascade would save more), and would also make states change a few more times.
- The synthetic records have a limited variety of codes, so many criteria are never triggered. Counting only triggered criteria, ours (per batch) is 2.9% of B2.
- Patients in the enriched population are more likely to be tracked, so trigger rates must be reported separately for base and enriched.
- The first layer 1 result (v1 rules, candidate gate window) is R0 in Table 1, kept for comparison.

**R5: replay with the full rules** (2026-11-25, details in [results/10_full_replay.md](results/10_full_replay.md)). The rules are option A's full conversion `full_a_conv3` (1,795 trials, 27,331 criteria), all 22,901 patients, the same configuration as R4, **with no large-model answers at all** (text criteria always "unknown").

| Item | Number |
|---|---|
| Time | 1 hour 46 minutes, 16 processes, at most 715 MB per process |
| (patient, trial) pairs tracked at the end | 3,131,651 (20 times R4) |
| Ruled out | 1,705,540 (54.5%) |
| Candidate | 1,426,111: nothing left to confirm 15,046, 1 item left 29,463, 2 items left 88,141, **3 or more items left 91%** |
| Large-model requests | 90.43 million (1,423 per tracked patient per year); counting only the latest per (patient, criterion), 6,200,049 |

- The 15,046 pairs that are "candidate, 0 items left" are not called "eligible": no text criterion has an answer here, and this only means everything the record can check has been checked.
- **90.43 million is the real workload over ten years.** Asking only the latest one per (patient, criterion) is what makes the "final state only" experiment affordable; it is not a saving of the method.
- **The fair-baseline conclusion is the same as R4**: given the same dependency-based cache and cascade, B2 needs 90.07 million requests and we need 90.43 million, a 0.4% difference. We do not claim fewer large-model calls than this kind of baseline. Our criterion evaluations are only 1.68% of B2's (rules 2.96%).
- Requests are widely spread: the most frequent single criterion is only 0.84%, and it takes 332 criteria to reach half. The 258 criteria whose dependencies are written as a "whole category" (e.g. `cond:*`) account for 19.4%.
- The items left to confirm among candidates are mainly "not in the data" and "only a human can confirm", which a large model cannot resolve.
- The counting method is the same as R0–R4; with the full rules, the baselines were really run on 30 patients, and all 67 numbers match the counts.
- The cancer sample (150 trials) was run separately: no pair has "0 items left"; the lung cancer numbers are not reliable (only 91 lung cancer patients are newly diagnosed during replay and alive), so they can only be treated as anecdotes. See section 10 of results/10.

**A short segment with real large-model calls: not run; designed and counted (2026-12-01)**, details in section 6 of [results/18_consistency_full_rules.md](results/18_consistency_full_rules.md). Arms: ours (per batch), B2 and B3, both with cascade and dependency cache; one answer cache shared by all arms. Counted on three segments from the start of the replay window (30 patients 12 months, 100 patients 3 months, 50 patients 12 months): **US$0.37 to US$1.84 expected, US$0.48 to US$2.37 pessimistic**. The paid tasks of B2 and B3 are a subset of ours in every segment, so with the shared cache all three arms cost what our arm costs alone. **It would add little**: the request counts per arm are already exact for a judge that never rules a pair out; a paid run would only show how real "not met" / "met" answers shrink each arm through the cascade, which a segment with 5 to 14 requesting patients cannot settle. Running it would also need code that does not exist yet (B2 and B3 executed with a real judge, one shared batch for all arms).

### Experiment 2: does it miss anything (Q2)

- **R5 (full rules)**: 5% of patients sampled, 20 checkpoints, 33.81 million criterion results, 2.6 million trial states, **0 disagreements**. 1,000-patient sample with timers turned off: 73,789 wrong criterion results (all time-dependent rules), 57,023 wrong trial states.

- During replay a checkpoint is set at regular intervals. At each checkpoint a real full recomputation is done for the sampled patients and compared criterion by criterion with the system's current state.
- Rule criteria are all recomputed; text criteria are sampled and really sent to the large model.
- **What is measured**: the share of disagreements, reported in three groups: ordinary rules, time-dependent rules, text criteria.
- **Baseline**: run again with timers turned off and see how many time-dependent rules go wrong. This shows that timers are necessary.
- **Already known**: on randomly generated rules and event streams, the incremental engine agrees completely with full recomputation from scratch; with timers turned off there are over a thousand disagreements, all on time-dependent rules (see the measurements in 4.2).
- **Streaming agrees with offline** (layer 3): 1,000 patients, 800,000 events: 28,127 state changes identical row by row, final state identical for 7,705 pairs, 158,909 large-model requests needed, identical; after two forced interruptions midway (exit when the database has committed but Spark has not recorded it; `docker kill`), still fully identical after restart. All 22,901 patients, 19.19 million events: 687,859 state changes, 186,367 pairs, 3,726,197 large-model requests needed, all identical.
- **Results on the real replay** (one checkpoint every 6 simulated months, 5% of patients sampled): for all five runs R0 to R4, trial states have **0 disagreements** (each run compared 129,000 to 154,000 trial states). With the cascade on, stale text criteria in pairs that are already ruled out are not compared, by design. R4 configuration with timers turned off: 1,779 wrong criterion results and 1,427 wrong trial states, **all on time-dependent rules**. This time text criteria could only be compared as "both unknown"; the comparison with real large-model calls is left for the formal experiment.
- **Done on the full rule set (2026-12-01)**, details in [results/18_consistency_full_rules.md](results/18_consistency_full_rules.md). What changed against the plan: a 5% stratified sample (1,145 patients, seed 6893) with **every** sampled patient compared at all 20 checkpoints, instead of all patients with a sampled share compared; text criteria compared only as "both unknown" (no answers), not sampled and sent to the large model.
  - Timers on: 35,668,662 criterion results and 2,725,597 trial statuses compared, **0 different**; the per-event and per-batch engines also agree on every trial status. A second run on 1,000 patients also gave 0 differences.
  - Timers off: **304,299 wrong criterion results, all on time-dependent rules** (time window 159,434, age boundary 93,805, minimum days 44,428, rules mixing two kinds 6,632; every other kind 0), and 240,072 wrong trial statuses (99,614 with the wrong status, 140,458 with the right status but a wrong number of items left). The wrong share of time-dependent results grows from 1.33% after 6 months to 8.83% after 10 years; minimum-days rules have the highest share wrong (15.42%).
  - Not run: all 22,901 patients with every patient compared (about 6 hours per run at the 8 GB memory cap); other ablations (wildcard handling in the dependency index, stale-answer handling), for which the replay has no switch.

### Experiment 3: is it accurate (Q3)

- **Per-criterion judging**: TrialGPT's 1,015 public expert labels, from 53 patients and 103 trials; the patients are from the older SIGIR 2016 patient set, not TREC. All 103 trials can be found in today's trial registry.
- **Trial ranking**: TREC 2021 Clinical Trials track, 75 patients. A patient is a paragraph of text; a large model first extracts structured information, which then goes through the same system. The trial texts use the 2021 version bundled with the evaluation package, not today's snapshot: most of the labeled trials have ended, and the criteria texts may have changed over the years. If the budget is not enough, sample stratified by label class.
- **Three approaches compared**: local model only; cloud model only; rules plus large model.
- **What is measured**: per-criterion accuracy; ranking with NDCG@10 and P@10.
- **Reference**: the published TrialGPT results are 87% per criterion (GPT-4) and NDCG@10 of 0.73. We do not require beating them; we report the gap and the cost of each approach as they are.

**Per-criterion judging is done** (details in [results/06_judging.md](results/06_judging.md)). The expert labels were mapped to "does the criterion's original text hold" (met / not met / unknown); "not applicable" on exclusion criteria counts as "not met", and "not applicable" on inclusion criteria plus one empty criterion were removed, leaving 1,005 criteria. Split by patient into a development set (21 patients, 460 criteria) and a test set (32 patients, 545 criteria); prompts and escalation rules were chosen on the development set only.

Test set, 545 criteria:

| Approach | Accuracy | Wrongly rules out the patient | Wrongly says "met" | Share sent to the cloud |
|---|---|---|---|---|
| Local qwen3 only | 72.1% | 9.4% | 16.7% | 0 |
| Cloud Sonnet 5.5 only | **84.2%** | **1.7%** | 7.3% | 100% |
| Escalation by confidence (two rules chosen on the development set) | 77.8%–78.4% | 6.1%–7.2% | 10.8%–13.8% | 21%–29% |
| Review only answers that "would rule the patient out" | 78.7% | **1.3%** | 16.7% | 11.4% |

- **Escalation by confidence does not work**: when the local model says "not met" for "unknown", its confidence is also at the maximum.
- **Review by consequence works**: reviewing only answers that would rule the patient out lowers wrong rule-outs to 1.3%, lower than cloud only, while handing over only 11.4%. The cost is that "wrongly says met" is still 16.7%, the same as local only.
- The 87.3% in the TrialGPT paper uses its own six-class labels and method; it cannot be compared directly with the three-class mapping here.

**Haiku 5.5** (2026-11-25, the same 545-criterion test set, the same prompt, thinking off):

| Model | Accuracy (95% interval) | Wrongly rules out the patient | Wrongly says "met" | Says "unknown" |
|---|---|---|---|---|
| Haiku 5.5 | 78.0% (74.3–81.3) | 3.1% | 5.5% | 36.5% |
| Sonnet 5.5 | 84.2% | 1.7% | 7.3% | 28.6% |
| Local qwen3 | 72.1% | 9.4% | 16.7% | 10.5% |

- Paired comparison on the same rows: 63 where only Sonnet is right, 29 where only Haiku is right, exact McNemar p = 0.0005. Haiku's errors are mainly saying "unknown" too often.
- The bar set before the run was "accuracy ≥ 81% and wrong rule-outs ≤ 3%"; **Haiku met neither** (both missed by only a little), so Haiku cannot directly replace Sonnet.
- Haiku is much cheaper, about 1/18 of Sonnet: in batch US$0.000039 per request (free-text records) and US$0.000072 (structured). The fixed prompt prefix can also be cached on Haiku. Batch turnaround is about 7 minutes; median latency for regular calls is 0.74 seconds.
- **"Haiku answers everything, answers that would rule the patient out go to Sonnet for review"**: on the TrialGPT free-text records, accuracy 80.0%, wrong rule-outs 0.9%, only 6.1% escalated. But on our structured requests, Haiku's "would rule out" answers are 25% (50 of 200), so the escalation share there is about 25%, not 6%.
- On 200 structured requests, Haiku and Sonnet agree 78%; each agrees with the local model about 60%. There is no ground truth here; these are only agreement rates.
- Not measured: changing the prompt for Haiku.

**Haiku 5.5 with thinking on** (adaptive, effort low; the configuration was chosen on the development set only and run on the test set only once):

| Model | Accuracy (95% interval) | Wrongly rules out the patient | Wrongly says "met" | Says "unknown" |
|---|---|---|---|---|
| Haiku 5.5, thinking on | **81.8%** (78.4–84.9) | **2.75%** (1.7–4.5) | 7.5% | 29.4% |
| Haiku 5.5, thinking off | 78.0% (74.3–81.3) | 3.1% | 5.5% | 36.5% |
| Sonnet 5.5 | 84.2% | 1.7% | 7.3% | 28.6% |

- Paired with Sonnet on the same 545 criteria: 24 where only Haiku is right, 37 where only Sonnet is right, exact McNemar p = 0.12. At this sample size no significant difference can be seen, but that does not mean "equally good": the point estimate is still 2.4 points lower. Better than Haiku with thinking off (p = 0.026).
- **The bar set in advance (≥ 81% and ≤ 3%) is just met.** The interval is wide, and the true value could well fall below the bar.
- Price: in batch US$0.0000624 per request (free-text records) and US$0.00012 (structured), 1.6 times thinking off, about 1/11 of Sonnet. Median latency for regular calls is 1.08 seconds.
- "Haiku with thinking on answers everything, answers that would rule out go to Sonnet for review": accuracy 83.7%, wrong rule-outs 0.9%, 5.7% escalated on free-text records.
- On 200 structured requests, agrees with Sonnet 87% (only an agreement rate, no ground truth).
- Not measured: effort high; structured output. On the test set, 3 answers could not be parsed because of broken JSON and were scored as "unknown".

**On structured records** (real R4 requests, 200 at random, both models asked): the two models agree only 60%. We re-checked 24 of the disagreements internally: the cloud is right on 21, the local model on 1, and 2 are unclear. **This is an internal judgment, not expert labels.** The local model often makes up values and dates. On structured records, "would rule the patient out" local answers are 31% (11% on free-text records), and the cloud changed 49% of them.

**TREC 2021 ranking: 20 random patients done** (2026-11-29, details in [results/15_trec2021_ranking.md](results/15_trec2021_ranking.md)). Option `topics:20:6893`: 20 of the 75 patients drawn at random with seed 6893. Haiku 5.5 only (Batch API), no Sonnet review.

| Item | Number |
|---|---|
| Paid requests | 51,004, **actual cost US$3.632709** (cap for this step 6.00), on average US$0.0000712 per request |
| Versus the estimate | Estimate US$3.40 (at 0.0000667 per request); unit price 6.8% higher, total cost 6.8% higher |
| Failures | 0 errors; 64 unparseable (0.13%), not asked again |
| Scored pairs | Of 3,958 pairs, the 69 lacking answers are not counted; scored on 3,889 pairs; all 20 patients are present |
| Memory | Process group peak 0.54 GB (cap 4 GB) |

| Metric (95% interval, resampling patients) | Our scoring | TrialGPT linear scoring (same answers) | Random order |
|---|---|---|---|
| NDCG@10 | 0.6698 [0.5604, 0.7658] | 0.6785 [0.5588, 0.7873] | 0.3897 |
| AUROC eligible versus excluded (averaged per patient) | 0.6947 [0.6666, 0.7206] | 0.7495 [0.7159, 0.7790] | 0.5 |

- For NDCG@10 the intervals of the two scorings overlap heavily; on AUROC the linear scoring is higher and the intervals barely overlap.
- **Paired comparison (2026-12-01, same answers, no API calls; results/15 section 7)**: linear minus ours on AUROC eligible versus excluded is +0.0548 [0.0224, 0.0827] (18 of 20 patients, permutation p = 0.0017), on AUROC eligible versus the rest +0.0701 (all 20 patients); NDCG@10 (+0.0087 [-0.0207, 0.0354]) and the three P@10 variants are not distinguishable from zero with 20 patients.
- Cause of the AUROC gap: our score gives every ruled-out trial the same value (-1); this tie group holds on average 74% of a patient's trials, and 40.5% of eligible-versus-excluded comparisons are ties under our score. The linear score resolves these ties (14,081 correctly, 8,273 wrongly), which is the whole gap.
- Of four scorings fixed in advance, `ours_then_linear` (our score first, ties broken by the linear score) was chosen and passed the pre-set adoption rule. On these 20 patients it ranks exactly like the linear score, so it brings no gain over that baseline; the split check on two halves of 10 patients chose different candidates.
- The 69 unscored pairs, filled in five ways, move any headline number by at most 0.005; the AUROC gap between the scorings stays between 0.0528 and 0.0551.
- No comparison with the numbers published in the TrialGPT paper (see "Not reproduced" below). Only 20 patients, so the intervals are wide; not run on all 75 patients.
- Whether the judgments themselves are correct cannot be checked: TREC has only trial-level labels. The 69 pairs lacking answers may bias the result slightly, in an unknown direction.

Below are the preparation and estimates made before the run, kept for the record.

**TREC 2021 ranking: script and dry run** (`scripts/trec_rank.py`):

- Candidate set: the trials retrieved by TrialGPT, 75 patients (topics), 15,437 (patient, trial) pairs, with labels 0 / 1 / 2 numbering 6,111 / 4,776 / 4,550; criteria use the 2021 version of the trial texts.
- Ranking: each trial is scored from the per-criterion judgments. Two valid aggregation methods: TrialGPT's linear score, and our own. NDCG@10, P@10 and AUROC all handle "ties" correctly.
- **The earlier estimate was wrong.** It said about US$2.5–2.8 with Haiku and about US$21 with Sonnet, computed as "one request per trial"; our judge makes one request per criterion.
- By actual request counts (counted in the dry run, deduplicated):

| Scope | Pairs | Requests | Haiku 5.5 | Sonnet 5.5 (measured batch price) |
|---|---|---|---|---|
| All 75 patients | 15,437 | 202,910 | About US$13.37 (pessimistic 23.05) | About US$143 |
| 12 random patients, all of their candidates | 2,118 | 25,822 | About US$1.71 (pessimistic 2.94) | — |

- Even all-Haiku costs about US$13–23, not worth it under the US$60 cap; Sonnet is completely unaffordable.
- The US$3.00 set aside for TREC covers only 12 patients. The metrics obtained that way are only estimates of the 75-patient values, with large uncertainty (NDCG@10 roughly ±0.1); they cannot be paired with TrialGPT patient by patient; only the linear aggregation is used, without TrialGPT's second-step large-model aggregation.
- Later 20 random patients were chosen (estimate US$3.40); the run is done, see above.

**Checked against TrialGPT's public code and paper**:

| Item | Status |
|---|---|
| Linear match score | Same as TrialGPT's code |
| Criterion splitting | Changed to match theirs: fragments that mention "inclusion criteria" or "exclusion criteria" are dropped. The request counts after the change are in the table above |
| NDCG gain | Uses the label values (0 / 1 / 2), same as theirs |
| P@10 | Per the paper's definition: graded, divided by 2k. Two binary versions of P@10 are also reported |
| Cannot be verified | Which classes their AUROC uses as positives is not stated clearly in either the code or the paper, so three variants are reported; the "max R" in P@10 is taken as 2 |
| Bootstrap intervals | 2,000 resamples by patient (fixed seed), percentile intervals |

**Not reproduced**:

- TrialGPT's final score also adds a term (relevance + eligibility) / 100, which comes from a second GPT-4 prompt. We run only the linear part.
- The paper's tables give only the average over three datasets combined, with no separate TREC 2021 number, so there is no published number directly comparable with ours.
- Our judge has no "not applicable" label; such inclusion criteria come back as "unknown" or "not met".

### Experiment 4: how much can be translated (Q4)

- Sample 30,000 criteria from the whole registry and have the large model assign four-class labels.
- Train a classifier on these labels, holding out a part to measure the classifier's accuracy.
- Run the classifier with Spark over all 7.46 million criteria in the registry (5.1 million distinct texts).
- **Figures**: the translatable share, grouped by disease, trial phase and registration year.
- **Pilot**: 100 trials, v1 rule 21.1%; v2 (format v1.1) rule 34.3% (full 23.9% + partial 10.4%), text 22.0%, unobservable 22.3%, human 16.8%, not_patient 4.6%. 150 cancer criteria, v2 rule 16.7% (see 4.6). The whole-registry classifier is trained on five classes.
- **Full scale (option A)**: five diseases, 27,331 criteria, full rule 25.6%, partial rule 10.5%; cancer sample 2,812 criteria, full 13.9%, partial 7.4% (see 4.7).
- **Cross-validation**: compare the share actually translated successfully for the primary and secondary diseases with the share the classifier predicts. If the three cancers are not translated in full, a sample of their trials is really translated for comparison (see 8.1).
- **Done (2026-12-01)**, details in [results/17_translatable_share.md](results/17_translatable_share.md). What changed against the plan: the labels are our converter's six-way output for the five diseases (27,331 rows) and the cancer sample (2,812 rows), not a new 30,000-criterion sample labelled by a model; the 30,000-criterion labelling was not run and stays an optional validation (counted cost with Haiku batch US$0.35 with a cached prefix, US$1.96 without cache hits; not run). The code for this validation exists (`scripts/exp4_label_sample.py`: a 400-text agreement check against the converter, then a 30,000-row registry sample, a corrected estimate and a retrained classifier). Folds are by trial.
  - Classifier, trial-grouped cross-validation on unseen texts (five diseases + cancer): six-class accuracy 74.2%; rule versus not rule AUROC 0.943, calibration error 0.007. Trained on the five diseases and tested on cancer: AUROC 0.906, mean predicted rule probability 23.9% against 19.7% labelled.
  - **Whole registry (7,464,625 criteria): 25.7% would become a rule (95% 25.1–26.4%), full rules 18.2%**; corrected for the classifier's confusion matrix, interval from a bootstrap over validation trials. The domain-shift check (five-disease model corrected with its cancer error) gives 29.4% (26.9–31.7%), so the plausible range is about 25–32%.
  - By year the share falls slowly (2005 28.0% → 2026 24.2%); by condition group from 37.7% (nutritional/metabolic) down to 20.6% (neoplasms). Phase was not used as a grouping.
  - Labels are our converter's output, not ground truth; the training diseases are not representative; the intervals exclude converter error and domain shift.
  - **Agreement check, run 2026-12-02, failed its gate** (section 7 of results/17): 400 converter-labelled texts labelled with the one-letter prompt `exp4-label-v1` (Haiku 5.5, Batch API), US$0.00387 (judge ledger 26.068436 → 26.072307). Binary rule-versus-not agreement with the converter 0.7725 (Wilson 95% 0.729–0.811), below the 0.85 gate fixed in advance; **the registry sample was therefore not labelled**. Our own reading of 60 of the 91 binary disagreements (not an expert review): 47 labeller errors, 6 converter errors, 4 both defensible, 3 unclear definition.
  - **Adjusted share, an estimate and not a measurement**: correcting for the converter errors found in that reading moves the published 25.7% to about 28% (roughly 26–32%), under the assumptions stated in section 7.4 of results/17.
  - **Second check, run 2026-12-02, passed narrowly** (section 7.6 of results/17): revised prompt `exp4-label-v2` on a second, disjoint set of 400 texts (`check2`), US$0.011133 (judge ledger 26.072307 → 26.083440). Binary agreement 0.8525 (Wilson 95% 0.814–0.884; 341 of 400, 340 needed), so the interval includes values below the gate; the labeller now under-calls rules (29.5% against 33.25%). Its disagreements were not read one by one.
  - **Registry subsample labelled, 2026-12-02** (section 7.9 of results/17): a simple random 8,200-row subsample of the registry sample (7,950 items, 795 requests, all answered), US$0.194679 (judge ledger 26.083440 → 26.278119); the analysis was fixed in code and in a plan file before the first batch. Raw labeller rule share 24.8% (Wilson 95% 23.8–25.7%); corrected onto the converter's scale with check 2's rates (96/133, 22/267), **25.8% (95% 20.8–31.2%)**. By the wording fixed in advance: wider than ±5 points, so the labelled sample does not sharpen the estimate; it is consistent with the classifier's 25.7%. The width comes from the 400 check texts, so a larger registry sample would not narrow it. The five year groups (raw 23.5–25.7%, each about ±2.5 points) can neither confirm nor rule out the classifier's slow decline. The check rates are assumed to carry over from training-disease texts; no expert review.

### Experiment 5: system metrics (Q6)

- Time for each offline stage to process the whole registry; how the time changes with different Spark core counts.
- **Measured offline times** (24 cores, including startup): reading the whole registry JSON and converting to Parquet 77 seconds; splitting criteria 55 seconds; whole-registry statistics 51 seconds; patient event table about 8 minutes (8 cores).
- **Measured core-count comparison**: the criterion-splitting job (`jobs/02_split_criteria.py`), counting only "split plus write Parquet":

| Cores | Full 7.46 million rows (seconds) | Speed-up | 20% sample 1.49 million rows (seconds) | Speed-up |
|---|---|---|---|---|
| 1 | 345.5 | 1.0 | 85.5 | 1.0 |
| 4 | 106.5 | 3.2 | 24.4 | 3.5 |
| 8 | 69.0 | 5.0 | 20.2 | 4.2 |
| 16 | 44.8 | 7.7 | 16.1 | 5.3 |
| 24 | 41.1 | 8.4 | 15.1 | 5.7 |

  Beyond 8 cores the speed-up slows. Possible causes: the splitting is Python code, so data has to go back and forth between the JVM and Python; output is written to a Windows disk; another Spark job was also running during the measurement, so the numbers are noisy. Re-measure once with the machine idle before the report.
- **The local replay with the full rules (R5) is much slower**: 3,010 events per second (R4: 97,831), about 29 times slower per CPU second. The reason is more work: 20 times as many tracked pairs, 25 times as many criteria to re-evaluate per event; each tracked patient's state is about 1.4 MB of JSON. **This is the real scaling cost of the full rules.** The 29,600 events/second streaming figure above is for the 100 pilot trials.
- **Streaming with the full rules** (2026-11-25, 1,000-patient sample, details in [results/11_stream_full_rules.md](results/11_stream_full_rules.md)): fully identical to the offline replay: 684,563 state changes, 156,262 pairs at the end, 266,160 latest requests, 0 differences. About 2,500 events per second, about 6.5 minutes end to end, peak container memory about 10.5 GiB. The bottleneck is the engine's rule evaluation and the long tail from a few heavy patients (only 5–6 of 16 cores used on average), not Spark and not state reads and writes.
- **Reuse in the engine** (results unchanged): the same rule expression for the same patient, same state and same moment is evaluated only once; offline on 1,000 patients, 32% of rule evaluations are reused directly, and offline 1,000 patients went from 673 seconds down to 556 seconds. Compared with recomputing from scratch (20% of patients), 0 disagreements.
- **Streaming over all patients (full rules) was tried, did not finish, and stopped at 17%** (2026-11-26, details in [results/13_stream_full_population.md](results/13_stream_full_population.md)): in 53 minutes it processed batches 0–17, about 3.2 million events (of 19.19 million in total). 1,600–2,400 events per second, getting slower, so at that rate it would exceed the 4-hour limit; after the batches were made larger, container memory reached 12.4 GiB (Docker has 15.3 GiB in total). So **this item was not finished**. The earlier estimate of "1.5–2.5 hours" was too optimistic.
  - **Cause**: each batch's output is first collected to the Spark driver, and then a single process writes it row by row to PostgreSQL. For all patients, every 400,000 events need about 1.8 million rows of latest requests, 440,000 very wide rows of pair state, and 270,000 rows of state changes. When a batch touches thousands of patients, reading out and writing back each patient's state is also more expensive. **The bottleneck here is not the matching engine.**
  - The parts that can be compared match: the initial 2,280,299 pairs are the same as offline R5; the rest of the comparison has to wait until the run finishes.
  - **Parallel database writes are done and verified on 1,000 patients**: each executor writes with COPY into UNLOGGED staging tables; the driver merges in one transaction per batch and records the batch number at the same time, so a rerun after a crash does not write duplicates. 1,000 patients: identical to the offline results (684,563 state changes, 156,262 pairs at the end, 0 differences; `judge_latest` 266,160 rows), identical column by column to the old writer; after two forced interruptions (after staging writes, after the merge commit) the results are identical both times. Speed is the same as the old writer (about 2,400 events per second); **no speed-up visible at 1,000 patients**. PostgreSQL's configuration for large bulk writes was also changed. "Write less per batch" was not done.
  - **The second all-patient run (new writer) did not finish either**: initial state 285 seconds, batch 0 (400,000 events) 142 seconds; in batch 1, Spark's JVM disconnected after writing 29 of the 48 partitions. A record was later found in the kernel log of the Docker VM: the java process was killed by OOM during batch 1; **it really was out of memory**.
  - **The memory problem is solved**: previously, in one Spark job, each task held two Python worker processes at once (32 in total, about 10.2 GiB); after splitting into two jobs only 16 remain (about 5.3 GiB); staging is written every 5,000 rows; PostgreSQL buffers were set back to 256MB. On 1,000 patients, before / after: Python worker processes 32 at 10,199 MiB → 16 at 5,291 MiB; peak container memory 12.7 → 9.9 GiB; VM minimum free memory 487 → 4,214 MiB; speed unchanged (about 2,430–2,480 events per second). Results identical to offline (684,563 state changes, 156,262 pairs, 0 differences; `judge_latest` 266,160 rows), and identical after two forced interruptions.
  - **All patients reached 58%, not finished yet**: resumed from batch 1 to batch 27 (10.8 million events, 4,610 seconds, 2,342 events per second; 121 / 168 / 204 seconds per batch (min / median / max), getting longer; merges went from 25 seconds to 78 seconds); no OOM during the resume. Batches 0–27 total 11.2 million events, 58% of the 19.19 million. It stopped because of the rule line of less than 60 GB free on the data disk (147 GB → 52.7 GB): Docker's virtual disk grew to 193 GB, containing checkpoints 31 GB, the Spark local directory 21 GB (cleared), PostgreSQL WAL 17 GB, data 21 GB. Extrapolating from the resume speed, the whole run would take about 2.4–2.5 hours, and could actually be longer; **this is extrapolated, not measured**.
  - **Disk growth was reduced before resume 2**: WAL 17 → 4.1 GB; checkpoints 31 GB → 18 GB at batch 32, 20 GB at the stop. Per-batch growth is mainly the RocksDB changelog: every patient touched has its whole state rewritten in every batch.
  - **All patients reached 94%, not finished yet**: resume 2 (batches 28–44), 6.8 million events in 4,096 seconds, 1,662 events per second, 208 / 238 / 269 seconds per batch (min / median / max). Through batch 44, 17,995,291 / 19,185,859 events (94%); it stopped cleanly after the batch 44 merge. The rule that fired was the Docker virtual disk file growing by more than 10 GB during the resume: unchanged for the first 60 minutes, then from 207.42 GB to 218.66 GB in about 7 minutes; at the same time the used space inside the virtual disk fell from 95 GB to 89 GB. Why it only started growing later was not found.
  - Resume 2 is slower than resume 1 (2,342 events per second). Three settings were changed at the same time, and **which one causes the slowdown was not measured separately**, so it is not attributed. Memory was fine: minimum free memory 3.9 GiB, no OOM.
  - At 94%, rebuilding 9 secondary indexes took 41.1 seconds. Reaching 94% took about 2.6 hours of wall clock, measured; the remaining 6% (about 15 minutes) is extrapolated.
  - **Streaming over all patients finished, and the results are identical to offline R5** (evening of 2026-11-26, local time): 19,185,859 events (19,180,783 applied, 5,076 after the patient's death; offline has the same three numbers); 16,314,423 state changes on both sides; the 43 counters, the end state and the per-trial tables are all identical. Monthly state counts: with the pairs removed at death bucketed by the death event, all 360 cells are identical; bucketed by `pair_status.sim_ts` (the patient's clock when that row was written), 8 cells differ (8 patients, 3,146 pairs, with events after their death in the same batch). This is a limitation of the `sim_ts` column; the streaming code was not changed.
  - 3,131,651 pairs tracked at the end: eligible 15,046, possibly eligible 1,411,065, not eligible 1,705,540.
  - **It was not one clean run**: it was resumed in several segments, with settings changed in between; the measured segments add up to about 2.8 hours, plus a tick of 83 seconds at the end time. The cause of resume 2's slowdown was not attributed.
  - Docker's virtual disk was compacted once: 203.65 → 93.03 GiB; about 118.7 GiB after the last resume.
  - Cleanup: three stub-judge experiment schemas and four old checkpoints were deleted (about 22.5 GB in Docker); their results remain in results/05, 07 and 11.
- **Host memory incident and fix** (around 2:43 in the early morning of 2026-11-27, local time; details in section 7 of [results/14_all_patient_judging.md](results/14_all_patient_judging.md)): an old comparison script read about 32 million rows from the all-patient schema into a Python list, grew to about 61 GB, exhausted the host's virtual memory, and produced no result. Fix:
  - The comparison now works in chunks by patient (by row count, at most 600,000 rows per chunk); on the same input, measured peak 2.78 GB, 362 seconds. The read-everything-at-once path is kept, but it refuses inputs over 2 million rows.
  - Heavy scripts on the host now have a hard memory cap: the command and its child processes are placed in a Windows Job Object, and a process that exceeds the cap is ended, so it can no longer exhaust host memory. Heavy commands use 8 GB.
- **Local replay speed** (without Kafka, R4, 20 processes): 19.19 million events in 196 seconds, about 98,000 per second; at most 685 MB of memory per process. With the v1 rules each event needed 68 criterion evaluations on average; with v2 this fell to about 1, so it is more than twice as fast.
- **Streaming speed** (layer 3, Kafka → Spark → PostgreSQL, all 22,901 patients, 16 cores, at most 200,000 events per batch): 19.19 million events in 648 seconds, **about 29,600 per second**. Median 6.6 seconds per batch; the first 10 batches averaged 4.7 seconds, the last 10 batches 9.0 seconds (state keeps growing). Peak container memory 11.3 GiB (Docker can use 15.3 GiB).

  Core count and settings (replaying only the first simulated year, 1.67 million events, 200,000 events per batch):

| Cores | shuffle partitions | Events per second | Versus 4 cores |
|---|---|---|---|
| 4 | 24 | 19,284 | 1.0 |
| 8 | 24 | 30,519 | 1.6 |
| 16 | 24 | 36,379 | 1.9 |
| 24 | 24 | 44,184 | 2.3 |

  Other findings: 8 shuffle partitions is slowest (16 cores, only half used), 16 and 24 are about the same, 48 is not faster; the Row interface is about 30% faster than the pandas interface; batch size has the largest effect: 50,000 events per batch gives 23,000 events per second, 1 million per batch gives 56,000 events per second, at the cost of about 20 seconds per batch.

  Where the time goes (full scale): Spark computing the batches takes 86%, database writes 12% (0.77 seconds per batch). On the Python side, patient computation takes 48%, parsing, exporting and compressing the JSON state 32%, and state reads and writes between Python and the JVM 20%. Reading Kafka plus parsing all 19.19 million events takes only 10.8 seconds; it is not the bottleneck.

  **3.3 times slower than the offline replay** (offline about 98,000 events per second). Reason: offline, patient state stays in memory; in streaming, every patient's whole state has to be read from RocksDB, parsed, computed and written back in every batch, plus the round trips between Python and the JVM. The larger the batch, the more thinly this overhead is spread, so throughput and latency have to be traded off.
- **Demo speed** (all patients, one simulated month in about 10 seconds, replaying 3 simulated years, 5.18 million events): about 1.2 seconds per batch; from an event being written into Kafka to the result landing in PostgreSQL, **median 1.8 seconds, 95th percentile 2.9 seconds, maximum 3.9 seconds**. To someone watching the web page it feels real-time.
- **Rate ladder with the full rules, done (2026-12-01)**, details in [results/20_throughput_ladder.md](results/20_throughput_ladder.md). The producer sends at a fixed arrival rate; a rate is sustained when the backlog does not grow (slope below 5% of the input rate). All 22,901 patients, 1 partition, at most 200,000 messages per batch: **1,000 events per second sustained** (batches about 57 seconds, latency p50 83 seconds, p95 110 seconds), **1,400 the first failing rate**; rates in between were not tried. Batch time grows with batch size roughly as size^0.72, which gives the ceiling for this cap. What changed against the plan: the 100,000-patient population was not generated; a population cloned from the main one (load-test data only, never used for matching results) was used, and only its 2x size (45,802 patients) was run, 500 events per second sustained and 800 not within a 170-second window; the 4x clone and 8 partitions were cut for lack of disk. **4 partitions read close to the latest offset** give results identical to 1 partition and to the offline replay (0 rows dropped by the watermark); catching up a backlog with several partitions was not repeated. Everything ran on one laptop with Kafka, Spark and PostgreSQL on the same machine.

### Experiment 6: who is excluded (Q5)

- **Age**: in the trial registry the upper age limit is a separate field. Compute, per year, the share of trials with an upper age limit, and the share whose limit is below 65 and 75, grouped by disease.
- **First results on age** (adult interventional trials, purely pediatric trials removed, by year of first posting; details in section 7 of [results/01_registry.md](results/01_registry.md)):

| Period | Trials | With upper age limit | Limit ≤ 65 | Limit ≤ 75 |
|---|---|---|---|---|
| 1999–2005 | 19,857 | 39% | 20% | 29% |
| 2006–2010 | 57,605 | 50% | 27% | 38% |
| 2011–2015 | 77,984 | 55% | 30% | 41% |
| 2016–2020 | 110,589 | 54% | 28% | 40% |
| 2021–2026 | 172,553 | 55% | 31% | 43% |

  - All adult trials: before 2011, more and more trials set an upper age limit; after that it is roughly flat, rising slightly in recent years. We see no sign that "age restrictions are decreasing".
  - The three cancers show it most clearly, and they are getting stricter: more and more trials set a limit (lung cancer from 17% to 34%, colorectal cancer from 24% to 44%), and the extra ones are mainly limits of 70 to 75.
  - Asthma is the opposite: limits ≤ 65 fell from 53% (2006–2010) to 36%. COPD and chronic kidney disease rarely set low limits throughout.
  - These are descriptions only; country, phase and sponsor are not controlled for, and the causes are not verified.
- **Other populations**: pregnant women, people with renal impairment, people with hepatic impairment, people with HIV, patients with mental illness. Find them in the whole registry's criteria with keywords plus the classifier, and count by year and disease.
- **Numeric thresholds**: from the translated rules of the focus diseases, the distribution of thresholds can be plotted directly, for example how high a kidney function measure must be.
- **Done (2026-12-01)**, details in [results/16_registry_statistics.md](results/16_registry_statistics.md):
  - Age: the charts are drawn (by year, by disease, where the limit is set); the numbers are those of the table above.
  - Other populations were found with keyword rules only (no classifier). Of 447,877 interventional trials with exclusion criteria: pregnant or breastfeeding 44.9%, mental illness 26.2%, renal impairment 19.6%, hepatic impairment 17.1%, HIV 16.0%. From 2005 to 2026 mental illness rose (23.2% → 29.2%); renal, hepatic and HIV fell slightly. Renal impairment is excluded in 45–49% of type 2 diabetes, hypertension and chronic kidney disease trials, HIV in 37.4% of lung cancer trials.
  - Rule precision on 30 random matched rows per population, checked internally, not by clinical experts: 87–97% (138/150 overall, Wilson 95% 86.5–95.4%); the mental-illness pattern was tightened after its first sample was read ("developmental disorder" had matched as "mental disorder"), so its precision is slightly optimistic. Recall was not measured.
  - Thresholds: 954 of the 1,795 converted trials have at least one numeric lab limit (2,805 limits); most common eGFR ≥ 30 (114 trials), HbA1c ≥ 6.5% (80), BMI ≤ 40 (86); extraction precision 100/100 (internal check).
  - Descriptive only; country, phase and sponsor are not controlled for.

## 7. Which results are safe and which are risky

| Result | Assessment |
|---|---|
| Experiment 1: large-model calls pushed down to an affordable level | Data already in: 183 million → 3.73 million calls, thanks to explicit dependencies (−93%) and the cascade (−68%) |
| Experiment 1: advantage over the fair baseline | Data already in: the same number of large-model calls (B3 has 6% fewer but is 12 hours to 9 days late); rule evaluations about 3%, no latency, no missed time-based changes |
| Experiment 5: system numbers | Certain. Done (2026-12-01): 1,000 events per second sustained with the full rules on one laptop, 1,400 failing |
| Experiment 6: trend in upper age limits | A chart is certain; whether the trend rises or falls is not presumed. Done (2026-12-01): the share with a limit rose to about 55% and has stayed there since 2011 |
| Experiment 4: whole-registry share | A number is certain; the classifier's accuracy decides how credible that number is. Done (2026-12-01): 25.7% (95% 25.1–26.4%), plausible range about 25–32%, measured against our converter's labels. The first paid agreement check (2026-12-02) failed its 0.85 gate (0.7725); adjusted for converter errors, about 28% (roughly 26–32%), an estimate. A revised prompt passed narrowly (0.8525), and a labelled random registry subsample of 8,200 rows gives 25.8% (95% 20.8–31.2%) on the converter's scale: consistent with 25.7%, not sharper |
| Experiment 2: consistency | Ordinary rules should be close to 0; time-dependent rules rely on the timers. Done (2026-12-01, 5% sample, full rule set): 0 different with timers on; 304,299 wrong criterion results with timers off, all time-dependent |
| Experiment 3: accuracy | The small local model may be clearly lower; rules plus a cloud model are expected to reach above 80% per criterion; not tried |

## 8. Cost and resources

### 8.1 Cloud spending

The US$60 cap written in the first version of this plan was a working assumption until the team decided it (see below).

**Measured unit price** (translator v2, Sonnet 5.5, batch + 1-hour cache, cache hit rate 99.5%; details in section 15 of [results/03_conversion_pilot.md](results/03_conversion_pilot.md)):

| | Per distinct text |
|---|---|
| Batch, v2 | **US$0.00078** (v1 0.00060; v2 output about 40% larger) |
| Regular calls, v2 | About US$0.0016 |

**Translation cost at the measured v2 unit price** (replaces the earlier estimate):

| Translation scope | Distinct texts | Batch, as measured | Cache fully hit | 10% of requests miss | Cache never hits |
|---|---|---|---|---|---|
| First five | 24,433 | **About US$19** | 16 | 29 | 140 |
| Eight (including the three cancers) | 94,249 | **About US$74** | 63 | 111 | 541 |

The cache is the largest variable: the official documentation says caching in batch is only "best effort"; this time the hit rate was over 99%, but it is not guaranteed.

**Two options**:

| | Option A: first five translated in full, cancers sampled only | Option B: all eight translated in full |
|---|---|---|
| Translation | About US$19 | About US$74 |
| What it buys | Matching experiments use only chronic diseases; the cancer part of Experiment 4 relies on sampling | Cancer trials can enter matching too. But only 17% of cancer criteria are rule under v2; many are unobservable or text |

Other work: TREC 2021 ranking computed by actual request counts (see Experiment 3; the layer 0 estimate of "about US$21" was wrong, as it assumed one request per trial): all 75 patients with Haiku about US$13.37 (pessimistic 23.05), 12 patients about US$1.71 (pessimistic 2.94); what was actually run was 20 random patients, actual cost US$3.63 (see Experiment 3); sample labeling about US$4 (layer 0 estimate; measured on 2026-12-02 for Experiment 4: US$0.21 for two 400-text agreement checks and an 8,200-row registry subsample, see results/17); online escalation about US$11 per 10,000 calls. If text criterion judging in the replay used the cloud for everything: R4's 3.73 million calls would cost about US$4,100. So online judging relies mainly on the local model, sends only answers that would rule a patient out to the cloud for review, and must be rate-limited.

**Judging cost and speed** (measured, details in results/06):

| Item | Number |
|---|---|
| Local qwen3 speed | Default 1.16 per second; 2.0–2.4 per second with Ollama running 4 in parallel |
| Cloud batch, structured records | Sonnet about US$0.0014 per request (free-text records about 0.0007); Haiku thinking off US$0.000072 per request (free-text records 0.000039), about 1/18; Haiku thinking on US$0.00012 per request (free-text records 0.0000624), about 1/11 |
| Pilot of 100 trials, answering only the latest of each (patient, criterion), 317,601 requests | Local about 37 hours; or cloud batch about US$430 |
| Same, all 3.73 million requests | Local about 18 days; or cloud batch about US$5,100 |

The above are numbers for the 100 pilot trials. **Judging workload under the full rules (R5)** (an overestimate: there are no real answers, and real "not met" answers would let the cascade save more; local at 2.2 per second, cloud batch at US$0.0014 per request, review share 31%):

| Scope | Latest requests | Local GPU | All cloud batch | Local first + 31% cloud review |
|---|---|---|---|---|
| All patients | 6,200,049 | 783 hours | US$8,680 | US$2,691 |
| 1,000-patient sample | 266,160 | 33.6 hours | US$373 | US$116 |
| Only candidate pairs with ≤2 items left at the end | 64,932 | 8.2 hours | US$91 | US$28 |

**Judging everything is outside this project's budget, and it is not a goal** (team decision, 2026-11-25; see 4.1c). The table above uses Sonnet prices.

By 2026-12-02 a total of **US$50.73** had been spent (translation ledger 24.45, closed, of which the full conversion 20.51 and the conversion of the 104 trial-update texts 0.17; judging ledger 26.28, of which the two rounds of Haiku measurement 0.18 together, the streaming smoke test 0.0465, the large judging batch on the 1,000-patient sample 12.02, judging the all-patient pairs with ≤2 items left 7.78, TREC 2021 ranking 3.63, the Experiment 4 labelling 0.21: agreement checks 0.0039 and 0.011, registry subsample 0.19). **About US$9.27 is left under the US$60 cap.** Small paid runs cost more than a per-text average suggests: a repair request sent outside the batch pays a full prompt-cache write of its own, which made the trial-update conversion cost US$0.17 against a count of US$0.09. The hard cap of the judging ledger is US$35.00.

**Judging cost estimate for all patients** (2026-11-26, no model calls, at US$0.000107 per paid request, pessimistic at 1.5 times):

| Scope | Paid requests | Cost | Pessimistic |
|---|---|---|---|
| ≤1 item left | 7,835 | US$0.84 | US$1.26 |
| ≤2 items left (45,143 pairs, 62,785 tasks, 2,736 cache hits) | 60,043 | US$6.42 | US$9.64 |
| ≤3 items left | 117,368 | US$12.56 | US$18.84 |
| Ask everything (upper bound) | At most 2,595,944 | At most US$277.77 | |

- "≤2 items left" at 10,000 per batch is 7 batches, extrapolated at 1.4–1.8 hours.
- Sonnet review of all expected rule-outs: for ≤1 / ≤2 / ≤3 items left, US$2.99 / 24.80 / 47.83 respectively. The rule-out share is the one measured on the 1,000-patient sample.
- About US$21.07 left under the US$60 cap: "≤2 items left" fits with Haiku only; adding Sonnet review of **all** rule-outs does not fit, so review can only be sampled.

**Judging the pairs with ≤2 items left across all patients** (2026-11-26 23:20 to 2026-11-27 01:07, local time; schema `stream_fpop`; details in [results/14_all_patient_judging.md](results/14_all_patient_judging.md)): Haiku 5.5 only (adaptive thinking, effort low, Batch API), no Sonnet review.

| Item | Number |
|---|---|
| Selected pairs | 45,143 |
| Paid requests | 58,624, in 8 chunks; **actual cost US$7.78** (cap for this step 9.70) |
| Unit price (measured) | On average US$0.000133 per request, **24% above the 0.000107 used in the estimate** (estimate US$6.42). The total cost is only 21% higher because there were fewer paid requests than estimated; this does not show that the unit price was estimated well |
| Failures | 0 errors; 3 unparseable |
| Answers stored | 65,928 (including cache hits and direct answers where there were no facts) |
| Results for the 45,143 selected pairs | Ruled out 27,468; 0 items left 1,473; 1 item left 10,036; 2 items left 6,166 |
| All tracked pairs (before → after) | Eligible 15,046 → 16,519; possibly eligible 1,411,065 → 1,382,124; not eligible 1,705,540 → 1,733,008 |
| State changes | 16,351,380 |

- **Streaming versus offline fed the same answers** (compared row by row on the 7,078 patients that received answers, measured): the final pairs are fully identical (3,472,899 pairs, 0 differences); 15,416,652 state changes on each side, **with 2 differing rows on each side**, only in the "which criteria changed" column (and the event id that follows it).
  - The cause was checked by replaying a single patient: when a timer and an event fall in the same second, the offline engine records the timer in a separate call, while streaming records both in a single call.
  - Across these 15.4 million rows, no state and no items-left count is affected. This follows from this run's data and from reading the code; it is not a general proof.
  - Engine counters were not compared (subset). The offline run over all patients has no state change table, so there is no row-by-row comparison over all 22,901 patients.
- **No accuracy**: synthetic patients have no ground truth. Given the 2.75% wrong rule-outs on TrialGPT, a few hundred of the 27,468 rule-outs may be wrong; this cannot be checked here.

**Judging cost for the 1,000-patient sample** (a no-cost estimate, at US$0.00012 per request; "items left" counts the pair's pending items of all kinds):

| Scope | Distinct tasks | Estimated cost |
|---|---|---|
| Ask every pending text criterion once | 120,831 (of which 119,205 have facts and must be paid) | About US$14.3–14.8 |
| First round of "only one criterion per pair per round" | 42,821 (original text order) or 45,855 (most likely rule-out first) | About US$5.1–5.5 |
| Ask only pairs with ≤2 items left | 2,741 | About US$0.33 |

With the stub judge, the per-round approach sent 33% fewer requests than asking everything at once; **this is not a result**, because the stub's answers do not depend on the criterion content and cannot stand in for a real model.

**First real model through the stream** (2026-11-25, smoke test): on the 1,000-patient stream with the full rules, Haiku 5.5 (adaptive thinking, effort low, Batch API) judged 380 distinct tasks, and the answers were used by the stream. The wrap-up process was hard-killed while a batch was still running, and the resume picked up the same batch with no duplicate submission. Cost US$0.0465; measured US$0.000124 per paid request, 3% above the assumed 0.00012; 6–7 minutes from batch submission to retrieval. **This only checks that the pipeline works; it is not a result.**

**Large judging batch on the 1,000-patient sample (2026-11-26, details in [results/12_sample_judging.md](results/12_sample_judging.md))**: every text criterion still waiting for an answer on a candidate pair was asked once, with Haiku 5.5 (adaptive thinking, effort low, Batch API), no Sonnet review.

| Item | Number |
|---|---|
| Paid requests (including the smoke test) | 112,979, US$12.07, on average US$0.000107 per request |
| Batches | 12, at most 10,000 requests each, 12–15 minutes each |
| Failures | 0 errors; 76 unparseable (0.07%) |
| Pairs ruled out by text answers | 21,403 (42.8% of the 50,014 candidate pairs with pending text criteria) |
| Candidate pairs | 63,075 → 41,672 (out of 139,978 tracked pairs); 64 pairs have no items left to confirm |
| Consistency | Streaming = offline fed the same real answers: 747,199 state changes, 156,262 pairs at the end, 0 differences; offline versus recomputing from scratch (10% of patients), 3,955,384 criterion results, 0 disagreements |

- The remaining candidate pairs are still open mainly because of "not in the data" and "only a human can confirm" items, not text criteria. All remaining text criteria are ones the model answered "unknown".
- **Order of asking** (offline simulation using the answers stored in this run; compared with asking all 119,205 tasks at once): in the trial's original text order, or inclusion criteria first, saves 27.0%; random order saves 23.1%; our pre-set "most likely rule-out first" and exclusion criteria first save only 18.3%; the lower bound (knowing in advance which criterion will rule out) saves 37.2%. **The pre-set prior is worse than even the original order**, because an inclusion criterion being answered "not met" (36.7% of inclusion answers) is much more common than an exclusion criterion being answered "met" (15.9%).
- **No accuracy**: synthetic patients have no ground truth; this run only measured the workload and the distribution of conclusions. Accuracy can only come from the measurement on TrialGPT (Haiku 5.5 with thinking, 81.8% correct on 545 criteria, wrong rule-outs 2.75%). Only one 1,000-patient sample, and only the state at the end of the window was examined.

Already used: one patient sample (1,000 patients), the candidate pairs with ≤2 items left across all patients, TREC 2021 ranking (20 random patients, Haiku only, actual cost US$3.63, estimate 3.40; see Experiment 3); all are done; so are the conversion of the 104 trial-update texts (US$0.17) and the Experiment 4 labelling (two agreement checks, US$0.0039 and US$0.011, and the 8,200-row registry subsample, US$0.19), all on 2026-12-02. About US$9.27 is left, to be used in this order (all are estimates, not results):

1. Sonnet audit of about 1,000 rule-out answers (about US$1.4; Wentao Li);
2. Pre-judge the patients used in the demo (about US$3; this is a rough estimate, not measured at the current unit price; Wentao Li);
3. Keep a small reserve.

No-cost follow-ups (Experiments 2, 4, 5 and 6 are done, and the trial update stream has run through Kafka, Spark and PostgreSQL, see 4.1d): exporting the demo bundle (`scripts/demo_bundle.py`) and running the demo setup on the Mac ([setup/05_demo_on_mac.md](setup/05_demo_on_mac.md), not yet exercised on macOS); slides for the December 11 class presentation; submit the report and video before December 18.

**Decided (team, 2026-11-24)**: the full translation uses **option A**: the first five diseases in full, the three cancers sampled only. Done; the actual cost was US$20.51 (see 4.7).

**Decided (team, 2026-11-25)**: the cloud spending cap for the whole project is **US$60**.

**To-do (Zihan Deng)**: set a monthly spending limit in the Anthropic Console as a backstop.

Before every call, the translator first computes "the worst-case cost"; if that plus what has been spent exceeds the cap, it does not make the call.

### 8.2 Disk and GPU

- **Disk**: 118 GB left on drive D. The trial registry is about 13.4 GB (archive 2.8 + JSON lines 10.6). Measured after processing: trial table Parquet 340 MB, criteria table 443 MB. Main population CSV 4.9 GB, events Parquet 1.42 GB. Throughput test population CSV about 22 GB; the raw CSV is deleted after conversion to Parquet.
- **GPU**: the local model uses 6.3 GB of VRAM (12 GB on the whole card); scheduled so as not to overlap with the E6694 experiments. It can be released manually after use.

## 9. Risks and countermeasures

| Risk | Countermeasure |
|---|---|
| Synthetic records have only tables, no text, so many text criteria will be "insufficient information" | Count the share and report it as it is; accuracy is measured only on TREC and TrialGPT |
| Synthetic records have few kinds of codes, so rule trigger rates are low | Focus diseases are chosen among those Synthea covers well (see 3.1); Experiment 1 is reported by tier |
| Much data is entirely absent from Synthea (see 4.5) | Goes to unobservable; its share is counted separately |
| Few cancer patients; only about 100 living lung cancer patients | The enriched population already multiplied the counts by 2 to 4; whether cancer trials are translated in full is pending (see 8.1) |
| Medical terms do not map accurately to codes | Restrict the choice to a set of codes within the record vocabulary; sample 200 for review by a stronger model and report the agreement rate |
| Criterion splitting is not clean | Split with rules, not a large model; check by sampling; badly split ones go to the text category |
| Cloud spending exceeds the cap | The translator and the judging service both have built-in cap checks; the full conversion actually cost US$20.51; set a monthly limit in the Console (see 8.1) |
| Large-model calls show no advantage over a fair baseline | Report it as it is (see conclusion 3 of Experiment 1); put the contribution in dependency extraction, cascade, timeliness and correctness |
| The online judging call volume is too expensive for the cloud (R4 about US$4,100 / 10 years) | Mainly the local model; the cloud only for escalation, rate-limited; the demo replays only a period of time |
| During translation, part of a multi-item criterion is silently deleted | Changed in layer 1.5: items that cannot be queried are written as `opaque` and no longer dropped |
| Translation makes concepts too broad or makes up numeric thresholds | The re-check looks specifically for these two kinds; the numeric ranges in the catalog were renamed so they no longer look like reference ranges |
| Criterion splitting has a small number of errors | Measured 98.8% agreement with expert labels; known failure cases are listed in section 3.4 of results/01; badly split ones go to text |
| Batch results take minutes to hours | Batch is used only for offline work; online uses regular calls |
| Spark is hard to set up on Windows | Solved: Spark, Kafka and PostgreSQL all run in Docker |
| Not enough time | Advance layer by layer; each finished layer is a complete system that runs end to end; see the roadmap |

## 10. What we do not claim as our own innovation

- Translating eligibility criteria into queries has been done before: Criteria2Query from Weng's group at Columbia, and several works from 2025 and 2026. We use it as a tool and cite it in the report.
- Matching patients and trials with a large model has been done by TrialGPT. We use its labels to measure accuracy.

- **Limits of the streaming, stated honestly**:
  - `patient-events` uses only 1 partition. This is a limit caused by "ten years compressed into a few minutes of replay": with a backlog, multiple partitions drift apart in simulated time. Reading close to the latest offset, 4 partitions gave results identical to 1 partition (Experiment 5, 2026-12-01); catching up a backlog with several partitions was not repeated, so one partition stays the choice.
  - Trial updates (as of 2026-12-01, see 4.1d): the consumer logic is done and checked on the host with an in-memory store, and the Kafka → Spark → PostgreSQL path has run on the real update days at 1,000 and 22,901 patients with 0 differences against the reference; it was not run as a long-running consumer over many days, and its latency was measured with no other job running. Updated trials are evaluated at one simulated time (2026-11-01, the end of the replay window) outside the per-patient stateful operator, so later time-driven changes (age, look-back windows) for them are not followed; new criteria texts stay "not yet converted" (always pending) until the converter is run on them by hand (done once on 2026-12-02 for the 104 texts of 2026-11-25 to 11-30).
  - Answers can already be fed back asynchronously (4.1c). The answers used in the equivalence checks all come from the stub judge; the real model has done one smoke test of 380 tasks and the large judging batch on the 1,000-patient sample (see 8.1).
- **Limits of large-model judging, stated honestly**:
  - The local 8B model is not reliable on its own: on the test set it wrongly rules out the patient 9.4% of the time and wrongly says met 16.7%; on structured records it agrees with the cloud only 60%, and it makes up values and dates. So conclusions from local answers alone are not reported as "correct".
  - Reviewing only answers that "would rule the patient out" blocks the most expensive errors, but "wrongly says met" does not improve (16.7%).
  - Right and wrong on structured records were judged internally, not by expert labels.
  - **Engineering not yet done for the full rules (R5)**: stop storing evidence in results to make the state smaller; rewrite or reclassify the 258 criteria with "whole category" dependencies; the full run did not write a state change table (about 30 million rows). ("Identical rule expressions are evaluated only once" is done; streaming already ran only the per-batch engine.)
  - **Streaming over all patients (full rules) took several attempts to finish**: the old writer stopped at 17% (slow in driver collection and single-process database writes); with the new parallel writer the JVM was killed by OOM in batch 1 (recorded in the kernel log); after lowering memory it reached 58% and stopped by rule because of data disk space; after reducing disk growth it reached 94%; after compacting the virtual disk it finished, with results identical to offline (run in segments, not one clean run).
  - **Batch wrap-up channel** (judging the latest requests in batch after the window ends): "streaming and offline fed the same answers give identical results" was verified only with the stub judge. The real model first ran one smoke test (380 tasks), then a large judging batch on the 1,000-patient sample: streaming and offline fed the same real answers give identical results (0 differences).
  - **Judging the all-patient pairs with ≤2 items left**: Haiku only, no Sonnet review, no accuracy. The row-by-row comparison of streaming and offline was done only on the 7,078 patients that received answers; state changes differ by 2 rows on each side, only in the "which criteria changed" column; there is no general proof that this kind of difference cannot affect state.
  - **The large judging batch on the 1,000-patient sample has no accuracy**: synthetic patients have no ground truth; only workload and the distribution of conclusions were measured; accuracy rests only on the measurement on TrialGPT (81.8%, wrong rule-outs 2.75%). Only one sample, looking only at the state at the end of the window. On this set of answers, the pre-set "most likely rule-out first" order was worse than the original order.
  - **TREC 2021 ranking was run on only 20 patients**: 75 patients would need 203,000 requests (Haiku about US$13–23), and we cannot afford the full set; we actually took 20 at random, and the NDCG@10 intervals are wide (our scoring 0.5604–0.7658). Only TrialGPT's linear score part is reproduced, without its second-step GPT-4 scoring; there is no separate published TREC 2021 number to compare against, and we cannot pair with TrialGPT patient by patient. The paired comparison of the scorings uses only 20 patients and is not corrected for multiple comparisons; the added scoring `ours_then_linear` ranks exactly like the linear score on these patients and adds nothing over it. The 64 unparseable answers were not asked again, and 69 pairs were not scored (they move any headline number by at most 0.005).
  - **Request volume**: of R5's 90.43 million requests, only 6.2 million are latest ones; of R4's 3,726,197 requests, only 317,601 are the latest per (patient, criterion). This matters for our replay that "compresses ten years into a few minutes" and for experiments that look only at the final state. But in a real deployment every request would be answered before the next one arrives, so the real ten-year workload is still 3.73 million. **"Answering only the latest" must not be presented as a saving of the method.** Sharing the cache across patients saves only about 3%, because the facts hash includes event numbers (event numbers are per patient).
- **We do not claim "many fewer large-model calls than the baseline".** Measured: given the same dependency-based cache and cascade, the per-batch re-check baseline asks the large model as many times as we do; the nightly batch asks about 6% fewer, but is 12 hours to 9 days late. Numbers like "saved 98%" may only be used while also stating that "the baseline does not cache".

Our own part (the contribution is written this way in the report):

1. Translating eligibility criteria into executable rules, each criterion with explicit dependencies: including partial rules with "a part that cannot be queried", and five status classes (rule, text, unobservable, human, not_patient).
2. An event-driven matching engine: dependency index, timers, cascade, with proof that the results agree with full recomputation from scratch.
3. A fair comparison: the baselines are both counted and really run, making clear where the savings actually come from.
4. Whole-registry statistics: splitting 7.46 million criteria, the share translatable into rules, the change in upper age limits.

## 11. Sources of material for each part of the report

| Report part | Weight | Material |
|---|---|---|
| Introduction | 5% | Section 1, plus background on recruitment difficulty |
| Related Work | 5% | Section 10 |
| Data | 10% | The measured numbers in section 3, the three kinds of data, 3V; the missing data in section 4.5 |
| Methods | 25% | Sections 4.2, 4.3 |
| Experiments | 20% | The six experiments in section 6 |
| System Overview | 25% | Sections 4.1, 4.4, plus screenshots, bottleneck analysis, usage instructions |
| Conclusion | 5% | |
| Writing | 5% | |

Note: this is a research prototype and does not constitute medical advice.
