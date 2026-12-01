# 11 Stream processing with the full rule set; the "drain" channel for batch LLM judging

Written 2026-11-25. Rules: `full_a_conv3` (1,795 trials, 27,331 criteria, see `09_full_conversion.md`, `10_full_replay.md`).
Patients: the same 1,000-patient sample as offline `R5_full_a_conv3_1000p` (seed 6893).
**No LLM was called and no money was spent.** All "answers" in Part 2 come from the stub judge (`stub-batch-v1`), not a model; the numbers only show whether the pipeline works end to end.

## Conclusions

1. **Stream processing on the full rule set is identical to offline.** 1,000 patients: status changes 684,563 / 684,563, final per-pair state 156,262 / 156,262,
   LLM requests 3,746,439 / 3,746,439, "latest" (patient, criterion) 266,160 / 266,160, counters 0 different.
2. **Speed**: 800,079 events in 319 seconds, about 2,500 per second (48 partitions, writing only the latest requests); median 13 seconds per batch of 50,000;
   end to end (write topic, initial state, stream processing, end tick) about 6.5 minutes. Container memory peak 10.5 GiB. Tracked patients' state averages 1.67 MB of JSON, 256 KB stored.
3. **The bottleneck is the engine's rule computation**, plus a long tail from a few heavy patients (on average only 5–6 of 16 cores used); not Spark, and not state reads/writes.
   Two shortcuts that do not change results were made in `ctm.match`: identical rule expressions are evaluated only once at the same moment, and merged lab lists are shared within one evaluation.
   Heavy patients 34% faster, offline 1,000 patients 17% faster, stream processing 16% faster; compared with `full_recompute`, 8.53 million results with 0 inconsistencies, and the R5 metrics match item by item.
4. **All patients can probably run: about 1.5–2.5 hours, memory about 11 GiB, C drive about 55–65 GB**; it must write only the latest requests. Not run; open decision.
5. **The batch drain channel is done** (`jobs/11 --judge-batch`): selects the latest pending requests, asks stream processing for the fact view, splits into chunks, records membership, resumes, enforces budget, does a dry run,
   in two modes: ask all at once, and round by round (one per pair per round). Verified with the stub:
   - Ask all at once: hard-killed once midway; stream and offline fed the same answers are **identical** (742,399 status changes);
   - Round by round: also identical (754,764 status changes); the final per-pair state is **exactly the same** as ask-all-at-once; requests 82,825 vs 123,235 (33% fewer).
   - **The stub's answers are not results**; neither how much is saved nor how many are ruled out can be extrapolated to a real model.
6. Before the drain, the 1,000 patients have 159,712 latest requests on candidate pairs (120,831 distinct tasks); at US$0.00012 per request, asking all at once is about US$14.5;
   asking only pairs with ≤2 items left (all kinds counted) is 2,741 requests, about US$0.33; the first round of round-by-round is 42,821 (`given`) / 45,855 (`likely-rule-out`) requests,
   about US$5.1 / 5.5. Only requests with one or more relevant facts are actually paid for: 119,205 when asking all (1,626 have no facts, and the judge service does not call the model for them).

Not measured: real-model judging at scale (only a smoke test of 380 tasks, see "Section 2b"); all patients; behavior when the batch judge really takes several minutes (the stub returns immediately; the resume logic was tested);
"not storing evidence in results" (not done); several bridges running at once (not supported, only one).

## 1. Stream processing + full rule set, 1,000 patients, no answers

Method (`scripts/stream_full_rules.py run`): a new Kafka topic `patient-events-full` (1 partition); first all
800,079 events of 1,000 patients over 10 years are written into it (fastest), then the initial state is built (`--async-judge --no-facts-view`), then stream processing reads it all in one go
(at most 50,000 per batch, watermark delay 1 second, `local[16]`), sends the end tick, and reads once more. Compared with offline R5 (`scripts/stream_compare.py`).

Asynchronous judging but no answers: text criteria are all "waiting for the model", and the results are exactly the same as offline (synchronous, all "unknown");
requests do not carry the fact view (with the full rule set, attaching a view to every request is too big: 3.7 million requests); the view is requested later at drain time (Part 2).

### Compared with offline: identical

| Comparison | Offline R5 | Stream | Different |
|---|---|---|---|
| Status changes | 684,563 | 684,563 | 0 |
| Final per-pair state | 156,262 | 156,262 | 0 |
| Counters (evaluations, timers, requests, ...), candidate view, `pair_status` table | | | 0 |
| Rows where `to_confirm` differs | | 7,080 | all explainable (the same pair changed twice on the same day) |
| LLM requests (each text judgment) | 3,746,439 | 3,746,439 | 0 |
| "Latest": distinct (patient, criterion) | 266,160 | 266,160 (`judge_latest` row count) | 0 |

The first run had 6 different rows: the same patient in the same second had both a timed release from the candidate gate (a newly entering pair) and an event, and stream processing also recorded the criteria changed by that second's event in the
`criteria` column of the "newly entering" rows (status and items left were exactly the same). Changed to write the release rows first and then process the events (as offline does); after re-running, 0 different.

### Time, memory, size

Two runs (both identical):

| | A: 24 shuffle partitions, write all requests | B: 48 shuffle partitions, write only latest requests |
|---|---|---|
| Initial state (batch) | 51 seconds, memory peak 8.2 GiB | 38 seconds |
| Stream processing reads all 800,079 events | 375 seconds, **2,136 per second** (2,327 once stable) | 319 seconds, **2,511 per second** (2,790 once stable) |
| Per batch (50,000) median / max | 17.1 seconds / 42.6 seconds | 13.0 seconds / 39.1 seconds |
| After the end tick | 19 seconds | about 20 seconds |
| End to end (including topic creation, replayer writes, initial state, before comparison) | 449 seconds | 384 seconds |
| Container memory peak / mean | 9.9 / 8.5 GiB | 10.4 / 8.6 GiB |
| CPU mean | 4.6 cores (of 16) | 5.7 cores |
| Python per-patient processing time (summed over all cores) | 1,104 seconds | 1,090 seconds |
| Of which JSON encode/decode / state reads/writes | 175 / 39 seconds | 177 / 41 seconds |
| Database writes | 97 seconds | 45 seconds |

State size (reading the state in the checkpoint, `scripts/stream_state_stats.py`):

| | Value |
|---|---|
| Stored per patient (zlib compressed) | mean 104 KB, median 29 KB, p90 299 KB, max 961 KB; 104 MB for 1,000 patients |
| JSON of tracked patients (318 patients) | mean 1.67 MB, median 1.06 MB, max 5.4 MB |
| Of which evidence | mean 0.92 MB (55%); without evidence, compressed mean 122 KB (now 256 KB) |
| RocksDB SST | 151–168 MB |
| Checkpoint directory | 1.5 GB (keeps the latest 10 batches) |

PostgreSQL (A): `judge_requests` 1.88 GB (3.746 million rows, one per request), `pair_status` 356 MB, `status_changes` 299 MB,
`judge_latest` 190 MB (266,000 rows). B does not write `judge_requests`, which halves database write time.

### What the bottleneck is

1. **The engine's own computation** (rule evaluation), not Spark: Python processing time is 1,100 seconds, of which JSON encode/decode is only 16% and state reads/writes 4%.
   The 3 heaviest patients (57,000 events in total) measured on their own: rule evaluation takes the bulk, and the most time-consuming are lab criteria — every evaluation merges and sorts the lab results of several codes once.
2. **A long tail from a few heavy patients**: on average only 4.6–5.7 of 16 cores were used. All events of one patient can only be computed sequentially in one task, so the partitions holding heavy patients (tens of thousands of records, thousands of trials)
   finish last. 48 partitions are slightly better than 24 (2,511 vs 2,136 per second).
3. **Database writes**: 22% when writing one row per request; halved after writing only the latest requests.

### What was changed in the engine (all in `ctm.match`, results unchanged)

| Change | Effect | How it was confirmed that results did not change |
|---|---|---|
| Identical rule expressions are evaluated only once for the same patient, same state, same moment (9,863 rules have only 5,442 distinct expressions) | 1,000 patients offline: of 9.099 million rule evaluations, 2.917 million (32%) reused directly | Offline 1,000 patients, 20% of patients at 20 checkpoints compared with `full_recompute`: 8.530 million criterion results, 0 inconsistencies; all metrics match R5 item by item |
| Within one evaluation window (patient and state unchanged), several lab criteria share "the merged result list of several codes" | 3 heaviest patients: 199 seconds → 141 seconds | Same as above |
| Under the same patient and same state, text criteria with the same dependencies share the fact hash | Small | Same as above |
| (Stream side) finding "which event in a batch touched this criterion" looks up the index only once per batch | Small | Stream = offline |

Total: the 3 heaviest patients 199 → 132 seconds (−34%); offline 1,000 patients 673 → 556 seconds (−17%; offline also has to run the per-event engine and the baselines);
stream processing events per second from 1,784 to 2,136 (A, same settings, −16% time).

**Not done: not storing evidence in results.** Evidence is 55% of tracked patients' state; removing it would halve the stored state and make encode/decode somewhat faster (encode/decode is only 16%).
But the web needs evidence (evidence of failed criteria, evidence of pending rule items), and the `full_recompute` consistency comparison also compares evidence. To do it: the state would store only
"status + next change time", and evidence would be recomputed when writing `pair_status` — this only matters for a few pairs, needs separate verification, and was not done this time.
**"Run only the per-batch engine"**: stream processing already has only the per-batch engine (only the offline replay runs both).

### Can all 22,901 patients run on this machine (estimate, not run)

**Estimate: yes, about 1.5–2.5 hours, memory about 11 GiB (Docker 15.3 GiB), C drive about 65 GB (94 GB free now).
Preconditions: write only the latest requests (`--judge-rows latest`), 48 shuffle partitions. Finishing within 3 hours is not guaranteed; estimated error ±50%.** Whether to run it is an open decision.

How it was computed (all from existing measurements):

| Item | 1,000 patients measured | Scale factor | All-patient estimate |
|---|---|---|---|
| Workload | Stream processing Python 1,090 CPU seconds (B) | Offline R5 all / 1,000-patient CPU seconds = 86,647 / 3,037 = **28.5** | about 31,000 CPU seconds |
| Parallelism | On average only 5.7 cores used (heavy-patient tail) | Offline full run with 16 processes used 13.6 cores on average; with all patients each partition has more patients and is more even, but the heaviest patient is still one task (the slowest offline partition took 32 minutes) | at 10–13 cores: 40–52 minutes |
| Micro-batches | 17 batches | 19.19 million / 50,000 = 384 batches; fixed overhead about 2–4 seconds per batch | 13–25 minutes |
| Database writes (latest requests only) | 45 seconds | × 28 | about 21 minutes (written batch by batch sequentially in the driver) |
| Initial state | 38 seconds | all patients × 23 | about 10–15 minutes (about 7.9 million initial rows, now written every 200,000 rows) |
| Topic write (fastest) | 8 seconds | × 24 | about 3 minutes |

Memory: the size of each batch (50,000 events, about 300,000 output rows) does not depend on the number of patients; the heaviest single patient (JSON 5.4 MB) already appears among the 1,000;
RocksDB is limited to 1 GB. So container memory should be about the same as for 1,000 patients (10–11 GiB). Risk: several of the heaviest patients landing in the same batch.

Disk: checkpoints 1.5 GB × about 25 ≈ 35–40 GB; PostgreSQL: `judge_latest` 6.2 million rows about 5 GB, `status_changes` about 16 million rows about 7 GB,
`pair_status` 3.13 million pairs about 7–9 GB; new Kafka topic about 2–7 GB. Total about 55–65 GB, on the C drive (Docker).
**If all requests were written** (90.43 million rows), the `judge_requests` table alone would be about 45 GB — not feasible, so `--judge-rows latest` is required.

## 2. Drain: after the window ends, batch-judge the latest requests (stub only)

### How it works (`jobs/11_judge_bridge.py --judge-batch module:function`, code in `ctm.stream.drain`)

Judge function: takes a batch of requests (a fixed agreed format) and returns answers, in any order; it may return fewer (the missing ones are kept to be asked next time), and it may take several minutes.
The stub used for testing: `ctm.match.judging:stub_judge_batch` (verdicts as with the earlier stub, determined only by (criterion, facts_hash); order reversed;
about 5% in each chunk get no answer). The real judge will later be written by the judge side as `ctm.judge.bridge_adapter:judge_batch`; it was not written here.

1. **Select**: the latest request of each (patient, criterion) (`judge_latest`, updated with each batch on database write), whose pair is still tracked and not ruled out;
   optional `--patients-file`, `--max-to-confirm N` (the pair has ≤ N items left, all kinds counted = `pair_status.blocking`), `--limit`, `--order priority`
   (pairs with the fewest items left are asked first).
2. **Request the fact view**: with the full rule set, requests carry no view, so at drain time it is requested from stream processing: a `view_request` message is sent to the patient's key,
   and the stateful operator computes the view from the current state and writes it back to `judge_tasks.facts_z`, **without changing the state**. A view is given only if the request's `facts_hash` is still current;
   otherwise it is marked "stale" and not sent (an answer would be dropped anyway). 1,000 patients: 120,831 views, all current.
3. **Chunk**: **before** each chunk is sent to the judge, its members are recorded (`judge_tasks.chunk_id`, `judge_chunks.status = sent`);
   after the judge returns, the answers are stored on the tasks (`answered`) and then sent back to Kafka through the original answer path (same key; the engine still decides accept/stale/duplicate by hash),
   and `delivered` is recorded.
4. **Resume**: for `answered` chunks, only the answers are re-sent and **the judge is not called again**; `sent` chunks (crashed while the judge was working) re-send the same requests with the same `chunk_id`
   — if the judge function accepts a `chunk_id` parameter, it can use it to find the batch already submitted, without paying again; if not, it can only be called again.
5. **Budget**: `--max-requests`, `--max-usd` + `--usd-per-request` (default US$0.00012, the measured batch price of the chosen cloud configuration on our structured requests);
   checked before each chunk is sent, counting **all chunks already sent** in this schema; if it would be exceeded, it stops before that chunk and says why.
6. **`--dry-run`**: sends nothing, and prints how many would be sent (by pair status, items left, inclusion/exclusion, number of patients, number of pairs) and the estimated cost.
   With `--one-per-pair --first ...` it gives the **number of distinct tasks** the first round would actually send; once views have been fetched it also gives the "has facts / no facts" split and the number of paid requests;
   if not fetched it writes "unknown until views are fetched". `--dry-run --fetch-views` (stream processing must be running) fetches the views first, without calling the judge or changing results,
   so the number of paid requests is exact before any money is spent; the first round of `likely-rule-out` is also exact only after views are fetched (without views it assumes "all have facts", which can be far off).

### Verification: stream + drain = offline fed the same answers (ask all at once)

`scripts/stream_drain_check.py --mode all` (schema `stream_full_1000`): stream processing stays running; the first drain pass was hard-killed by a test hook at chunk 2,
**when answers were stored but not yet sent back**; on re-run chunk 2 was only re-sent (`chunks_redelivered = 1`, the judge was not called again); after that it ran a few more passes
to fill in the 5% the stub did not answer, until nothing was pending. Then the answers that stream processing actually processed (`judge_answers`, 182,327) were exported as a schedule,
fed to the offline replay with `jobs/06 --judge schedule`, and compared with the stream:

| Comparison | Offline | Stream | Different |
|---|---|---|---|
| Status changes | 742,399 | 742,399 | 0 |
| Final per-pair state | 156,262 | 156,262 | 0 |
| Counters, candidate view | | | 0 |
| Offline itself: incremental vs `full_recompute` (10% of patients, 20 checkpoints) | 3,955,384 criterion results | | 0 |

Drain numbers (stub judge, **not results**, they only describe the pipeline):

| | Value |
|---|---|
| Before the drain, latest requests on candidate pairs | 159,712, covering 50,014 pairs and 297 patients; 120,831 distinct tasks |
| By items left for the pair (all kinds, request count) | 1 item left 365, 2 items left 2,463, 3 or more items left 156,884 (a candidate pair has at least 1 item left: the one waiting for this answer) |
| Sent to the judge | first pass 4,000 + 117,033; follow-ups 2,101 + 95 + 6; total 123,235 (including re-asking those not answered) |
| Estimate at US$0.00012 per request | first pass asking all 120,831 ≈ US$14.50 (of which 119,205 have facts and are paid ≈ US$14.30); asking only pairs with ≤2 items left: 2,741, 2,736 with facts, ≈ US$0.33 |
| Answers processed by stream processing | 182,327: accepted 172,741, stale 4,376, pair no longer tracked 5,210 |
| Time | 120,000 views about 30 seconds; the whole drain (including 4 passes and waiting) about 8 minutes |

The 9,586 stale / no-longer-tracked answers **all** come from shared tasks "with no relevant facts at all": the same (criterion, empty fact hash) is the latest request of many patients,
so the answer was sent to all of them, and for some of those patients the pair had already been ruled out or the facts had already changed, so the engine dropped it by the rules. This does not affect results; it only sends extra messages.
(Conversely, this sharing also saves money: 57,324 accepted answers came from empty-fact tasks that the judge answered only once.)

Distribution at the end of the window (139,978 tracked pairs; "items left" = all pending items of the pair, all kinds counted, as in offline R5 and the web; **the stub's verdicts are not real**):

| | Ruled out | Candidate 0 left | 1 left | 2 left | 3 or more left |
|---|---|---|---|---|---|
| Before the drain | 76,903 | 668 | 1,333 | 3,879 | 57,195 |
| After asking all at once | 109,587 | 876 | 1,638 | 3,371 | 24,506 |
| After round by round (one per pair per round) | 109,587 | 876 | 1,638 | 3,371 | 24,506 |

(Correction: the first version of this section bucketed and filtered by `pair_status.to_confirm` — which counts only the two kinds "can only be confirmed by a human" and "not in the data",
not text criteria waiting for the LLM or the parts a rule cannot judge. `--max-to-confirm`, `--order priority` and the dry run's `by_items_left` now all use
`pair_status.blocking` (on candidate pairs = number of pending items of all kinds; the 63,075 candidate pairs of the 1,000 patients were checked one by one and match offline R5's
"candidates_by_items_left" 668 / 1,333 / 3,879 / 57,195 exactly, and R5's "latest requests with ≤2 items left" is also 2,828).
"N to confirm" on the web also uses all kinds (`pending` / `blocking`); only the original drain code was wrong.)

### Round by round: only one per pair per round (`--one-per-pair` / `--rounds N`)

Each round: for each pair that is still a candidate, pick **one** of its pending text criteria; after the answers are sent back, **wait until stream processing has applied them** (they appear in `judge_answers`),
and the next round selects again based on the new pair states. For pairs already ruled out by earlier answers, their remaining pending tasks are marked `skipped_ruled_out` and not sent (counted separately);
a task that is also still the latest request of another candidate pair (empty-fact sharing) is not marked. Stop when: no candidate pair has pending items, `--rounds` is reached, or the budget is reached.
`--dry-run` can only state exactly how many the first round will send (= number of candidate pairs with pending criteria); later rounds depend on the answers and cannot be computed in advance.

Which one to ask first (`--first`):
- `given`: the order in the trial's original text (inclusion first, then exclusion, each by number).
- `likely-rule-out`: a fixed prior that does not look at any answers. A text criterion rules a pair out either when an exclusion criterion is "met" or when an inclusion criterion is "not met". So:
  (0) exclusion criteria with a non-empty fact view (the record has what this exclusion talks about); (1) inclusion criteria with an empty fact view (the record lacks what the trial requires);
  (2) inclusion criteria with facts; (3) exclusion criteria with empty facts go last (the judge service answers these directly with "not met", so they can never rule out). Within the same class, by `given`.
  It was not tuned with any answers.

Verification (`scripts/stream_drain_check.py --mode rounds --first likely-rule-out --compare-with stream_full_1000`, using a second
identical stream processing B: schema `stream_full_1000r`, topic `patient-events-full-r`). The first pass was hard-killed at chunk 2 with answers stored but not sent back;
on re-run chunk 2 was re-sent (the judge was not called again), and then it continued, counting again from round 1:

| Round | Candidate pairs with pending items | Requests sent | Tasks skipped because ruled out before this round |
|---|---|---|---|
| 1 | 48,518 | 44,129 (+ 4,000 sent before the interruption) | 0 |
| 2 | 23,301 | 19,560 | 26,260 |
| 3 | 10,723 | 8,484 | 9,767 |
| 4 | 4,528 | 3,457 | 3,917 |
| 5 | 2,099 | 1,553 | 1,380 |
| 6–10 | 846 → 87 | 703, 305, 171, 102, 86 | 539, 211, 62, 57, 8 |
| 11–17 | 82 → 1 | 81, 75, 70, 33, 11, 4, 1 | 3, 8, 0… |
| Total (17 rounds) | | **82,825** | **42,212** |

(A round sends fewer requests than pairs: a task shared by several pairs is sent only once; the 5% the stub did not answer are asked again, the same criterion, in the next round.)

| Check | Result |
|---|---|
| (a) Final per-pair state, round by round vs ask all at once (same stub answers) | 156,262 pairs, **0 status differences**; for pairs still candidates, items left and blocking count also 0 different (only for ruled-out pairs may the list of failing criteria be shorter) |
| (b) Stream = offline fed the same answers | status changes 754,764 / 754,764, final per-pair state 156,262 / 156,262, counters, candidate view all identical |
| (c) Request count | round by round 82,825, ask all at once 123,235 (first pass 120,831 + follow-ups): **33% fewer**; at US$0.00012 about US$9.94 vs 14.79 |
| Time | 17 rounds, each waiting for stream processing to apply the answers, 138 seconds of waiting in total; the whole round-by-round drain about 10 minutes |

In the first verification (a) was not identical (3,064 pairs had a different state): an "empty-fact" task was shared by several patients; after one patient's pair was ruled out,
the task was marked "skipped", and another patient's pair that was still a candidate could never get it asked. Changed to "do not skip while some candidate pair is still waiting for it"; after re-running, 0 different.

**How much is saved with the stub is not a result**: the stub's "met / not met" is unrelated to the criterion content and to the prior (about 30% not met), so these numbers only describe the round-by-round mechanism
(number of rounds, how many per round, how many skipped), and cannot be used to estimate how much a real model would save.

### Data needed later to analyze "ask one at a time, stop at the first rule-out": available

`judge_answers` (patient, trial, criterion, verdict, outcome, simulated time, `grp`) + `judge_tasks` (inclusion/exclusion, number of facts, chunk) + `pair_status`
are enough to list, for each pair, which text criteria were asked and the verdict of each. In the ask-all-at-once run (schema `stream_full_1000`), every pending criterion of every pair has a verdict
(60,365 pairs, at most 16 for one pair), so any order with stop-at-first-rule-out can be simulated offline to compute how many requests it needs.

## 2b. First real model through stream processing (smoke test, 2026-11-25)

Schema `stream_judge_1000` (a fresh run, identical to R5), stream processing running from its checkpoint; judge `ctm.judge.bridge_adapter:judge_batch`
(Haiku 5.5, adaptive thinking, effort low, no review), `--max-to-confirm 2` (all kinds counted), by priority, 200 per chunk.
**Total spent US$0.0465** (judge ledger 2.581118 → 2.627640); the cap was 0.10.

| | Chunk 1 | Chunk 2 (hard-killed midway, resumed) |
|---|---|---|
| Latest requests selected / distinct tasks | 200 / 200 | 200 / 180 |
| Sent to the cloud / answered directly without facts (free) | 200 / 0 | 175 / 5 |
| Batches | 1; about 6.1 minutes from submission to collection | 1; about 7.0 minutes |
| Verdicts (met / not met / unknown) | 65 / 40 / 95 | 84 / 50 / 46 |
| Stream processing: accepted | 200 | answers sent to 321 latest requests (shared tasks): accepted 299, stale 6, pair no longer tracked 16 |
| Real status changes caused by answers | possible→not eligible 100, possible→eligible 5 | possible→not eligible 127 |
| Cost / per request | US$0.023739 / 0.0001187 | US$0.022784 / 0.0001302 |
| Average tokens per request (uncached input / cache read / output) | 740 / 763 / 311 | 870 / 767 / 331 |

- Average US$0.000124 per request, 3% off the originally assumed 0.00012.
- Chunk 2: about 25 seconds after the batch was created (while polling), the drain process was hard-killed; running the same command again: "chunk 2 was sent ... sending it again with the same
  chunk_id" → judge "resuming main batch", **no new batch was created** (this chunk has only one batch file); the ledger has 175 rows and 175 distinct
  custom_id values for this batch, recorded only once; each answer was sent once (`judge_answers` 521 rows = 521 distinct requests, `judge_deliveries` also 521).
  After resuming, the budget (`--max-requests 400`) stopped before chunk 3 (380 already sent); 200 views were fetched for chunk 3 (free), and those tasks are still open.
- Batch list (the judge's own client, read-only): each item has `created_at` (datetime) and `request_counts`; newest first; a new batch appears in the first listing about
  5 seconds after it is created; the new custom_id format (`i<16 hex digits>-<sequence number>`) is accepted, and results are matched by it.
- Tracked pairs: ruled out 76,903 → 77,130; candidates with 0/1/2/3+ items left: 668/1,333/3,879/57,195 → 673/1,191/3,795/57,189.

## 3. Commands

All run from the repository root in PowerShell; Kafka and PostgreSQL must already be running.

**(a) Stream processing with 1,000 patients and the full rule set** (its own topic, schema, checkpoint; about 6–8 minutes; results compared with offline R5):

```powershell
.venv\Scripts\python scripts\stream_full_rules.py run --name full1000 --schema stream_full_1000 --topic patient-events-full --shuffle 48 --judge-rows latest
#   The steps separately:
#   Topic: python -c "from ctm.stream.topics import ensure_topics; ensure_topics('127.0.0.1:9092', names=['patient-events-full'])"
#   .venv\Scripts\python jobs\07_replay_to_kafka.py run --topic patient-events-full --sample 1000 --fast --state data\processed\stream\replayer\full1000.json
#   docker compose run --rm spark python3 jobs/08_stream_match.py init-state --name full1000 --schema stream_full_1000 --rules full_a_conv3 --sample 1000 --shuffle-partitions 48 --async-judge --no-facts-view --judge-rows latest
#   docker compose run --rm --name ctm-stream-full spark python3 jobs/08_stream_match.py run --name full1000 --schema stream_full_1000 --rules full_a_conv3 --topic patient-events-full --shuffle-partitions 48 --max-offsets 50000 --judge-rows latest
#   .venv\Scripts\python jobs\07_replay_to_kafka.py tick --topic patient-events-full --at 2026-11-01T00:00:01Z   (then run the previous line once more)
```

During the drain, stream processing must keep running (it answers view requests and applies answers):

```powershell
docker compose run --rm --name ctm-stream-full spark python3 jobs/08_stream_match.py run --name full1000 --schema stream_full_1000 --rules full_a_conv3 --topic patient-events-full --shuffle-partitions 48 --max-offsets 50000 --judge-rows latest --trigger "0 seconds"
```

**(b) Drain dry run** (sends nothing):

```powershell
.venv\Scripts\python jobs\11_judge_bridge.py --schema stream_full_1000 --topic patient-events-full --dry-run
.venv\Scripts\python jobs\11_judge_bridge.py --schema stream_full_1000 --topic patient-events-full --dry-run --max-to-confirm 2 --max-usd 5
```

**(c) Drain with the batch judge** (the stub here; once the real one is connected, switch to `ctm.judge.bridge_adapter:judge_batch`):

```powershell
# Ask all at once
.venv\Scripts\python jobs\11_judge_bridge.py --schema stream_full_1000 --topic patient-events-full --judge-batch stub --chunk-size 2000 --max-usd 20
# Round by round, one per pair per round, asking the most likely rule-out first
.venv\Scripts\python jobs\11_judge_bridge.py --schema stream_full_1000 --topic patient-events-full --judge-batch stub --one-per-pair --first likely-rule-out --max-usd 20
# After an interruption: run the same command again to resume
```

Full check (stream processing + drain + interruption + offline comparison): `scripts\stream_drain_check.py --mode all` / `--mode rounds --first likely-rule-out
--compare-with <schema of the ask-all-at-once run>`. Tests: `tests\stream\test_drain_parts.py` (view requests do not change state, latest requests, stub, ordering).
