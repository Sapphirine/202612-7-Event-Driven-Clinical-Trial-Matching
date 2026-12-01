# 07 Asynchronous LLM answers wired back into patient state (offline + streaming)

Date: 2026-11-24. Code: `ctm.match` (engine, `facts.py`, `judging.py`), `ctm.replay` (`step.py`, `partition.py`),
`ctm.stream` (`processor.py`, `bridge.py`, etc.), `ctm.store`, `jobs/06`, `jobs/08`, `jobs/11_judge_bridge.py`,
`scripts/stream_async.py`.

> **Important: every number in this document that has to do with "answers" comes from a stub judge (stub, model name `stub-v1`), not from any real model.**
> The stub's verdict is determined only by a hash of (criterion, facts_hash) (about 40% met, 30% not met, 30% unknown) and has nothing to do with the patient's real situation.
> So the statuses caused by answers in schema `stream` (and `stream_demo_async`, used for the demo) (for example "possible → not eligible") are **fake**;
> they serve only to test the mechanism (no repeated questions, nothing lost, outdated answers dropped, streaming = offline); the `stub-v1` evidence seen on the web page is this stub.
> No model was called, and there was no network access.

## Conclusions

1. **Engine + answers = recomputing from scratch: yes.** With the stub judge, answer delays of 0 and 7 days, and all 1,000 patients compared at every checkpoint: 0 mismatches; all patients (5% spot check) also 0.
   Without answers everything is as before: the full R4 run is identical item by item, and the number of requests = the old number of judge calls (1,000 patients 158,909, all 3,726,197).
2. **Streaming = offline fed the same answers (including restarts): yes.** 1,000 patients, paced replay; the stream hard-exits once after a database write and is hit by `docker kill` once,
   and the bridge crashes twice: status changes 74,626 / 74,626, final pairs 7,705 / 7,705, all counters identical; on the offline side, every checkpoint is also identical to recomputing from scratch.
3. **Tasks vs requests: almost the same.** `facts_hash` carries event numbers and is each patient's own; distinct (criterion, facts_hash) are only 3% fewer than requests
   (1,000 patients 154,188 / 158,909, all 3,616,451 / 3,726,197); sharing happens only when "there is not a single relevant fact". Deduplicating by visible content could cut another 20% (not done).
4. **Change in request count: about one third fewer with answers** (1,000 patients 158,909 → 102,793, −35%; all 3,726,197 → 2,465,161, −34%; stub judge, delay 0).
5. **Demo speed (all patients, one simulated month per 10 seconds):** request committed → answer applied: median 10 seconds, 95th percentile 65 seconds; event → result: median 7.2 seconds
   (1.8 seconds without answers); 26% of answers were already outdated when they arrived, and another 217,000 tasks were superseded by newer requests before being judged, and were not judged.
   Real status changes caused by answers: 113,614, almost all "possible → not eligible".
6. **Full rerun (current code, default watermark delay 1 second): exactly the same as offline R4** (687,859 status changes, 186,367 pairs). The demo also uses delay 1 second.
7. **All answer-related numbers above come from the stub judge, not from a model.**

## 1. What was done (one-line version)

- Text criteria in the engine are no longer "asked on the spot". Without an accepted answer, the result is "unknown" (reason `awaiting model`), and a request is sent at the same time;
  the same criterion with the same `facts_hash` is asked only once (recorded in the patient state, so restarts and replays never ask again).
- An answer is another kind of input on the patient key. The engine accepts it only when the `facts_hash` it carries equals the **current** hash; otherwise it is dropped and recorded as "outdated" (stale).
- Accepted answers are recorded in the patient state by (criterion, hash) (the "answer book"). Later, when the criterion is hit again and the hash has not changed, it is used directly and not asked again.
- When a (patient, trial) pair is not ruled out, all its text criteria waiting to be asked are asked at once; if an answer rules the pair out, the cascade stops and the rest are not asked.
- An answer takes effect at the moment it arrives, by the patient's own clock; the status change's `trigger` is recorded as `answer`.
- `Result` stores evidence, tier, model, confidence, prompt version, answer time, and request ID (`Result.evidence`).
- Without answers, not a single old number changes (R4, all old tests, the previous stage's acceptance).

## 2. Offline: engine + answers = recomputing from scratch (B)

Method: `jobs/06_local_replay.py --judge stub`. The stub judge's verdict is determined only by (criterion, facts_hash) (about 40% met, 30% not met,
30% unknown, `ctm.match.judging.stub_verdict`). Answers arrive `--answer-delay` simulated seconds after the request (0 = delivered as soon as the step that sent the request finishes).
At every checkpoint (every 6 simulated months), a subset of patients is recomputed with `full_recompute` (from scratch with the same answer book) and compared item by item with the incremental result.

| Run | Patients | Requests | vs no answers | Answers: received / accepted / outdated / pair no longer tracked | Compared item by item | Mismatches |
|---|---|---|---|---|---|---|
| No answers (`--judge none`) | 1,000 | 158,909 | — | 0 | 1,390,577 criterion results | **0** |
| Stub, delay 0 | 1,000 | 102,793 | −35.3% | 102,793 / 102,755 / 38 / 0 | 1,356,553 | **0** |
| Stub, delay 7 days | 1,000 | 104,533 | −34.2% | 104,312 / 87,015 / 17,091 / 206 | 1,357,044 | **0** |
| No answers | All 22,901 | 3,726,197 | — | 0 | — | — |
| Stub, delay 0 | All 22,901 | 2,465,161 | −33.8% | 2,465,161 / 2,464,364 / 797 / 0 | 1,496,096 (5% of patients) | **0** |

- The request count with "no answers" = the old number of judge calls (158,909 / 3,726,197), not one off: every text judgment became a request, and not one was asked twice.
- With answers, about one third fewer questions: a "not met" answer rules the pair out, so the cascade stops asking the pair's remaining criteria; the answer book means the same facts are never asked a second time.
- Even delay 0 has 38 outdated answers: within the same second, a timer fired before that second's events, and the request it sent carried the hash from before the events; when the answer arrived the events were already in. This is correct.
- Delay 7 days: 16% of answers are outdated (the patient had new records within those 7 days) and are dropped; new questions have already been sent. 206 answers arrived when the pair was no longer tracked (patient died).

**Without answers nothing changes (A)**: the metrics of the full R4 run (`R4_recheck_after_async`) and of the run before the change (`R4_pilot_v2_now_untrack_cascade`)
are identical item by item (only partition timing differs); judge calls 3,726,197, status changes 687,859; item-by-item comparison of 5% of patients, 1,530,465 items, 0 mismatches.
R4 for 1,000 patients: status changes 28,127, requests 158,909, the same as before.

## 3. What a request carries and where it is stored (C)

Each request carries: `request_id` (first 24 characters of the SHA-1 of patient|criterion|hash, deterministic), patient, trial, criterion, criterion text, `inclusion/exclusion`,
simulated time, `facts_hash`, `facts`. `facts` is generated by `ctm.match.facts.fact_view` and is exactly the facts the engine uses to compute the hash
(the keys matched by the criterion's `text_depends_on`), in the same format as `ctm/judge/facts.py` (age, sex, time of death, each key's display name and time span/result/time point),
without event numbers. `ctm.match.facts.criterion_facts(criterion, state)` returns (fact view, hash) in one call; the hash algorithm is unchanged.

**Is facts_hash independent of patient identity? No.** The hash includes each fact's event number, so two patients' hashes are almost never the same;
only when "there is not a single fact it depends on" is the hash of the empty set the same for all patients.

| | 1,000 patients | All 22,901 patients |
|---|---|---|
| Requests | 158,909 | 3,726,197 |
| Distinct (criterion, facts_hash) | 154,188 (−3.0%) | 3,616,451 (−2.9%) |
| Of which shared by several patients | 141, covering 4,862 requests (all empty facts) | 163 |
| Requests with empty facts | 4,866 | 109,910 |
| Distinct (criterion, fact view without numbers) | 126,990 (−20.1%) | Not computed |

So a task table keyed by (criterion, facts_hash) has almost one task per request, with very little fan-out (only for empty facts).
Deduplicating by **the fact view without event numbers** would cut another 20% for 1,000 patients: the same patient repeatedly shows "the same visible facts" (the same lab test on the same day comes again,
with a different event number but the same visible content). This cache key should be decided on the judge side (it decides what to look at); it was not done here, only the numbers are given.

Fact view size (200 patients, 27,556 requests): JSON average 6.1 KB, median 2.9 KB, 90th percentile 15.6 KB, max 62 KB.
So the storage scheme is: each (criterion, facts_hash) is stored **once** in `judge_tasks`, zlib-compressed (`facts_z`); `judge_requests` has one row per request and does not store facts.

Tables (`src/ctm/store/schema.sql`):

| Table | What one row is | Who writes it |
|---|---|---|
| `judge_requests` | One request (with added `request_id`, `criterion_kind`) | The stream's database write (idempotent per batch) |
| `judge_tasks` | One (criterion, facts_hash): fact view, `open/answered`, the answer's fields | Inserted by the database write (`ON CONFLICT DO NOTHING`, in the same transaction as the batch); the bridge writes answers |
| `judge_deliveries` | The answer to one request has been sent to Kafka | The bridge (after Kafka acknowledges) |
| `judge_answers` | What the stream did with each answer message: accepted / outdated / duplicate / not tracked, after which event batch, simulated time, group | The stream's database write (idempotent per batch) |

## 4. Streaming: the bridge and the stateful operator (D)

```
Spark stateful operator ──(request rows + fact view)──> PostgreSQL judge_requests / judge_tasks
        ^                                              │
        │  patient-events topic (same partition)       │  jobs/11_judge_bridge.py:
        │  kind = judge_answer, key = patient, no ts   │  read open tasks → judge (swappable) → write answers → send answer messages
        └──────────────────────────────────────────────┘
```

- **Answers go through the same topic with the same key**, without `ts`: in Spark their event time is null, so they **do not take part in the watermark** (they never hold back timers) and **are never dropped as late**
  (comparison of a null with the watermark is never true). The operator processes a patient's messages in Kafka offset order: whatever events an answer is queued behind, it takes effect after those events, by the patient's clock at that moment;
  if the events of the second before it have not all arrived, it waits along with them in `pend`.
- **Reproducible**: given the message order in Kafka, the result is deterministic. The operator records where each answer landed in `judge_answers`
  (`after_bursts` = number of event batches processed before it, `at` = simulated clock, `grp` = answers processed together in the same call).
- **No duplicates, nothing lost**: a rerun batch (Spark redoing it from the checkpoint) writes exactly the same rows, and the database write deletes before inserting; answers are recorded in the patient state by (criterion, hash),
  so if the same answer comes twice, the second is recorded as "duplicate" and changes nothing. The bridge records `judge_deliveries` only after Kafka acknowledges;
  if it crashes in between, on restart it resends those "answered, delivery not recorded" (they become "duplicate", without affecting results); if it crashes before the judge answers, the task is still `open` and is judged again.
- **The judge is swappable**: `--judge module:function`, the interface is the contract's `judge(requests) -> answers`. The default stub is `ctm.match.judging:stub_judge`,
  which does not import `ctm.judge`.
- One (criterion, facts_hash) is judged only once; its answer is sent to every request with this (criterion, hash) (each patient's own `request_id`).
  When a later batch asks again about a task already answered, the bridge finds it with a cursor on `judge_requests.batch_id` and sends the existing answer directly.

## 5. Acceptance: streaming + stub = offline fed the same answers (E)

**Result: identical.** 1,000 patients (the same sample as offline), `scripts/stream_async.py acceptance`, report in
`data/processed/stream/async/acc_async.json`, comparison details in `acc_async_compare.json`, logs in `acc_async_logs/`.

Method:

1. When building the initial state, add `--async-judge`: the initial computation on 2016-11-01 sends 7,707 requests (batch −1).
2. The stream stays on (`--trigger "0 seconds"`, at most 20,000 per batch, watermark delay 1 second), and the bridge stays on (default: priority, answer only the latest);
   the replayer writes the 800,079 events of 10 years for 1,000 patients into the topic at **2 seconds per simulated month** (241 seconds of wall clock).
   So answers come back **interleaved with events**, not all piled up at the end.
3. Four interruptions midway:
   - The first bridge hard-exits after the 3rd flush and before recording `judge_deliveries` (test hook): 831 answers were already in Kafka but delivery was not recorded;
     the restarted bridge sent them again → on the stream side 788 were recorded as "duplicate" and the rest as "outdated"; results are not affected;
   - The first stream process hard-exits in batch 12 **after the database commit** and before Spark recorded the batch as done (test hook): after restart Spark redoes batch 12,
     the database write first deletes the 488 rows written last time and then writes (`batch_metrics.attempts = 2`); no duplicates;
   - After batch 42 commits, `docker kill` the stream, restart from the checkpoint;
   - About 30 seconds later, the bridge is force-killed (TerminateProcess); after restart it first resends those "answered, delivery not recorded".
4. After the replay, send the end tick; wait until the stream stops by itself after 60 seconds without input, and the bridge stops too; then run the bridge and the stream once more in turn, and confirm there are no `open` tasks
   and no "answered but not delivered" requests (it was already 0 the first time).
5. Export the timetable from `judge_answers` (86,427 answer messages, ordered by batch, source, sequence),
   and feed it to the offline replay with `jobs/06 --judge schedule` (and at every checkpoint run `full_recompute` on all 1,000 patients for an item-by-item comparison).
6. `scripts/stream_compare.py` compares status changes, the final status of each pair, counters, and the candidate view.

| Comparison | Offline | Streaming | Different |
|---|---|---|---|
| Status changes (including count changes with the same status) | 74,626 | 74,626 | 0 |
| Final status of each pair | 7,705 | 7,705 | 0 |
| Engine counters (requests 107,920; answers received 86,427 / accepted 62,078 / outdated 23,375 / duplicate 788 / not tracked 186; evaluations, timers...) | | | 0 items differ |
| Candidate view (number of pending items of each kind) | | | 0 |
| Offline against itself: incremental vs `full_recompute`, 20 checkpoints × 1,000 patients | 1,358,377 criterion results, 116,594 trial statuses | | 0 |

**What "the same answers in the same order" means**: for each answer message it reads, the stream records (`judge_answers`): which patient,
after which event batch of this patient (`after_bursts`), the patient's simulated clock at that moment (`at`), which answers were processed together in the same call (`grp`),
and what the outcome was. The offline replay hands **the same answer objects** to the engine **after the same number of event batches of the same patient, at the same simulated time**, with the same grouping and order.
Everything else (events, timers, candidate gate, i.e. which pairs are tracked) is deterministic anyway. So "identical" means: given the message order in Kafka, the streaming result can be reproduced item by item offline;
and this order depends on the wall clock (how fast the bridge is, when Spark cuts batches), so **it is not guaranteed to be the same between two streaming runs** — that is the nature of asynchrony itself
(the numbers of the first run differ slightly from this one, and both are exactly the same as their own offline replays).

During the first run, a problem in the compare tool was found and fixed: within the same second a pair's changes can go in a loop (timer: not eligible → possible, event: possible → not eligible,
answer: not eligible with 18 items → not eligible with 17 items); the row order within one second in the offline change table is not the order of occurrence, so the old "follow the chain" approach went wrong at the loop and
computed different final statuses for 3 pairs. Now the end point of the second is determined by in/out counts (independent of row order, `ctm.stream.compare.final_pairs`, test added);
the engine's own final state was always the same (candidate view, 0 differences).

Numbers from this run (wall-clock latency is computed only on the 55,027 answers whose "request was sent in a streaming batch and later accepted"):

| Item | Number |
|---|---|
| Requests | 107,920 (initial 7,707); distinct tasks 103,199: judged 80,875, **superseded (not judged) 22,324** |
| Answer messages | 86,427: accepted 62,078, **already outdated on arrival 23,375** (27%), duplicate 788, pair no longer tracked 186 |
| Task verdicts (stub) | Met 32,230, not met 24,308, unknown 24,337 |
| Real status changes caused by answers | 16,163 (possible → not eligible 16,052, possible → eligible 111); every row has `answer_grp` and `answer_requests` filled |
| Request committed → answer applied (committed) | Median 0.96 seconds, 95th percentile 2.2 seconds, 99th percentile 3.5 seconds |
| Of which: answer written into Kafka → applied and committed | Median 0.56 seconds, 95th percentile 0.9 seconds |
| Patient's simulated clock advance between request and answer | Median 6 days, 95th percentile 42 days |
| Rows dropped by the watermark | 0 |

Compared with the first run (when the bridge did not yet "answer only the latest"): outdated answers fell from 45,784 to 23,375, because 22,324 tasks bound to be outdated were skipped before being judged;
the request count is almost the same (107,920 vs 108,121; the difference comes from different answer arrival timing in the two runs).
Outdated answers are still this many because the replay is very fast here: at 2 seconds per simulated month, a 1-second answer round trip is two weeks of simulated time, and the patient often already has new labs.
For demo speed (one simulated month per 10 seconds), see Section 6.

## 6. Demo speed, all patients (E)

`scripts/stream_async.py demo --years 3`, schema `stream_demo_async`, report `data/processed/stream/async/demo_async.json`.
All 22,901 patients, `--async-judge`, watermark delay 1 second, no limit on messages per batch, `local[16]`, 24 shuffle partitions; the bridge uses the stub judge with default settings
(priority order, answer only the latest, at most 5,000 tasks per round). First the bridge answers the 178,235 requests of the initial computation (107,230 tasks; the rest superseded)
and the stream consumes them (107 seconds; these requests have only 107,230 distinct tasks: 71,161 of the requests have not a single relevant fact and share 156 empty-fact tasks), then the 5,179,787 events from 2016-11 to 2019-11 are replayed at **about 10 seconds per simulated month** (360 seconds of wall clock).

| Item | Number |
|---|---|
| Requests | 843,565 (initial 178,235); distinct tasks 758,863: judged 541,944, superseded (not judged) 216,919 (involving 216,919 requests) |
| Answer messages | 626,646: accepted 462,452, already outdated on arrival 161,536 (26%), pair no longer tracked 2,658 |
| Real status changes caused by answers | 113,614 (possible → not eligible 112,757, possible → eligible 857); caused by events 89,012, timers 8,732, newly entered pairs 22,479 |
| Final | Eligible 2,141, possible 29,836, not eligible 94,970 (stub verdicts, not real) |
| Fact views (compressed) stored in `judge_tasks` | 805 MB |
| Rows dropped by the watermark | 0 |

Latency (wall clock; counted only for the 284,217 requests sent in streaming batches after the replay started and later accepted):

| Segment | Median | 95th percentile | 99th percentile |
|---|---|---|---|
| Event written into Kafka → its result and requests committed in PostgreSQL | 7.2 seconds | 15 seconds | 17 seconds |
| Request committed → the bridge has the task answered | 3.6 seconds | 56 seconds | 137 seconds |
| Task answered → answer written into Kafka | 0.3 seconds | 0.8 seconds | — |
| Answer written into Kafka → applied and committed | 5.7 seconds | 14.5 seconds | 16.7 seconds |
| **Request committed → answer applied (total)** | **10 seconds** | **65 seconds** | **140 seconds** |
| Patient's simulated clock advance during this time | 0.4 days | 64 days | 233 days |

How to read it:

- Much slower than the demo without answers (previous stage: event → result median 1.8 seconds): the median micro-batch went from 1.2 seconds to 3.6 seconds (95th percentile 8.3 seconds).
  The extra time comes from generating and compressing the fact view for every request and writing it into `judge_tasks`, and from answer messages being input too.
- The bridge is another bottleneck: each round (first mark "superseded", then take 5,000 tasks by priority, judge, send) takes about 4 seconds, and under a backlog the tasks at the back wait tens of seconds.
  The stub judge itself takes almost no time; after switching to a real model (local, 1–2 judgments per second), this bridge overhead no longer matters and the judge becomes the bottleneck;
  only then do "answer only the latest" and priority really matter.
- At this speed, a quarter of the answers are already outdated on arrival, and another 216,919 tasks are superseded before being judged (costing nothing).
  With the stub judge, about 12,000 new tasks to judge per simulated month ((541,944 − 107,230) / 36 months); for all patients, a local model at 1–2 judgments per second falls far behind
  a demo speed of 10 seconds per simulated month, so the demo must either slow down or connect only some patients/trials to the real judge.

## 7. Full streaming vs offline compared once more (F)

The previous stage's full comparison ran with watermark delay 0 and before the "pair that came in and was removed in the same batch" was fixed. This time it was rerun with **the current code and default settings**
(synchronous judging, i.e. no answers, watermark delay 1 second, `local[16]`, 24 shuffle partitions, at most 200,000 per batch):
`stream_perf.py prefill / init / full`, then `stream_compare.py --schema stream_perf_full --init-schema stream_perf
--reference data/processed/replay/R4_recheck_after_async` (R4 full run, code after the change).

| Comparison | Offline R4 | Streaming | Different |
|---|---|---|---|
| Status changes | 687,859 | 687,859 | 0 |
| Final status of each pair | 186,367 | 186,367 | 0 |
| Counters, candidate view, `pair_status` table | | | 0 |
| Rows where `to_confirm` differs | | 12,877 | All explainable (the same pair changed twice on the same day) |
| Rows dropped by the watermark | | 0 | |

**Exactly the same.** This time 19,185,859 events took 813 seconds (23,600 per second, batch median 8.4 seconds, memory peak 11.1 GiB);
the previous stage's v3 took 648 seconds (29,600 per second). About 20% slower; the cause was not investigated in detail (in synchronous mode the new code only adds two empty columns to the judge rows;
it may be related to the machine's load at the time). Result files: `data/processed/stream/perf/full_all_l16_sp24_v4.json`, `full_compare_v4.json`.

The demo (Section 6) also used watermark delay 1 second.

## 8. What a real judging service must provide

1. A function `judge(requests) -> answers` (batch in, batch out; any order; may leave some requests unanswered for now, and they will be given again in the next round).
   The request and answer fields are the contract's fields; `verdict` only says "whether the criterion text holds for this patient"; inclusion/exclusion is handled by the engine.
2. An answer must carry back `criterion_id` and `facts_hash` unchanged (the bridge finds the task by these two); `request_id` and `patient_id` are filled in by the bridge for each request.
3. Answers for the same (criterion, facts_hash) should be stable (judging again may give a different answer, but the bridge accepts only the first one, while the task is still `open`).
4. Throughput: for all patients, about 107,000 tasks must be answered once at the start (initial computation), then about 12,000 per simulated month (with the stub judge, Section 6;
   real answers have a different distribution, so the number will change); the slower the answers, the more are outdated and superseded (Sections 5 and 6).
5. Suggested cache key: "criterion + fact view without event numbers" (see Section 3; saves about another 20%); this affects only the judge side, and the engine does not need to change.

## 9. Decisions needed

1. **Too many outdated answers: should we "wait a while before asking"?** When the facts change the hash changes, and a slow answer becomes void: at demo speed 26% of answers are already outdated on arrival,
   and another 22–29% of tasks are superseded before being judged. A real model at 1–2 judgments per second is much slower than the stub, so the void share will only be higher. Options:
   (a) keep as is (answer only the latest, skip superseded); (b) after the facts of a (patient, criterion) change, wait until it has been quiet for some simulated time before asking (less money, results a bit later);
   (c) later change the hash to be content-based (without event numbers), so the same visible content does not count as a change (Section 3: about 20% fewer; all hashes would change). This is an open decision.
2. **Schema `stream` now holds the acceptance results with stub answers**, and many "possible → not eligible" on the web page are fake. For a demo with real statuses,
   either use the results of synchronous mode (no answers), or wait for a real judge to be connected. Whether to keep a separate synchronous acceptance outside `stream` needs to be decided.
3. **Demo speed and judge throughput do not match**: for all patients at one simulated month per 10 seconds, about 1,200 new tasks per second (about 12,000 per simulated month, with the stub), while a local model does 1–2 per second, three orders of magnitude apart.
   For the demo: slow down the replay, connect only some trials/patients, or rate-limit the bridge with `--max-per-hour` (the rest stay "waiting for model"); this needs to be decided.
4. **How long to keep fact views**: `judge_tasks.facts_z` is 136 MB for 1,000 patients, 805 MB for all patients over 3 years. They can be cleared after answering (keeping only the hash), or kept for audit.
5. **`tier` under fan-out**: when one task's answer is sent to several patients, the `tier` given by the judge is currently copied as is; whether to mark the copies as `cache`.
6. **Bridge overhead**: currently about 4 seconds per round (for all patients), mostly SQL (marking "superseded" scans all open tasks). Not a bottleneck once a real judge is connected;
   to be faster, the "superseded" check could be run only on newly arrived requests.

## 10. Additions for the web layer and the judging service (two follow-up items)

**What the web layer needs:**

| Requirement | What was done |
|---|---|
| 1. Indexes `status_changes(ts)`, `judge_answers(patient_id, criterion_id)` | Added (`status_changes_ts`, `judge_answers_patient`), plus `judge_requests(patient_id, criterion_id)` (needed by the bridge's "answer only the latest") |
| 2. Status changes caused by answers point back to the answer | New `status_changes` columns `answer_grp` (= `judge_answers.grp`; together with the patient it uniquely identifies that call) and `answer_requests` (the `request_id`s of the accepted answers for the criteria involved in this change, separated by `|`). These two columns are empty for rows with other triggers |
| 3. `batch_metrics.answers_applied`, `answers_stale` | Added two columns, written for each batch |
| 4. Store more evidence for each failed criterion | Cap changed from 3 to 10; when truncated, a 4th element = total evidence count is appended after `[criterion, status, evidence]`. Cost below |
| 5. Evidence for pending rule items (`rule_unknown`, `partial_rule`) | New `pair_status` column `pending_evidence`: `{criterion_id: [evidence, at most 3]}`, only for these two kinds and only when the engine has evidence. The format of `pending_criteria` is unchanged. This is only a summary in the database write; the engine and the equivalence checks are not affected |
| 6. A separate schema for the demo | See "Separate demo schema" in Section 11 |

All new columns are additions (`ALTER TABLE ... ADD COLUMN IF NOT EXISTS`); nothing renamed, no columns dropped; the `web_dev` schema was never touched.
Size of items 4 and 5: before the change (evidence cap 3, no `pending_evidence`), the 1,000-patient acceptance's `pair_status` had 7,705 rows,
`failed_criteria` averaged 360 bytes, whole rows averaged 882 bytes, 6.8 MB total. After the change (the last acceptance in Section 5): `failed_criteria` averages 347 bytes (almost unchanged: of 7,936 failed criteria only 9 have more than 3 pieces of evidence,
none more than 10), `pending_evidence` is filled for 4,174 pairs, averaging 405 bytes; whole rows average 1,051 bytes, 8.1 MB total (+19%, almost all from `pending_evidence`).
For the full run, at 186,000 pairs, the estimate is about 30 MB more.

**Problems found and requirements from the judging service side:**

| Requirement | What was done / who does it |
|---|---|
| 1. Most requests will become outdated: before judging, skip tasks already superseded by a newer request of the same (patient, criterion), record them as "superseded", and count them separately from "found outdated only when the answer arrived" | Each round, the bridge first marks such tasks `superseded` (`judge_tasks.status`), and does not judge or send them. Test: every request of this task has a later (batch, source, sequence) request from the same patient, same criterion, with a different hash. Facts only grow, so an old hash can never become current again, and skipping is safe. The number of requests the engine sends is unchanged (still comparable with R4). The two counts are reported separately: the number of `superseded` in `judge_tasks`, and the number of `stale` in `judge_answers` |
| 2. Priority: how many items each pair still has left | When taking tasks, the bridge joins `pair_status` (by the patient and trial of the task's first request) and takes them by `to_confirm` ascending, then by time (`--order priority`, default; `fifo` by time). Requests handed to the judge carry two extra fields, `pair_blocking` and `pair_to_confirm` (additional fields outside the contract) |
| 3. Only one core function for the fact view | Already exists: `ctm.match.facts`. `FactHasher`, `facts_hash`, `select_keys`, `fact_view` in `ctm.judge.facts` can be replaced directly with `from ctm.match.facts import FactHasher, facts_hash, select_keys, fact_view` (same signatures; `as_of` of `fact_view` can be omitted in the core); to get the view and the hash at once, use `ctm.match.facts.criterion_facts(criterion, state, as_of)`. Compared one by one on 60 patients, 8,161 requests: the views and hashes on both sides are all identical. `is_uninformative` and `render_view` belong to the service and stay there |
| 4. Tasks with empty facts | The bridge does not drop them; it hands them to the judge as usual, with `criterion_kind` in the request; the "empty view: exclusion → not met, inclusion → unknown" shortcut is in the service |
| 5. When the judge is much slower than the requests | The bridge has: bounded (at most `--tasks-per-round` tasks per round; the backlog stays in the database, not in memory), answer only the latest (item 1 above), priority (item 2), and an overall hourly cap `--max-per-hour`. The service must do: choosing local or cloud, **an hourly cap on cloud calls** (the bridge does not know which answers went to the cloud), model concurrency, retry on failure |
| 6. Content-based hash (without event numbers) | Not done. Just a note: this could share about 17–20% more (Section 3: deduplicating by visible content cuts 20% among 1,000 patients), but all hashes would change; to be decided later |

## 11. Commands

```powershell
# Offline: no answers / stub judge (delay 0 or 7 days) / replay with the answers recorded by the stream
.venv\Scripts\python jobs\06_local_replay.py --sample 1000 --workers 12 --cascade --judge none --consistency-fraction 1
.venv\Scripts\python jobs\06_local_replay.py --sample 1000 --workers 12 --cascade --judge stub --answer-delay 0 --consistency-fraction 1
.venv\Scripts\python jobs\06_local_replay.py --sample 1000 --workers 12 --cascade --judge stub --answer-delay 604800 --consistency-fraction 1
.venv\Scripts\python jobs\06_local_replay.py --sample 1000 --workers 12 --cascade --judge schedule --answer-schedule data\processed\stream\async\acc_async_schedule.jsonl
#   --request-log views: write every request to <output>/_requests/ (for task counts and fact-view dedup statistics)

# Streaming acceptance (1,000 patients, paced replay, docker kill the stream once and crash the bridge twice midway), then compare with offline
.venv\Scripts\python scripts\stream_async.py acceptance
# Demo speed (all patients, one simulated month per 10 seconds, 3 simulated years)
.venv\Scripts\python scripts\stream_async.py demo --years 3

# Manual: add --async-judge to the initial state (run follows it), then open one window each for the stream and the bridge
docker compose run --rm spark python3 jobs/08_stream_match.py init-state --name acc_async --sample 1000 --async-judge
docker compose run --rm --name ctm-stream spark python3 jobs/08_stream_match.py run --name acc_async --trigger "0 seconds"
.venv\Scripts\python jobs\11_judge_bridge.py --schema stream
```

**Separate demo schema (`stream_demo`)**, created or cleared before each demo (does not touch `stream` or `web_dev`):

```powershell
# 1. Clear and rebuild schema stream_demo (DROP SCHEMA stream_demo CASCADE + create tables)
.venv\Scripts\python -m ctm.store.apply --schema stream_demo --reset
# 2. Clear the Kafka topic (there is only one topic, shared by acceptance and demo; after clearing, the acceptance results in schema stream remain, but can no longer be replayed from the topic)
.venv\Scripts\python jobs\07_replay_to_kafka.py topics --recreate
# 3. Delete this demo's checkpoint and initial state, and the replayer position
docker compose run --rm --no-deps spark python3 jobs/08_stream_match.py clean --name demo
Remove-Item data\processed\stream\replayer\demo.json -ErrorAction SilentlyContinue
# 4. Initial state (all patients; add --async-judge to get answers)
docker compose run --rm spark python3 jobs/08_stream_match.py init-state --name demo --schema stream_demo --sample 0 --async-judge
# 5. Three windows: stream, bridge, replayer (first send a tick one second before the first event)
docker compose run --rm --name ctm-stream spark python3 jobs/08_stream_match.py run --name demo --schema stream_demo --trigger "0 seconds" --max-offsets 0
.venv\Scripts\python jobs\11_judge_bridge.py --schema stream_demo
.venv\Scripts\python jobs\07_replay_to_kafka.py tick --at 2016-10-31T23:59:59Z
.venv\Scripts\python jobs\07_replay_to_kafka.py run --sample 0 --speed 263000 --state data\processed\stream\replayer\demo.json
```

`scripts/stream_async.py demo --schema stream_demo --name demo` does all of the above in one go (the default schema is `stream_demo_async`).

Tests: `tests/replay/test_async_judge.py` (engine + answers = recomputing from scratch, outdated, duplicate, blob round trip),
`tests/stream/test_async_stream.py` (simulated stream without Spark + local bridge, answers 1–3 batches late, split batches, pure mode, every answer sent twice,
all identical item by item to offline fed the same answers).
