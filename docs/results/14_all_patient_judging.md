# 14 Paid judging over all patients: pairs with ≤2 items left, Haiku 5.5, actual spend $7.78

The drain ran from 2026-11-26 23:20 to 2026-11-27 01:07 (local time, same below); this document was started in the early hours of 2026-11-27, and sections 4 and 7 were added on 2026-11-28.
Schema `stream_fpop` (all 22,901 patients, rules `full_a_conv3`, stream already run through to 2026-11-01).
Haiku 5.5 only (Batch API, adaptive thinking, effort low, max_tokens 2000, prompt judge-v2, direct answer for no-facts on),
no Sonnet review. The scope set for this step was "run ≤2 items"; the cap for this step was $9.70.

## Conclusions

1. **Cost (measured, ledger): $7.783867**, 58,624 paid requests, **$0.0001328** per request on average.
   - **The actual price per request was 24% higher than the $0.000107 used in the estimate.** The estimate (document 13) was 60,043 paid requests × $0.000107 = $6.42, pessimistic estimate $9.64.
   - The total cost was only 21% above $6.42 because there were fewer paid requests than estimated (58,624 vs 60,043: more cache hits, and re-selection asked 769 fewer tasks). The underestimate of the unit price was partly offset by the overestimate of the request count; this does not mean the unit price was estimated well.
   - Within this step's cap of $9.70 (80% used).
   - The average price rose chunk by chunk: $0.000112 → $0.000149. The cause was not investigated.
   - Judge ledger total: $14.651860 → **$22.435727**.
2. **Results (measured)**: at the start 45,143 pairs had ≤2 items left; after judging:

| Result | Pairs |
|---|---|
| Ruled out by answers | 27,468 |
| Became "eligible" (0 items left) | 1,473 |
| Still 1 item left | 10,036 |
| Still 2 items left | 6,166 |

   - Most of what remains is criteria answered "uncertain", or items the judge cannot answer, such as human confirmation or missing data.
3. **Correctness (measured)**: the same answers the stream applied were fed to the offline replay and compared row by row on the 7,078 patients who received answers (section 4).
   - Final status of each pair: 3,472,899 pairs, **0 different**; the `pair_status` table and the candidate view are also fully identical.
   - State changes: 15,416,652 on each side, **2 differ** (2 on each side, 4 rows in total). Both are in stream batches 5 and 47; only the "which criteria changed" and triggering event columns differ, while status and items left are the same. So the comparison script's verdict is "not fully identical".
   - The cause was found: within the same second, offline first steps through a fixed point (in case 1 it is an answer coming due, in case 2 it is midnight); the timer fires in a separate call and records its criteria separately. The stream records timer and event in one call. The two offline runs agree with each other.
   - Engine counters were not compared (the stream's counters are totals over all patients and cannot be restricted to these 7,078).
4. **Process**:
   - The stream was launched once from the `fpop` checkpoint and kept running (6,458 seconds) without interruption.
   - The drain was split into 8 chunks (a 500-task smoke test first, then 7 chunks), one process per chunk.
   - Re-selection before each chunk: pairs ruled out by earlier answers are not asked in the next chunk (769 fewer tasks asked in total because of this).
   - No error results, no batches that failed as a whole, no double entries; **3 unparseable answers** (2 in chunk 2, 1 in chunk 3, as recorded in both the log and the batch files).
5. **Incident (around 2:43 a.m. on 2026-11-27)**: when the section 4 comparison was first run, the old comparison script read all rows from both sides into memory, grew to about 61 GB, exhausted the host memory, and every program crashed; no result was produced. It has been changed to compare in chunks, and heavy host-side scripts now have a hard memory cap (section 7).

## 1. Cost and batches (measured)

| Chunk | Tasks | Paid requests | Cost | Average price | Batch from submission to retrieval | Process time for this chunk | Wait for the stream to apply answers |
|---|---|---|---|---|---|---|---|
| 1 (smoke) | 500 | 487 | $0.054738 | $0.0001124 | 428 seconds | 441 seconds | 30 seconds |
| 2 | 10,000 | 9,534 | $1.128222 | $0.0001183 | 766 seconds | 848 seconds | 105 seconds |
| 3 | 10,000 | 9,436 | $1.165915 | $0.0001236 | 767 seconds | 847 seconds | 60 seconds |
| 4 | 10,000 | 9,481 | $1.269161 | $0.0001339 | 787 seconds | 866 seconds | 45 seconds |
| 5 | 10,000 | 9,380 | $1.271658 | $0.0001356 | 737 seconds | 831 seconds | 45 seconds |
| 6 | 10,000 | 9,395 | $1.299294 | $0.0001383 | 768 seconds | 843 seconds | 45 seconds |
| 7 | 10,000 | 9,477 | $1.380787 | $0.0001457 | 616 seconds | 698 seconds | 45 seconds |
| 8 | 1,516 | 1,434 | $0.214093 | $0.0001493 | 457 seconds | 492 seconds | 30 seconds |
| Total | 62,016 | 58,624 | $7.783867 | $0.0001328 | | 1 hour 46 minutes from the start of the smoke test to the end | |

- Where the 62,016 tasks sent went:
  - 58,621 paid and answered;
  - 3 paid but the answer was unparseable (no answer; the task was not marked as answered);
  - 3,386 cache hits (`cache.sqlite`);
  - 6 with no facts, answered directly.
  - Total 58,621 + 3 + 3,386 + 6 = 62,016; 62,013 answered.
- Tokens (average per paid request): input 750, cache read 767, output 366. Totals: input 43,946,609, cache read 44,958,472, output 21,445,563.
- All `claude-haiku-5-5`, ending with `end_turn`; no double-entry rows in the ledger.
- 0 error results; 0 batches failed as a whole; 3 unparseable (2 in chunk 2, 1 in chunk 3, 0.005% of paid requests). In addition, 1 answer had a known minor format flaw and parsed successfully after a rule-based repair (log `repaired 1`, chunk 2).
- Limits:
  - the drain's `--max-usd 9.70` (at $0.000107, at most about 90,600 requests); 62,016 tasks were actually sent;
  - the judge's `CTM_JUDGE_MAX_USD=24.35` (ledger total); $22.44 at the end;
  - neither limit was triggered or changed; `CTM_JUDGE_ALLOW_OVER_CAP` and `CTM_JUDGE_ESCALATE` were not set.
- Dry run before spending money (`--dry-run --fetch-views --max-to-confirm 2`, `fpop_le2_dryrun.json`): 45,143 pairs, 6,581 patients, 62,785 tasks, of which 62,779 have facts and 6 have none. The task count matches the estimate in document 13.
  - The dry run itself does not subtract the cache; at 62,779 × $0.000107 it gives $6.72; document 13's $6.42 additionally subtracts the estimated 2,736 cache hits (60,043 paid).
  - The actual cache hits were 3,386, more than estimated.
- Drain method: the plain ≤2 selection (not the one-at-a-time round mode); each call sends only one chunk (`--max-requests` raised by one chunk each time), then waits for the stream to apply the answers before starting the next chunk.
  - Re-selection happens before each chunk, so pairs already ruled out and tasks already answered are not sent again.
  - Tasks still to send before each chunk: before chunk 1 62,785 → before chunk 2 62,285 → before chunk 3 52,128 → before chunk 4 41,969 → before chunk 5 31,824 → before chunk 6 21,695 → before chunk 7 11,567 → before chunk 8 1,516 → 0.
  - Compared with "the previous number minus the 10,000 sent (500 for chunk 1)", the numbers before chunks 3–8 were lower by 157, 159, 145, 129, 128, 51 respectively, 769 in total: the pairs of these tasks had already been ruled out by earlier answers.
  - This is the same as the sample run's "ask everything at once" (also one process per chunk).
  - If it were run in one process in one go, `BatchDrain.run` selects only once at the start and does not drop anything midway.

## 2. Answers and results (measured)

Task verdicts (including cache and direct answers for no-facts):

| | Met | Not met | Uncertain |
|---|---|---|---|
| Inclusion criteria (36,361) | 3,880 | 20,819 | 11,662 |
| Exclusion criteria (25,652) | 10,241 | 10,304 | 5,107 |

- Paid answers only:
  - inclusion criteria "not met" 19,809 / 34,093 = 58.1%;
  - exclusion criteria "met" 9,780 / 24,528 = 39.9%.
  - Both are much higher than the rates measured in the sample run (36.7%, 15.9%). This run selected pairs with ≤2 items left, which are exactly the pairs closer to a final verdict.
  - So the "expected 18,234 rule-out tasks" estimated from the sample rates was too low; the tasks that actually gave a rule-out verdict were 31,060.
- Deliveries (each task's answer is sent to every patient that made the same request): 65,928.
  - 65,040 applied; 214 voided (facts had changed); 674 for pairs no longer tracked (another answer in the same chunk had ruled the pair out first).
- 36,957 state changes caused by answers (written through the parallel sink), new batches 53–67.
  - 27,577 turned to ruled out, 1,473 turned to eligible, 7,907 still "possible" but with a changed number of items left.

Distribution of items left (pairs still tracked):

| | Before | After |
|---|---|---|
| Eligible (0 left) | 15,046 | 16,519 |
| 1 item left | 29,463 | 31,299 |
| 2 items left | 88,141 | 57,701 |
| 3 or more items left | 1,293,461 | 1,293,124 |
| Ruled out | 1,705,540 | 1,733,008 |

- "1 item left" grew: a pair that had 2 items left becomes 1 item left when one item is answered met or not met without ruling it out.
- On the 45,143 pairs in the ≤2 selection:
  - before: 1 item left 8,200, 2 items left 36,943;
  - after: ruled out 27,468, eligible 1,473, 1 item left 10,036, 2 items left 6,166.
- Items still pending on candidates (not ruled out): 3,471,873 of the judge kind (text). Of these, 15,149 were already answered "uncertain", 69,323 have a task but are not in the ≤2 selection, and the rest never entered a selection.

## 3. Stream

- Launched once from the `fpop` checkpoint with the resume 3 settings (48 partitions, `MALLOC_ARENA_MAX=2`, checkpoint retention 3 batches), kept running throughout the drain, 6,458 seconds in total, stopped cleanly with SIGTERM (last batch 68).
- Watchdog (every 30 seconds, `fpop_le2_mem.jsonl`, 199 samples): VM available memory at least 5.6 GiB; D drive free 127.2 → 126.4 GiB (drain log); virtual disk file 127.44 → 128.21 GB.
- Each chunk's answers were applied by the stream within 30–105 seconds (the row count of `judge_answers` caught up with the delivery count). In the batches that applied answers, the sink merge took at most 2.3 seconds.

## 4. Correctness (offline replay, subset; measured, 2026-11-28)

Method:
- The subset is all patients who received answers (those that appear in `judge_answers`, 7,078 patients).
- The offline replay `R5J_fpop_le2_subset` replays only these patients, feeding the answers in at the times and groupings the stream actually applied them (`fpop_le2_schedule.jsonl`). The replay took 5,626 seconds (early hours of 2026-11-27).
- Comparison (`scripts/stream_compare.py --patients-file`, in chunks): the stream side takes only these 7,078 patients. What is compared is the same as for 1,000 patients before: state changes (one multiset per patient), the final status of each pair, the `pair_status` table, and the candidate view.

Results (`data/processed/stream/full_rules/fpop_le2_compare.json`):

| Compared | Offline | Stream | Different |
|---|---|---|---|
| State changes (rows) | 15,416,652 | 15,416,652 | 2 only offline, 2 only in the stream |
| Final status of each pair | 3,472,899 | 3,472,899 | 0 |
| `pair_status` table against the change log | | 3,472,899 pairs | 0 missing, 0 with different status |
| Candidate view (final status, items left, kinds of pending items, etc.) | | | 0 |
| Rows where `to_confirm` differs | | | 146,683, all with other changes on the same day (known cause, see `ctm.stream.compare`) |

- Final status: ruled out 2,075,745, possible 1,380,638, eligible 16,516 (the same on both sides).
- Engine counters were **not compared**: the stream's counters are per-batch totals over all patients and cannot be restricted to the subset.

The 2 that differ (1 row on each side for each):

| Patient (first 8 characters) | Trial | Time (UTC) | Change | Offline row | Stream row |
|---|---|---|---|---|---|
| 4e5c746e | NCT06742723 | 2026-10-31 12:30:05, batch 47 | Timer: ruled out (6 left) → ruled out (7 left) | criteria `exc:3` | criteria `exc:3\|inc:6` |
| 7e268fc2 | NCT07789899 | 2018-03-15 00:00:00, batch 5 | Event: possible (12) → ruled out (12) | criteria empty, no event id | criteria `exc:2`, event = this patient's death event |

What was checked (2026-11-28, measured):
- In both cases the same pair has one timer and one event in the same second. The status chain on both sides (from what to what, items left) is the same, and the number of rows in that second is the same (37 rows, 127 rows); only the row in which "which criteria changed" is recorded differs.
- In the second case offline has no event id because both offline and the stream look up the triggering event only when "criteria changed" is non-empty; so at root only the criteria column differs.
- Both are in batches 5 and 47; the answers were applied only in batches 53–67.
- Rows that are "event-triggered with empty criteria" are common in themselves: offline 146,678 rows, the stream (same 7,078 patients) 146,677 rows, a difference of exactly this 1 row.
- The all-patient offline run `R5_full_a_conv3_all` cannot serve as a third party: it was run with `record_status_changes = False` and has no state change table (16,314,423 is only an engine counter).
- Instead, each of these two patients was replayed offline **on its own** (same settings as the subset run, same answer schedule). Three-way comparison with the subset replay and the stream:

| | Single-patient replay (with answer schedule) | Subset replay (7,078 patients) | Stream | Single-patient replay (no answers fed) |
|---|---|---|---|---|
| Case 1 (4e5c746e, criteria on the timer row) | `exc:3` | `exc:3` | `exc:3\|inc:6` | `exc:3\|inc:6` (after dedup) |
| Case 2 (7e268fc2, the death event row) | criteria empty, no event id | criteria empty, no event id | `exc:2`, death event | criteria empty, no event id |
| All state changes of this patient, against the stream | 1 row differs on each side | 1 row differs on each side | — | |
| All state changes of this patient, single against subset | 0 differences | | | |
| Final status | same in all three | | | |

- Conclusion one: **the two offline runs agree; it is the stream that differs from offline**; and this does not depend on whether other patients are in the same replay (a single-patient replay reproduces it).
- Conclusion two, the mechanism (confirmed by reading the code):
  - Before each event, the offline replay first steps to the "fixed points" of that second (midnight, checkpoint, enrolment timer, answer due; `until` in `partition.py`), calling `advance_time` once per fixed point. A timer due in that second fires in this separate call, and its row records only the criteria it changed. The event is then processed in another separate call.
  - The stream has no such fixed points: a timer due in the same second fires in the same call that processes the event (`process_batch` first runs `_advance_to(ts)`). The several rows of the same pair in that second record all criteria changed in that call.
  - In case 1 the fixed point is an answer coming due: this patient's answer is recorded in the schedule at exactly 2026-10-31 12:30:05 (the stream applies answers on the patient's clock). Replaying it once more on its own without feeding answers, offline becomes the same as the stream.
  - In case 2 the fixed point is midnight: the death event is at 2018-03-15 00:00:00, and the patient had events the day before, so offline first closes the day at 00:00:00, and the timer fires in that call. It differs in the same way without feeding answers.
  - Whether status and items left can be affected: in both cases the engine does the same things in the same order (first fire due timers, then process the event); the only difference is whether a few state change rows are recorded in one call or two, so it affects only the "which criteria changed" column and the event id that follows it. In this run, among 15,416,652 rows, status and items left did not differ anywhere, which is consistent with this. However, this comes from reading the code plus this run's data; there is no general proof.
- The comparison script was first checked on the 1,000-patient sample (`stream_judge_1000` against `R5J_sample1000_real_answers`): 747,199 state changes, 156,262 pairs, 0 differences, the same as the old script's report on every item; unit tests also confirmed that changing one row is detected.

Run (measured): 58 chunks (at most 600,000 rows per chunk), 362 seconds, peak process memory 2.78 GB (cap 8 GB).

## 5. Not checked

- Whether the verdicts themselves are correct: synthetic patients have no ground truth. The only reference is the measurement on TrialGPT: Haiku 5.5 with thinking 81.8% correct, 2.75% wrong rule-outs. At that rate, several hundred of the 27,468 ruled-out pairs may be wrong; this cannot be checked here.
- Rule-out answers were not reviewed with Sonnet (it was not in the scope set for this step).
- The offline comparison was done only on the 7,078 patients who received answers (see section 4); the other 15,823 patients received no answers this time, and their results are the stream results already checked in document 13.
- The 2 rows in section 4: the mechanism was confirmed by reading the code and by single-patient replays. There is no all-patient offline state change table, so there was no comparison against the all-patient offline run; nor was it proven in general that this kind of difference only affects the criteria column.
- The comparison script includes "which criteria changed" in the state change comparison, so rows that differ only in how they are recorded are also reported as different; the comparison rules were not changed.
- Engine counters on the subset were not compared.
- The tasks behind the 3 unparseable answers have no answer, and the corresponding pairs stay as they were.
- Why the average price per chunk rose chunk by chunk was not investigated.

## 6. Commands and files

```powershell
# Stream (from checkpoint; kept running throughout the drain)
docker compose run --rm -e SPARK_DRIVER_MEMORY=4g -e MALLOC_ARENA_MAX=2 -e CTM_MIN_BATCHES_TO_RETAIN=3 -e CTM_MIN_DELTAS_FOR_SNAPSHOT=5 --name ctm-stream-full spark python3 jobs/08_stream_match.py run --name fpop --schema stream_fpop --master local[16] --shuffle-partitions 48 --rules full_a_conv3 --topic patient-events-fpop --max-offsets 400000 --judge-rows latest --sink parallel --trigger "0 seconds" --max-idle-s 18000
# Dry run (no cost)
.venv\Scripts\python jobs\11_judge_bridge.py --schema stream_fpop --topic patient-events-fpop --dry-run --fetch-views --max-to-confirm 2 --usd-per-request 0.000107 --max-usd 9.70
# Drain (environment variables CTM_JUDGE_CLOUD=1, CTM_JUDGE_RUN=fpop_le2, CTM_JUDGE_MAX_USD=24.35; one process per chunk)
.venv\Scripts\python jobs\11_judge_bridge.py --schema stream_fpop --topic patient-events-fpop --judge-batch ctm.judge.bridge_adapter:judge_batch --max-to-confirm 2 --usd-per-request 0.000107 --max-usd 9.70 --chunk-size 10000 --max-requests <sent so far + 10000>
#   Controller script data\processed\stream\full_rules\fpop_le2_controller.py (logs fpop_le2_drain.log, fpop_le2_drain_bridge.log)
# Afterwards (no cost)
.venv\Scripts\python scripts\stream_sample_report.py --schema stream_fpop --run fpop_le2 --twin none --out data\processed\stream\full_rules\fpop_le2_report.json
# Comparison (no cost; run under an 8 GB hard cap)
.venv\Scripts\python scripts\run_capped.py --max-gb 8 --json data\processed\stream\full_rules\fpop_le2_compare_run.json -- .venv\Scripts\python scripts\stream_compare.py --schema stream_fpop --reference data\processed\replay\R5J_fpop_le2_subset --patients-file data\processed\stream\full_rules\fpop_le2_subset\patient_ids.txt --out data\processed\stream\full_rules\fpop_le2_compare.json
```

Files (`data/processed/stream/full_rules/`):
- `fpop_le2_spend.json`, `fpop_le2_report.json`;
- `fpop_le2_snapshot_before.json` / `_after.json`;
- `fpop_le2_check_after.json`, `fpop_le2_dryrun.json`;
- `fpop_le2_schedule.jsonl`, `fpop_le2_subset/`;
- `fpop_le2_compare.json`, `fpop_le2_compare_run.json`.

## 7. Incident: the comparison script exhausted host memory (around 2:43 a.m. on 2026-11-27)

- What happened: the section 4 comparison was first run with the old `scripts/stream_compare.py`. The old script was written for 1,000 patients; it turned the whole offline `status_changes.parquet` into a Python list, and also read all of the stream schema's `status_changes` (16,351,380 rows) and `pair_status` (3,720,114 rows) into memory. The process grew to about 61 GB, exhausted the host's virtual memory, and every program crashed; no result was produced. No data was lost, and the results in PostgreSQL were not affected (the section 4 numbers were read later from the same schema).
- Fix one: chunked comparison (now the default).
  - Patients are chunked by row count, at most 600,000 rows per chunk (offline + stream state changes + `pair_status`).
  - The offline side reads Parquet in batches and keeps only the rows of the patients in the chunk; the stream side uses `WHERE patient_id = ANY(...)` (indexed).
  - Every comparison item is per patient, so the counts of the chunks add up to the overall counts.
  - The old read-everything-at-once mode is still there (`--in-memory`), but it refuses inputs larger than 2,000,000 rows.
- Fix two: heavy host-side scripts have a hard memory cap (`src/ctm/memcap.py`).
  - `scripts/run_capped.py --max-gb 8 -- <command>`: puts the command and its child processes into a Windows Job Object and sets a memory cap for the whole group; if exceeded, the whole group is killed and the reason printed, and the calling process is not affected.
  - `stream_compare.py` also sets an 8 GB cap on itself at startup (`--max-gb`, or the environment variable `CTM_MAX_GB`).
  - Measured: a child process asking for 50 MB more each time was killed at a 0.5 GB cap, and the outer process exited normally; a grandchild process over the cap is killed the same way. All of this is written as tests (`tests/test_memcap.py`).
- In `scripts/stream_sample_report.py`, two queries that read millions of rows into Python (totals of pending items on candidate pairs by kind, and the reasons for pending text criteria) were changed to aggregate in PostgreSQL; the re-run report is identical to `fpop_le2_report.json` on every item, with peak memory 0.23 GB.
