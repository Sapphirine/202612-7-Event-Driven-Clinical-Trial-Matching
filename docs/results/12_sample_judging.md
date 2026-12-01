# 12 1,000-patient sample: judging every pending text criterion with the real model

Written 2026-11-26. Schema `stream_judge_1000`: full rule set `full_a_conv3`, 1,000-patient sample, the run whose stream results are identical to offline R5.
Judge: Haiku 5.5 (adaptive thinking, effort low), batch API, **no** Sonnet review. Method: ask everything at once. For every candidate pair and every
text criterion still waiting for an answer, take its latest request and ask once.

## Conclusions

1. **It cost US$12.02** (judge ledger US$2.627640 → US$14.651860). 112,604 paid requests, US$0.0001068 per request on average.
   Adding the 375 requests of the previous day's smoke test, this sample used 112,979 requests and US$12.07 in total. The average price per chunk was between US$0.0000944 and US$0.0001202,
   all below the 0.0002 stop line. No stop condition was triggered.
2. **The results are reproducible**: the 185,017 answers the stream used were fed to the offline replay at the same positions. State changes 747,199 / 747,199 and final per-pair
   rows 156,262 / 156,262 are identical; offline against its own from-scratch recomputation, 3,955,384 criterion results had 0 mismatches. This is the first time this comparison was done with real answers.
3. **Text answers ruled out 21,403 pairs** (42.8% of the 50,014 candidate pairs that had pending text criteria); 64 pairs became "all met".
   Candidate pairs dropped from 63,075 to 41,672.
4. **Among the items candidate pairs still need, text criteria are a minority**: 21,007 text criteria remain, all of which the model answered "unknown"; the rest are "can only be confirmed by a human"
   100,450, "not in the data" 131,293, the part rules cannot judge 40,028, cannot tell inclusion from exclusion 14,857, rule computed "unknown" 9,396.
5. **Asking one at a time in order and stopping at a rule-out** (offline simulation, using the answers saved in this run): in the trial's original order (inclusion first) it takes 87,079 paid requests,
   27% fewer than the 119,205 of asking everything at once, and needs 14 rounds. The "ask the most likely rule-out first" prior in the drain code saves only 18%: the share of inclusion criteria judged "not met"
   (37%) is higher than the share of exclusion criteria judged "met" (16%), so asking inclusion criteria first pays off more. The lower bound (knowing in advance which item rules the pair out) is 74,812 requests (37% fewer).
6. **This run measured only the workload and the distribution of conclusions, not accuracy**: synthetic patients have no ground truth. For accuracy, the only reference is the measurement on TrialGPT
   (Haiku 5.5 with thinking: 81.8% correct on 545 criteria, 2.75% wrong rule-outs).

## 1. How it was run

1. First the `judge1000` stream was started from its checkpoint (Kafka had been restarted: the end offset of topic `patient-events-judge` was 801,181,
   the same as the position read by the checkpoint's last batch; after start there was no re-replay, state changes were still 684,893 rows (684,563 + 330 rows from the smoke test), and the hash of `pair_status` was unchanged).
2. Dry run with fact views fetched first (`--dry-run --fetch-views`, no model calls): 120,451 tasks to ask, of which 118,830 have facts (paid),
   and 1,621 have no facts (the judge service answers them directly, without calling the model); estimate US$14.85, within US$15.50. The view request round trip worked (all current).
3. Drain: only one drain process at a time, sending only one chunk (10,000 tasks); after each chunk, check cost, failure rate, whether the stream applied the answers, and disk space,
   then send the next chunk (`--max-requests` raised by only one chunk each time; the other parameters were the given ones). 12 chunks, wall clock 3 h 08 min (11:45–14:53).

| Chunk | Tasks sent | Paid requests | Cost (USD) | Per request (USD) | Unparseable | Time |
|---|---|---|---|---|---|---|
| 1 | 10,000 | 9,656 | 1.161 | 0.0001202 | 4 | 24 min |
| 2 | 10,000 | 9,733 | 1.013 | 0.0001041 | 8 | 16 min |
| 3 | 10,000 | 9,802 | 1.082 | 0.0001104 | 6 | 16 min |
| 4 | 10,000 | 9,666 | 1.095 | 0.0001133 | 5 | 14 min |
| 5 | 10,000 | 9,628 | 1.066 | 0.0001107 | 2 | 15 min |
| 6 | 10,000 | 8,981 | 0.848 | 0.0000944 | 7 | 14 min |
| 7 | 10,000 | 9,373 | 0.957 | 0.0001021 | 5 | 14 min |
| 8 | 10,000 | 9,500 | 1.028 | 0.0001082 | 9 | 15 min |
| 9 | 10,000 | 9,680 | 0.979 | 0.0001011 | 9 | 14 min |
| 10 | 10,000 | 9,476 | 1.032 | 0.0001089 | 6 | 13 min |
| 11 | 10,000 | 8,994 | 0.958 | 0.0001066 | 10 | 15 min |
| 12 | 8,729 | 8,115 | 0.804 | 0.0000990 | 5 | 13 min |
| Total | 118,729 | 112,604 | 12.024 | 0.0001068 | 76 | 3 h 08 min |

More tasks were sent than paid requests: tasks with no facts and questions already in the answer cache do not call the model.
Each chunk re-selected at its start: for pairs already ruled out by earlier answers, their remaining pending criteria were no longer sent. So "ask everything at once" actually sent only 118,729 + 380 from the smoke test = 119,109 tasks,
not the dry run's 120,451 + 380; another 1,800 tasks were never sent because their pairs had already been ruled out.

## 2. Money

| Item | Value |
|---|---|
| Judge ledger total | before 2.627640, after US$14.651860 (this step 12.024220) |
| Paid requests | 112,604 (plus 375 from the smoke test, 112,979 in total; the ledger records each custom_id only once, 0 double entries) |
| Average per request | US$0.0001068; tokens: uncached input 597, cache read 767, output 293 (cache write about 0.1) |
| Batches | 12 in this step (plus 2 from the smoke test, 14 in total); each batch took 12–15 minutes from submission to retrieval, the first about 14 minutes |
| Failures | 0 result errors; 76 unparseable (0.07%), of which 48 questions were covered by another answer to the same question, and 28 belonged to pairs already ruled out by other answers, so they were not resent |
| Stop reason | all 112,979 `end_turn` |
| Tasks answered without calling the model | 1,626 with no facts; 4,502 from the answer cache (same criterion text, same facts) |

## 3. Results on the stream

The 139,978 pairs tracked at the end of the window ("items left" = all pending items of the pair, of every kind):

| | Ruled out | Candidate, 0 items left (eligible) | 1 item left | 2 items left | 3 or more items left | Candidate total |
|---|---|---|---|---|---|---|
| Before judging (end of replay) | 76,903 | 668 | 1,333 | 3,879 | 57,195 | 63,075 |
| After judging | 98,306 | 732 | 1,409 | 3,383 | 36,148 | 41,672 |

- Pairs ruled out by text answers: 21,403 (distinct pairs in the state changes with `trigger = answer` that went from candidate to not eligible).
- Pairs that answers turned into "all met": 64.
- Answers sent to latest requests 185,017 times: the stream accepted 175,312, 4,443 were stale, 5,262 were for pairs no longer tracked. The stale and untracked ones all come from shared "no facts" tasks
  (one answer is sent to every latest request of the patients that share this task; for some of them the pair was already ruled out or the facts had changed), and the engine drops them by the rules.

Conclusions of answered tasks (all tasks, including no-facts and cached ones; paid requests only in parentheses):

| Criterion kind | Met | Not met | Unknown | Total |
|---|---|---|---|---|
| Exclusion criteria | 11,225 (10,247) | 46,929 (43,797) | 12,538 (12,061) | 70,692 |
| Inclusion criteria | 11,577 (11,249) | 16,500 (16,116) | 16,872 (16,176) | 44,949 |
| Cannot tell inclusion/exclusion | 599 (599) | 2,206 (2,081) | 585 (577) | 3,390 |

- Conclusions that can rule a pair out: inclusion "not met" 16,500 / 44,949 (36.7%), exclusion "met" 11,225 / 70,692 (15.9%).
- Criteria where inclusion/exclusion cannot be told apart cannot rule anything out, whatever the conclusion.

After judging, the items the 41,672 candidate pairs still need (a pair can have several):

| Kind | Items |
|---|---|
| Not in the data (unobservable) | 131,293 |
| Can only be confirmed by a human (human) | 100,450 |
| Part the rules cannot judge (partial rule) | 40,028 |
| Text criteria | 21,007 (all answered "unknown" by the model; none were left unasked) |
| Cannot tell inclusion/exclusion | 14,857 |
| Rule computed "unknown" | 9,396 |

## 4. Are the results reproducible

The 185,017 answers the stream processed were exported with the positions where they landed (after which event batch, the patient's simulated clock at that time, the grouping within the same processing step),
fed to the offline replay with `jobs/06 --judge schedule` (same 1,000 patients, same rules), and then compared with the stream:

| Comparison | Offline | Stream | Different |
|---|---|---|---|
| State changes | 747,199 | 747,199 | 0 |
| Final per-pair rows | 156,262 | 156,262 | 0 |
| Counters, candidate view, `pair_status` table | | | 0 |
| Rows where `to_confirm` differs | | 7,076 | all explainable (same pair changed twice on the same day) |
| Offline against itself: incremental vs from-scratch recomputation (10% of patients, 20 checkpoints) | 3,955,384 criterion results | | 0 |

## 5. How much asking one at a time would save (offline simulation, no cost)

`scripts/ask_order_analysis.py`, using the answers saved in this run. Rules:

- Pending items per pair = the latest request of each text criterion that was waiting for an answer at the end of the replay (50,014 pairs, 159,712 items, 120,831 distinct tasks).
- **"Rule out the pair"** = an inclusion criterion answered "not met", or an exclusion criterion answered "met". "Unknown", the other conclusion, and criteria where inclusion/exclusion cannot be told apart do not rule out.
- In each round, every pair that is still a candidate and still has unasked items asks one item (in order); all tasks asked in the round form one batch. A task shared by several pairs is asked only once,
  and the answer applies to all of those pairs. Once an answer rules a pair out, the pair stops. **A pair that is never ruled out must ask all its items, whatever the order.**
- Paid = distinct tasks asked that have facts. The 1,800 tasks not sent in this run are treated as "asked but did not rule out" (conservative).

| Order | Paid requests | Fewer than asking everything at once (119,205) | Fewer than actually paid this run (112,979) | Rounds |
|---|---|---|---|---|
| Ask everything at once (simulated) | 119,205 | — | — | 1 |
| Trial's original order (inclusion, then exclusion) | 87,079 | 27.0% | 22.9% | 14 |
| Inclusion first | 87,079 | 27.0% | 22.9% | 14 |
| Most likely rule-out first (prior in the drain code) | 97,367 | 18.3% | 13.8% | 14 |
| Exclusion first | 97,367 | 18.3% | 13.8% | 16 |
| Random (mean of 5 seeds, min 91,585, max 91,770) | 91,643 | 23.1% | 18.9% | 14.4 |
| Lower bound (knowing in advance which item rules out, ask only that one) | 74,812 | 37.2% | 33.8% | 1 |

- The pairs ruled out are the same under every order: 21,403 pairs.
- The simulated ask-everything count (119,205) is higher than the actual paid count (112,979) because the simulation does not count the answer cache (4,502 tasks) or the 1,800 unsent tasks.
  The one-at-a-time counts likewise do not subtract the cache, so the "fewer than actually paid" column is conservative.
- The "most likely rule-out first" prior places "exclusion criteria with facts" before inclusion criteria. In this run's answers exclusion criteria were rarely judged "met" (15.9%),
  while inclusion criteria were often judged "not met" (36.7%), so on this data the prior does worse than the original order. The prior was set in advance and was not tuned on the answers;
  this is also only an after-the-fact comparison and says nothing about what would happen with another batch of patients.
- Each round is one batch; in this run each batch took 12–15 minutes from submission to retrieval; 14 rounds would take about 3–3.5 hours, about the same as this run's ask-everything-at-once sent in 12 chunks.

## 6. Not measured

- **Accuracy**: synthetic patients have no ground truth. This run measured only the workload (how many requests, how much money, how much time) and the distribution of conclusions; we do not know which conclusions are correct.
  For accuracy, the only reference is the measurement on TrialGPT: Haiku 5.5 with thinking, 81.8% correct on 545 criteria, 2.75% wrong rule-outs.
  At that rate, some of the 21,403 pairs ruled out in this run may be wrong, and this cannot be checked on this data.
- Rule-out answers were not reviewed with Sonnet.
- The one-at-a-time results are simulated with this run's answers; they were never actually sent round by round. A real run would also have to wait each round for the stream to apply the answers (about 15 seconds per chunk).
- The full 22,901 patients were not run.

## 7. Commands

```powershell
# Stream (from checkpoint; kept running throughout the drain)
docker compose run --rm --name ctm-stream-judge spark python3 jobs/08_stream_match.py run --name judge1000 --schema stream_judge_1000 --rules full_a_conv3 --topic patient-events-judge --shuffle-partitions 48 --max-offsets 50000 --judge-rows latest --trigger "0 seconds" --max-idle-s 14400
# Dry run + fetch views (no cost)
.venv\Scripts\python jobs\11_judge_bridge.py --schema stream_judge_1000 --topic patient-events-judge --dry-run --fetch-views --usd-per-request 0.000125 --max-usd 15.50
# Drain (environment variables CTM_JUDGE_CLOUD=1, CTM_JUDGE_RUN=stream_judge_1000, CTM_JUDGE_MAX_USD=18.12; one chunk at a time)
.venv\Scripts\python jobs\11_judge_bridge.py --schema stream_judge_1000 --topic patient-events-judge --judge-batch ctm.judge.bridge_adapter:judge_batch --usd-per-request 0.000125 --max-usd 15.50 --chunk-size 10000 --max-requests <sent so far + 10000>
#   One process per chunk, checks between chunks: data\processed\stream\full_rules\sample_controller.py (logs sample_drain.log, sample_drain_bridge.log)
# Afterwards (no cost)
.venv\Scripts\python scripts\stream_sample_report.py
.venv\Scripts\python jobs\06_local_replay.py --rules full_a_conv3 --sample 1000 --workers 14 --parts 70 --balance --cascade --consistency-fraction 0.1 --judge schedule --answer-schedule data\processed\stream\full_rules\judge1000_sample_schedule.jsonl --run-name R5J_sample1000_real_answers
.venv\Scripts\python scripts\stream_compare.py --schema stream_judge_1000 --reference data\processed\replay\R5J_sample1000_real_answers
.venv\Scripts\python scripts\ask_order_analysis.py --schema stream_judge_1000 --pairs-from stream_full_1000r.judge_drain_pairs
```

Files: `data/processed/stream/full_rules/sample_report.json`, `order_analysis.json`, `judge1000_sample_compare.json`,
`judge1000_sample_schedule.jsonl`, `sample_drain.log`; offline `data/processed/replay/R5J_sample1000_real_answers/`.
