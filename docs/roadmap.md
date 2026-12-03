# Roadmap

Written on 2026-11-24 (Tuesday). Updated the same day with the measured results of layers 0, 1, 1.5 and 3, the web pages, the judging service, asynchronous answers, the full conversion, the full-rule replay (R5), and the Haiku judge measurements (thinking off and thinking on); with the team's decisions of November 25; with the measured results of streaming with the full rules and of the batch wrap-up channel; with streaming over all patients and judging the pairs with ≤2 items left across all patients (November 28); with the paid TREC 2021 ranking run (November 29); with the registry-wide Experiments 6 and 4 (December 1); with Experiment 2 on the full rule set and the trial update consumer (December 1); with the trial update streaming path, the TREC 2021 scoring analysis and the demo bundle (December 1); with the conversion of the trial-update texts and the Experiment 4 agreement checks and registry subsample labelling (December 2); and with the web check on real answers and during a live replay (December 3). The research content is in [research_plan.md](research_plan.md).

## Progress on day one (2026-11-24)

Within one day we had the following:

- **Data**: a full snapshot of the trial registry (613,368 trials), the TrialGPT and TREC evaluation data, and a daily update script.
- **Environment**: Kafka, PostgreSQL and Spark in Docker all tested end to end; the local Qwen3 8B and the cloud Sonnet 5.5 both work.
- **Trial registry pipeline**: the whole registry converted to Parquet, split into 7.46 million criteria, whole-registry statistics and first results on upper age limits.
- **Patient events**: 22,901 synthetic patients and 26.59 million events, replayable in time order.
- **Rule format v1.1 and the matching engine**: dependency index, timers, cascade; 0 disagreements with full recomputation.
- **Translator v2**: 100 trials re-translated, 34% directly executable; text criteria no longer depend on "any event".
- **Local replay**: all patients, 10 simulated years, a fair comparison of five approaches (B1, B2, B3, ours per event, ours per batch); the counts match the real runs item by item.
- **Streaming**: Kafka → Spark Structured Streaming → PostgreSQL. The results are identical, row by row, to the offline replay (all 22,901 patients), at about 29,600 events per second; at demo speed the median result latency is 1.8 seconds.
- **Web**: a read-only API and three pages (dashboard, patient page, query page), done ahead of plan.
- **Large-model judging**: the judging service (first tier local or Haiku; answers that would rule a patient out go to Sonnet for review) was tested on the expert labels. Answers can be fed back into the stream asynchronously, identical to the offline per-event run (the answers currently come from a stub judge).
- **Full conversion (option A)**: all 1,795 trials and 27,331 criteria of the five diseases converted; full rule 25.6%, partial rule 10.5%; cost US$20.51.
- **Full-rule replay (R5, November 25)**: all patients, 1,795 trials, finished in 1 hour 46 minutes; 0 disagreements with full recomputation.
- **Streaming with the full rules (November 25)**: on the 1,000-patient sample, identical to the offline per-event run; the batch wrap-up channel was verified with the stub judge; the first smoke test with a real model (Haiku 5.5, 380 tasks, US$0.0465) passed.
- **Large judging batch on the 1,000-patient sample (November 26)**: Haiku 5.5 judged all pending text criteria, US$12.07; 21,403 pairs were ruled out by text answers; streaming and the offline per-event run are identical.

## Where we are now

- The proposal was presented on November 13.
- The work the proposal scheduled for November 14 to 27 only started on November 24, so the rest of the schedule is compressed as a whole.
- On November 24 most of layer 0 was done: data downloaded; Kafka, PostgreSQL and Spark in Docker all tested end to end; local and cloud models both tried. Measured records are in [setup/](setup/).
- **Layer 1 was finished on November 24, four days ahead of the planned November 28. Layer 1.5 and the streaming part of layer 3 were finished the same day.** Results are in [results/](results/) and [design/rule_format.md](design/rule_format.md). All 631 unit tests pass.
- **Streaming results** (details in [results/05_streaming.md](results/05_streaming.md)):
  - Identical, row by row, to offline R4: 0 differences both for 1,000 patients (with two forced interruptions midway) and for all 22,901 patients (687,859 state changes, 186,367 pairs, 3,726,197 large-model requests needed).
  - All patients from Kafka to PostgreSQL at about 29,600 events per second (16 cores). This is 3.3 times slower than the in-memory offline replay, because every patient's state has to be read out and written back in every batch.
  - Demo speed (one simulated month in about 10 seconds): median result latency 1.8 seconds, 95th percentile 2.9 seconds.
- The uncomfortable finding of layer 1 (once the baselines get dependency-based caching, they ask the large model as many times as we do) was resolved in layer 1.5: large-model calls dropped from 183 million to 3.73 million, thanks to writing dependencies explicitly at translation time (−93%) and the cascade (−68%). Against a baseline that gets the same dependency information and cascade, we no longer ask the large model fewer times. The benefits of the dependency index are fewer rule evaluations, no latency, and no missed time-based changes. See Experiment 1 in the research plan.
- **The web pages were built on November 24, ahead of plan (layer 4, December 5 to 8)** (details in [results/08_web.md](results/08_web.md)):
  - A read-only FastAPI service, bound only to 127.0.0.1:8893, with the database connection set to read-only. Three pages: dashboard (auto-refresh every 2 seconds), patient page, query page (trials and candidates + trial registry statistics).
  - A (patient, trial) pair has only two possible labels on the pages: "ruled out" and "candidate, N items left to confirm". For a ruled-out pair you can see which record, which value, and the threshold it was compared against.
  - Speed: measured on the real streaming results for all 22,901 patients (3 simulated years at demo speed). Apart from the dashboard's first computation at 173 milliseconds, every call is within 50 milliseconds at the 95th percentile.
  - Stub answers (`stub-v1`, in the older schemas) are marked "TEST ANSWER · NOT A MODEL" on the pages, with a yellow warning bar at the top.
  - **Checked on December 3** ([results/08_web.md](results/08_web.md) Section 8): on `stream_judge_1000` (real Haiku answers, rules `full_a_conv3`) every endpoint matched SQL on the values checked and no call took over 1 s (patient detail at most 89 ms, after pair details were moved to their own endpoint); during a live replay of 1,000 patients at 200 events/s for 360 s the dashboard data changed 125 times over 226 polls (median every 2.5 s), Kafka-to-commit median 4.7 s, 0 errors, cumulative numbers never went backwards. Serving such a schema needs `--rules full_a_conv3`. On this laptop PostgreSQL now runs on host port 15434 ([setup/02_runtime.md](setup/02_runtime.md) Section 10).
  - **Not verified**: real model answers arriving during a live run (no model was called in the live replay), macOS, several viewers at once, more than 1,000 patients or more than 200 events/s with the pages open.
- **On November 24 we set the translation scope: option A.** Full translation of the first five diseases; the three cancers sampled only (about US$19 at the measured batch unit price).
- **The large-model judging service and asynchronous answers were built on November 24** (details in [results/06_judging.md](results/06_judging.md), [results/07_async_judging.md](results/07_async_judging.md)):
  - TrialGPT expert-label test set (545 criteria): local only 72.1%, cloud only 84.2%. Escalating by confidence does not work. Reviewing only the local answers that "would rule the patient out" gives 1.3% wrong rule-outs and hands over only 11.4%, but "wrongly says met" is still 16.7%.
  - The design was changed to: the local model answers first; which answers go to the cloud for review is chosen by consequence (whether it would rule the patient out); conclusions from local answers alone are not reported as "correct".
  - Answers fed back asynchronously: engine plus answers = recomputing from scratch; streaming = offline fed the same answers (four interruptions midway), 74,626 / 74,626 state changes identical. **All these answer-related numbers come from the stub judge, not a model.**
  - All patients rerun with the default watermark delay of 1 second, fully identical to offline R4.
- **The full conversion (option A) was finished on November 24** (details in [results/09_full_conversion.md](results/09_full_conversion.md)):
  - Five diseases, 1,795 trials, 27,331 criteria (24,433 distinct texts), exactly the counts from when the scope was chosen; the cancer sample of 150 trials and 2,812 criteria is reported separately.
  - Full rule 25.6%, partial rule 10.5%, text 19.8%, unobservable 24.8%, human 16.6%, not_patient 2.7%. Asthma and COPD are lower; in the cancer sample full rules are only 13.9%.
  - Cost US$20.51, 47 minutes. An internal re-check of 60 criteria: 50 correct, 9 debatable, 1 wrong (not an expert judgment).
  - Limits: the lab thresholds of 215 rules are never reached by the synthetic patients; 52 rules can never be "met".
- **The full-rule replay (R5) was finished on November 25** (details in [results/10_full_replay.md](results/10_full_replay.md)), with no large-model answers:
  - 3,131,651 pairs tracked at the end (20 times R4): 54.5% ruled out; 1,426,111 candidate pairs, of which 15,046 have nothing left to confirm, 29,463 have 1 item left, 88,141 have 2 items left, and 91% still have 3 or more left.
  - 90.43 million large-model requests, which is the real workload over ten years. Asking only the latest one per (patient, criterion) gives 6.2 million. This is what makes the final-state experiment affordable; it is not a saving of the method.
  - Fair baseline: B2 plus dependency-based caching and cascade needs 90.07 million, we need 90.43 million, a 0.4% difference, the same conclusion as R4. Our criterion evaluations are 1.68% of B2's.
  - Consistency: 0 disagreements. With timers turned off, the 1,000-patient sample has 73,789 wrong criterion results.
  - Speed fell to 3,010 events per second (R4: 97,831); each tracked patient's state is about 1.4 MB.
  - Judging workload (an overestimate): answering only the latest requests for all patients would still need 783 local GPU hours, or US$8,680 with cloud batch, or US$2,691 for local + 31% cloud review. Judging everything is outside the budget.
- **Haiku 5.5 as the judge (November 25)** (details in section 11 of results/06):
  - Same 545-criterion test set: Haiku 78.0% (wrong rule-outs 3.1%), Sonnet 84.2% (1.7%), local 72.1% (9.4%). The bar set before the run (accuracy ≥ 81% and wrong rule-outs ≤ 3%) was not met; Haiku cannot directly replace Sonnet.
  - Haiku costs about 1/18 of Sonnet. "Haiku answers everything, answers that would rule out go to Sonnet for review": accuracy 80.0%, wrong rule-outs 0.9%; the escalation share is 6.1% on free-text records and about 25% on our structured requests.
  - The design was changed to: rules are evaluated first; the bulk of text criteria go to Haiku; answers that would rule a patient out are reviewed by Sonnet, plus random spot checks; the local model is kept for the online path and the three-way comparison.
- **With Haiku thinking turned on (adaptive, effort low)**: 81.8% on the test set (95% interval 78.4–84.9), wrong rule-outs 2.75%. The bar set in advance is just met; the interval is wide and the true value may be below the bar. Paired with Sonnet, p = 0.12: no significant difference can be seen, but that does not mean it is equally good. The price is about 1/11 of Sonnet. Haiku with thinking on plus Sonnet review of answers that would rule out: 83.7%, wrong rule-outs 0.9%.
- **We decided on November 25**: the project's cloud spending cap is US$60; Haiku (thinking on, effort low) does the bulk of judging, Sonnet only a small share (random audits, plus answers that would rule a patient out among the pairs closest to confirmation); judging all patients and trials is not a goal.
- By November 25 about US$26.93 had been spent in total (translation 24.278 + judging 2.628), leaving about US$33 under the US$60 cap (see below for after the sample judging of November 26). Planned uses: a patient sample judged by Haiku (size to be set by a dry run first), a Sonnet audit sample, the candidate pairs with ≤2 items left across all patients, pre-judging the demo patients, TREC 2021 ranking (with Haiku; US$3.00 covers only 12 patients), a small reserve. All are estimates.
- **Streaming with the full rules (November 25)** (details in [results/11_stream_full_rules.md](results/11_stream_full_rules.md)):
  - The 1,000-patient sample is fully identical to the offline replay: 684,563 state changes, 156,262 pairs at the end, 266,160 latest requests, 0 differences. About 2,500 events per second, about 6.5 minutes end to end, peak memory about 10.5 GiB.
  - In the engine, identical rule expressions are evaluated only once: 32% of rule evaluations are reused directly; offline, 1,000 patients went from 673 seconds → 556 seconds, with unchanged results.
  - Streaming over all patients has not been run yet: estimated 1.5–2.5 hours, about 11 GiB, 55–65 GB of disk.
  - The batch wrap-up channel (after the window ends, judge in batch the latest request for each (patient, criterion)) is built: it has a budget check, a dry run, resume after a hard kill, and "only one criterion per pair per round". The equivalence check used only the stub judge. **First smoke test with a real model** (November 25): Haiku 5.5 (adaptive thinking, effort low, Batch API) judged 380 distinct tasks, and the answers were used by the stream; the batch was hard-killed while running, and the resume picked up the same batch with no duplicate submission. Cost US$0.0465, US$0.000124 per paid request (3% above the assumption), batch 6–7 minutes. This only checks the pipeline; it is not a result.
  - Cost estimate for the 1,000-patient sample (US$0.00012 per request; "items left" counted over all kinds, correcting an earlier figure based on a narrow definition): all pending, 120,831 tasks (119,205 with facts, to be paid) at about US$14.3–14.8; per round, the first round is 42,821 (original order) or 45,855 (most likely rule-out first), about US$5.1–5.5; asking only the 2,741 pairs with ≤2 items left, about US$0.33. With the stub, the per-round approach sent 33% fewer requests; this is not a result.
- **Large judging batch on the 1,000-patient sample (November 26)** (details in [results/12_sample_judging.md](results/12_sample_judging.md)):
  - Every text criterion still waiting for an answer on a candidate pair was asked once. Haiku 5.5 (adaptive thinking, effort low, Batch API): 112,979 paid requests (including the smoke test), US$12.07, on average US$0.000107 per request; 12 batches, 12–15 minutes each; 0 errors, 76 unparseable (0.07%).
  - Of the 50,014 candidate pairs with pending text criteria, 21,403 pairs (42.8%) were ruled out by text answers. Candidate pairs fell from 63,075 to 41,672 (out of 139,978 pairs in total); 64 pairs have no items left to confirm. The remaining candidates are mainly stuck on "not in the data" and "only a human can confirm", not on text criteria.
  - Streaming = offline fed the same real answers: 747,199 state changes, 156,262 pairs, 0 differences. Offline versus recomputing from scratch (10% of patients): 3,955,384 criterion results, 0 disagreements.
  - Order of asking (offline simulation, compared with asking all 119,205 tasks at once): original order / inclusion first saves 27.0%, random 23.1%; the pre-set "most likely rule-out first" and exclusion first save only 18.3%; the lower bound is 37.2%. The pre-set prior is worse than the original order, because an inclusion criterion being "not met" (36.7%) is more common than an exclusion criterion being "met" (15.9%).
  - No accuracy: synthetic patients have no ground truth; accuracy rests only on the measurement on TrialGPT (81.8%, wrong rule-outs 2.75%). Only one 1,000-patient sample, looked at only at the end of the window.
- Spending: judging ledger US$14.65, translation ledger US$24.28, total about US$38.95 (cap US$60), about US$21 left.
- **Streaming over all patients (full rules, November 26) did not finish; it stopped at 17%** (details in [results/13_stream_full_population.md](results/13_stream_full_population.md)): about 3.2 million events in 53 minutes; at that rate it would take over 4 hours; memory reached 12.4 GiB. The bottleneck is the driver collecting output and a single process writing to PostgreSQL, not the matching engine. Parallel database writes were built afterwards; see the next item. Spending unchanged.
- **Parallel database writes (November 26)**: executors COPY into staging tables; each batch is merged in one transaction and its batch number recorded. Verified on 1,000 patients: identical to offline (684,563 state changes, 156,262 pairs, 0 differences; `judge_latest` 266,160 rows), identical column by column to the old writer, identical results after two forced interruptions; speed the same as the old writer (about 2,400 events per second); no speed-up visible at 1,000 patients.
- **The second all-patient run (new writer) did not finish either**: initial state 285 seconds, batch 0 142 seconds; in batch 1, the JVM disconnected after writing 29/48 partitions. A record of java being killed by OOM was later found in the VM kernel log; it really was memory.
- **The memory problem was solved (November 26)**: the stateful computation and the staging writes were split into two jobs; Python worker processes went from 32 (10,199 MiB) to 16 (5,291 MiB); staging is written in chunks; PostgreSQL buffers 256MB. On 1,000 patients: container peak 12.7 → 9.9 GiB, VM minimum free memory 487 → 4,214 MiB, speed unchanged (about 2,430–2,480 events/second), results identical to offline, and identical after two forced interruptions.
- **All patients reached 58% (November 26)**: the resume ran batches 1–27, 10.8 million events in 4,610 seconds (2,342 events/second), no OOM; each batch took 121–204 seconds and kept getting longer, with merges going 25 → 78 seconds. After batch 27 it stopped by rule because free space on the data disk fell below 60 GB (147 → 52.7 GB): Docker virtual disk 193 GB, checkpoints 31 GB, Spark local 21 GB (cleared), WAL 17 GB, PostgreSQL data 21 GB. The whole run was extrapolated at about 2.4–2.5 hours, possibly longer (extrapolated, not measured).
- **All patients reached 94% (November 26)**: first, disk growth was reduced (WAL 17 → 4.1 GB; checkpoints 31 → 18 GB, 20 GB at the stop; per-batch growth was mainly the RocksDB changelog). Resume 2 (batches 28–44): 6.8 million events in 4,096 seconds (1,662 events/second), 208 / 238 / 269 seconds per batch, slower than resume 1; three settings were changed at the same time, so this is not attributed to any one. Memory was fine (minimum free 3.9 GiB, no OOM). It stopped cleanly after batch 44 (17,995,291 / 19,185,859 events, 94%): the virtual disk file grew from 207.42 to 218.66 GB in 7 minutes, while used space inside the disk fell from 95 to 89 GB; the cause was not found. Index rebuild at 94% took 41.1 seconds. Reaching 94% took about 2.6 hours measured; about 15 minutes for the remaining 6% is extrapolated.
- **Streaming over all patients finished and is identical to offline (evening of November 26, local time)** (details in [results/13_stream_full_population.md](results/13_stream_full_population.md)): it finished after compacting the Docker virtual disk (203.65 → 93.03 GiB, about 118.7 GiB after the last resume). 19,185,859 events (19,180,783 applied, 5,076 after death, same as offline); 16,314,423 state changes on both sides; 43 counters, the end state and the per-trial tables are identical; all 360 monthly cells bucketed by death event are identical (bucketed by `pair_status.sim_ts`, 8 cells differ, 8 patients, 3,146 pairs; this is a limitation of that column). 3,131,651 pairs at the end: eligible 15,046, possibly eligible 1,411,065, not eligible 1,705,540. It was run in several segments with settings changed in between; the segments add up to about 2.8 hours plus a tick of 83 seconds. It was not one clean run.
- **Judging cost estimate for all patients (nothing spent)**: ≤1 item left, 7,835 requests, US$0.84; ≤2 items left, 60,043 requests, US$6.42 (pessimistic 9.64, 7 batches, extrapolated 1.4–1.8 hours); ≤3 items left, 117,368 requests, US$12.56; asking everything, at most US$277.77. Sonnet review of all rule-outs: US$2.99 / 24.80 / 47.83 (rule-out share taken from the 1,000-patient sample). About US$21.07 left: "≤2 items left" fits with Haiku only; adding review of all rule-outs does not fit, so review can only be sampled.
- **Judging the pairs with ≤2 items left across all patients (November 26 23:20 to November 27 01:07, local time)** (details in [results/14_all_patient_judging.md](results/14_all_patient_judging.md)): schema `stream_fpop`, Haiku 5.5 only, no Sonnet review. 45,143 pairs selected; 58,624 paid requests in 8 chunks; **this step actually cost US$7.78** (cap 9.70). On average US$0.000133 per paid request, **24% above the US$0.000107 used in the estimate** (estimate US$6.42). The total was only 21% higher because there were more cache hits and fewer paid requests than estimated; this does not show that the unit price was estimated well. 0 errors, 3 unparseable; 65,928 answers stored (including cache hits and direct answers where there were no facts).
  - Results (measured): of the 45,143 pairs, 27,468 ruled out, 1,473 with 0 items left, 10,036 with 1 item left, 6,166 with 2 items left. All tracked pairs: eligible 15,046 → 16,519, possibly eligible 1,411,065 → 1,382,124, not eligible 1,705,540 → 1,733,008; 16,351,380 state changes in total.
  - Streaming versus offline fed the same answers (compared row by row on the 7,078 patients that received answers): the final pairs are fully identical (3,472,899 pairs, 0 differences); 15,416,652 state changes on each side, **with 2 differing rows on each side**, only in the "which criteria changed" column (and the event id that follows it). The cause was checked by replaying a single patient: when a timer and an event fall in the same second, offline records the timer in a separate call, while streaming records it in a single call. Across these 15.4 million rows, no state and no items-left count is affected; this follows from the data plus reading the code, not from a general proof. Engine counters were not compared (only a subset). The offline run over all patients has no state change table, so no row-by-row comparison was done over all 22,901 patients.
  - No accuracy: synthetic patients have no ground truth.
- **Incident (around 2:43 in the early morning of November 27, local time)**: an old comparison script read about 32 million rows from the all-patient schema into a Python list, grew to 61 GB, and exhausted the host's virtual memory. Fixed: the comparison now works in chunks (same input, peak 2.78 GB, 362 seconds); heavy scripts on the host now have a hard memory cap (Windows Job Object, `scripts/run_capped.py`, 8 GB for heavy commands).
- **TREC 2021 ranking finished (November 29 14:33 to 15:31, local time)** (details in [results/15_trec2021_ranking.md](results/15_trec2021_ranking.md)): option `topics:20:6893`, 20 of the 75 patients drawn at random with seed 6893; Haiku 5.5 only (Batch API), no Sonnet review. 51,004 paid requests, **actual cost US$3.63** (cap for this step 6.00; estimate 3.40, unit price 6.8% higher). 0 errors; 64 unparseable (0.13%), not asked again; 69 of 3,958 pairs lacked answers and were not counted, so scoring used 3,889 pairs. Peak memory 0.54 GB (cap 4 GB).
  - Results (measured, 95% intervals by resampling patients): NDCG@10 with our scoring 0.6698 [0.5604, 0.7658], with TrialGPT linear scoring on the same answers 0.6785 [0.5588, 0.7873], random order 0.3897. AUROC eligible versus excluded (averaged per patient) 0.6947 [0.6666, 0.7206] versus 0.7495 [0.7159, 0.7790].
  - Paired comparison of the scorings (December 1, same answers, no API calls; [results/15](results/15_trec2021_ranking.md) section 7): the linear score is ahead on AUROC eligible versus excluded by +0.0548 [0.0224, 0.0827] (18 of 20 patients, permutation p = 0.0017); NDCG@10 and P@10 differences are not distinguishable from zero. Cause: our score gives every ruled-out trial the same value (-1), and the ties in that block make the whole AUROC gap. Added scoring `ours_then_linear` (our score first, ties broken by the linear score), chosen by a rule fixed in advance: on these 20 patients it ranks exactly like the linear score, so no gain over that baseline. The 69 unscored pairs move any headline number by at most 0.005.
  - No comparison with TrialGPT's published numbers; only 20 patients, so the intervals are wide; whether the judgments themselves are correct cannot be checked.
- **Experiment 6, registry-wide statistics, done (December 1)** (details in [results/16_registry_statistics.md](results/16_registry_statistics.md)): host Python, no Spark, peak 2.29 GB, 29 seconds; six figures.
  - Upper age limits (438,588 adult interventional trials): the share with a limit rose from 39.4% (1999–2005) to 50.1% (2006–2010) and has stayed at 53.7–55.4% since; limit ≤ 75 from 29.2% to 43.2%. Clearest rise in the three cancers (lung cancer 17.1% → 34.2%); asthma low limits fell (≤ 65: 53.1% → 35.6%).
  - Excluded populations (447,877 interventional trials with exclusion criteria, keyword rules): pregnant or breastfeeding 44.9%, mental illness 26.2%, renal impairment 19.6%, hepatic impairment 17.1%, HIV 16.0%. Rule precision checked internally, not by clinical experts: 87–97% per population (138/150 overall); recall not measured.
  - Numeric thresholds in the converted rules: 954 of 1,795 trials have at least one; most common eGFR ≥ 30, HbA1c ≥ 6.5%, BMI ≤ 40; extraction precision 100/100 (internal check). All trends are descriptive.
- **Experiment 4, share of criteria that can be turned into rules, done (December 1)** (details in [results/17_translatable_share.md](results/17_translatable_share.md)): a classifier trained on our converter's labels (five diseases + cancer sample, 30,143 rows) and run over all 7,464,625 criteria on the host (peak 3.23 GB, 1,592 seconds; no API calls).
  - Estimate: 25.7% of criteria would become a rule (95% 25.1–26.4%), full rules 18.2%. The domain-shift check gives 29.4% (26.9–31.7%), so the plausible range is about 25–32%. Falls slowly by year (2005 28.0% → 2026 24.2%); highest in nutritional/metabolic diseases (37.7%), lowest in neoplasms (20.6%).
  - Labels are our converter's output, not ground truth; the intervals do not include converter error or domain shift. The 30,000-criterion paid labelling was not run (optional validation; counted cost US$0.35–1.96 with Haiku batch).
  - Agreement check, run December 2 (section 7 of results/17): 400 converter-labelled texts labelled with the one-letter prompt `exp4-label-v1` (Haiku 5.5, Batch API) for US$0.0039. Binary agreement with the converter 0.7725 (Wilson 95% 0.729–0.811), below the 0.85 gate fixed in advance, so **the registry sample was not labelled**. Our own reading of 60 of the 91 disagreements (not an expert review): 47 labeller errors, 6 converter errors, 4 both defensible, 3 unclear definition. Correcting for the converter errors would move 25.7% to about 28% (roughly 26–32%); an estimate under the assumptions of section 7.4, not a measurement.
  - Second check, run December 2 (section 7.6 of results/17): revised prompt `exp4-label-v2` on a second, disjoint set of 400 texts (`check2`) for US$0.011. Binary agreement 0.8525 (Wilson 95% 0.814–0.884), so the 0.85 gate **passed narrowly** (341 of 400, 340 needed); the labeller now under-calls rules (29.5% against the converter's 33.25%). Its disagreements were not read one by one.
  - Registry subsample labelled, December 2 (section 7.9 of results/17): a simple random 8,200-row subsample of the registry sample, 795 requests, all answered, US$0.19. Raw labeller rule share 24.8% (95% 23.8–25.7%); corrected onto the converter's scale with check 2's rates, 25.8% (95% 20.8–31.2%). Consistent with the classifier's 25.7% but **not sharper**: the interval comes almost entirely from the 400 check texts, so a larger registry sample would not narrow it either. The five year groups (raw 23.5–25.7%, each about ±2.5 points) can neither confirm nor rule out the classifier's slow decline.
- **Experiment 2 on the full rule set, done on a 5% patient sample (December 1)** (details in [results/18_consistency_full_rules.md](results/18_consistency_full_rules.md)): rules `full_a_conv3`, 1,145 patients (5% of 22,901, stratified, seed 6893), every patient compared with full recomputation at 20 checkpoints; host, offline replay, no model calls; peak 5.26 GB under the 8 GB cap, about 11 minutes per run.
  - Timers on: 35,668,662 criterion results and 2,725,597 trial statuses compared, **0 different**. Timers off: 304,299 wrong criterion results, all on time-dependent rules (time window 159,434, age boundary 93,805, minimum days 44,428, mixed 6,632), and 240,072 wrong trial statuses. The wrong share of time-dependent results grows from 1.33% after 6 months to 8.83% after 10 years.
  - All 22,901 patients with every patient compared were not run (about 6 hours per run at the memory cap). No other ablation could be run (no switch for wildcard or stale-answer handling).
- **Trial update consumer: consumer logic and streaming path done (December 1)** (details in [results/19_trial_updates.md](results/19_trial_updates.md)): `src/ctm/trialupd/`, `jobs/13_trial_updates.py`. The consumer's batch logic was first checked on the host with an in-memory store, then run through Kafka → Spark Structured Streaming → PostgreSQL.
  - Real updates of November 25–30: 3,561 trials, 35 in-scope versions (26 same as the base rule set, 2 changed, 7 new), 2 trials left the scope. Of 552 criteria, 424 reused from the base rule set, 24 from the conversion cache, 104 not yet converted; none of the 9 new or changed trials could be matched completely without a new conversion. The count before the run said about US$0.09 (pessimistic 0.11).
  - Against a from-scratch evaluation: 0 differences at 1,000 and at 22,901 patients (53,341 pairs for November 25–30; 60,657 for November 23–24 plus three constructed edits). Replaying a day and re-running a committed batch id change nothing. All 22,901 patients: about 4 minutes for the patient snapshot, 6.6–19.1 seconds per evaluated batch, peak 4.11–4.14 GB.
  - Streaming path (section 6b of results/19), real update days November 23–30 plus the three edits: 5,075 pairs at 1,000 patients and 112,049 at 22,901 patients, 0 differences against the from-scratch reference. A hard kill before and after the database commit leaves the same tables as an uninterrupted run; a replayed day changes nothing. One day's updates (998 messages, 14 trial versions) took 8.2 seconds from message to committed rows at 22,901 patients, 6.1 seconds of it the evaluation; Spark snapshot of all patients 86 seconds.
  - **Conversion of the 104 outstanding texts, done (December 2)** (section 7 of results/19): one batch of 13 requests plus 1 repair, 104 written, US$0.17 (translation ledger 24.27829 → 24.45145). 41 rule (32 full, 9 partial), 20 text, 22 unobservable, 18 human, 3 not_patient. All 35 in-scope trials of November 25–30 are now fully matchable (before: 26); 0 texts not yet converted. Reruns: 0 differences against the from-scratch reference on the host at 1,000 patients (2,373 pairs) and 22,901 patients (53,341 pairs), and on the streaming path at 1,000 patients (5,075 pairs). The 22,901-patient streaming run, the crash/restart test and the live latency run were not repeated with the converted rules.
  - Updated trials are evaluated at one simulated time (2026-11-01, the end of the replay window) and are not part of the per-patient stateful operator, so later time-driven changes for them are not followed.
- **Experiment 5, stream throughput ladder, done (December 1)** (details in [results/20_throughput_ladder.md](results/20_throughput_ladder.md)): rules `full_a_conv3`, fixed arrival rates on one laptop (Kafka, Spark, PostgreSQL and the producer on the same machine), at most 200,000 messages per batch; no model calls.
  - All 22,901 patients, 1 partition: 1,000 events/s sustained (batches about 57 s, latency p50 83 s, p95 110 s), 1,400 events/s the first failing rate (backlog grows by about 250 events/s); rates between 1,000 and 1,400 were not tried. Batch time grows with batch size roughly as size^0.72, which sets the ceiling for this batch cap.
  - The planned 100,000-patient test population was not generated; a population cloned from the real one (load-test data only) was used instead. The 2x clone (45,802 patients) sustained 500 events/s and not 800 in a 170-second window; the 4x clone and 8 partitions were not run for lack of disk.
  - 4 Kafka partitions read near the head of the log: results identical to 1 partition and to the offline replay (1,000-patient check: 121,222 status changes, 0 different final states); catching up a backlog with several partitions was not repeated, so the one-partition choice stays for that case.
  - One `pair_status.blocking` value differed between the 1- and 4-partition schemas: a pair dropped at death in a later batch than its last status change was written with an empty count; the merge now keeps the stored count (no run repeated since).
- **Demo bundle and Mac setup note written (December 1)**: `scripts/demo_bundle.py` (plan / export / verify / import / serve, with checksums and row counts) and [setup/05_demo_on_mac.md](setup/05_demo_on_mac.md); the memory cap of `scripts/run_capped.py` now falls back to a per-process limit on Linux and to a warning on macOS. Not yet exercised on macOS.
- Spending: judging ledger US$26.28 (hard cap 35.00), translation ledger US$24.45 (closed again after the trial-update conversion), total **US$50.73** (cap US$60), about US$9.27 left.
- The code has been pushed to a private GitHub repository.
- **Next, in order**:
  1. Sonnet audit of about 1,000 rule-out answers (about US$1.4) (Wentao Li)
  2. Pre-judge the demo patients (about US$3; a rough estimate, not measured at the current unit price) (Wentao Li)
  3. Export the demo bundle and run the setup on the Mac (not yet run)
  4. Done on December 1: Experiments 2 and 5 (Yuxi Luo), Experiments 4 and 6 (Zihan Deng); on December 2: conversion of the 104 trial-update texts, and the Experiment 4 agreement checks (check 1 failed its gate, check 2 passed narrowly) and labelling of a random 8,200-row registry subsample
  5. Slides for the December 11 class presentation (all, each for their own part)
  6. Submit the report and video before December 18 (all)
- Open decisions: how to match demo speed with judging speed; the disease tiers (see "Open decisions" at the end).
- As of December 1, there are 10 days left until the class demo (December 11) and 17 days left until the report is due (December 18).

## Division of work

Each person owns one part of the system and the experiments for that part, as in the proposal ("Schedule and division of work"):

- **Zihan Deng**: project setup and integration; trial registry ingest and criteria splitting; rule format and matching-engine core; criterion-to-rule conversion; registry-wide statistics (Experiments 4 and 6). Report: introduction, data, methods.
- **Yuxi Luo**: synthetic patients and event pipeline; local replay and baselines; Kafka + Spark streaming; sinks; full-population stream; trial-update stream consumer; Experiments 1, 2 and 5. Report: system, cost results.
- **Wentao Li**: judging service; feeding answers back into the stream; TREC 2021 ranking and accuracy (Experiment 3); web/API and demo pages, including front-end polish of the dashboard and patient page. Report: related work and references, accuracy results.

In class each person presents their own part, and each person records their own segment of the video; the video is edited together.

## Key dates

| Date | What |
|---|---|
| November 24 (Tuesday) | Layer 1: small-scale end-to-end run (done; originally November 28) |
| November 24 (Tuesday) | Layer 1.5: rule format v1.1, translator v2, cascade, replay v2 (done; originally November 26) |
| November 30 (Monday) | Layer 2: offline part done at full scale |
| November 24 (Tuesday) | Streaming part of layer 3: Kafka + Spark Structured Streaming + PostgreSQL (done) |
| November 24 (Tuesday) | Web: read-only API + three pages (done; originally in layer 4) |
| December 4 (Friday) | Layer 3: whole pipeline done, including the large-model judging service (date promised in the proposal) |
| December 8 (Tuesday) | Layer 4: experiments run, all figures produced |
| December 11 (Friday) | Class presentation plus demo |
| December 18 (Friday) | Submit report, code, video |

Each finished layer is a system that runs from start to end; scale and features grow layer by layer. If any layer gets stuck, the results of the previous layer can still be demonstrated and written into the report.

## Layer by layer

### Layer 0: preparation (November 24 to 25)

- [x] Create the repository; write the research plan and the roadmap
- [x] Download the full trial registry: 613,368 trials, 2.80 GB archive, split into 100 parts totaling 10.63 GB. Snapshot data date November 24; the real trial update stream counts from **November 25**
- [x] Download the evaluation data: TrialGPT per-criterion labels (1,015 criteria), the TREC 2021 and 2022 patients and labels, and the 2021 version of the trial texts
- [x] Download Synthea 4.0.0; trial generations of 100, 1,000 and 5,000 patients; measured time, space and patient counts per disease
- [x] Create the Python virtual environment (native Windows, no PySpark); write `requirements.txt`
- [x] Start Docker; bring up Kafka (4.3.2) and PostgreSQL (18.7, local port 5434); smoke tests pass
- [x] Put Spark into Docker (PySpark 4.2.1): batch, streaming and checkpoint restart all tested; 1 GB read/write speed measured
- [x] Upgrade Ollama; download the local model (Qwen3 8B, 4-bit quantized, 8K context); 5 tests all correct
- [x] Set up the cloud model key (kept in `.env`, not in the repository); Sonnet 5.5 regular calls and batch calls both tested
- [ ] Confirm the disease tiers (team decision; see "Open decisions" at the end); cloud spending cap set: US$60

### Layer 1: small-scale end-to-end run (done on November 24)

Goal: 100 trials and 1,000 patients, everything from raw data to match results runs end to end, no web pages. The patients can be drawn directly as 1,000 from the main population.

- [x] Spark reads the trial registry and converts it to Parquet (whole registry, 77 seconds)
- [x] First version of the criterion splitter, with unit tests (48). Agrees 98.8% with the TrialGPT labels; on manual inspection of 30 trials, 27 are fully correct
- [x] First version of the rule format and its interpreter, with unit tests (278 in total for rules, state and matching). On random event streams, incremental and full recomputation agree completely; turning off timers causes errors
- [x] Large model translates the criteria of 100 trials: 1,445 criteria, rule 21.1%, cost about US$2. The local model and Sonnet agree on only 48% of classifications, so translation uses the cloud only
- [x] Record vocabulary and code mapping: the main population's vocabulary is computed; the code sets for the 8 diseases are generated automatically from the vocabulary
- [x] Dependency index (in the matching core, tested together with the incremental engine)
- [x] Convert synthetic records into a unified event format, sorted by time (done directly for the full main population; see layer 2)
- [x] Without Kafka for now, read events in order and run incremental checking: all 22,901 patients, 19.19 million events, 100 trials, 22 processes, 380 seconds; 0 disagreements with full recomputation
- [x] Run the same data with "re-check everything" and compare both sides: B1, B2, B3 counts, plus real runs on 300 patients; every number matches
- [ ] Try the local and cloud models on 50 TrialGPT labels (not done, moved to layer 2; layer 1 only compared the two models' agreement on translation classification)

First numbers obtained: directly executable rules are 21.1%; each event touches 68.5 criteria on average, and 35.7% of events touch none; our (per batch) rule evaluations are 3.0% of B2's, and large-model calls without caching are 58% of B2's.

### Layer 1.5: changes based on the findings of layer 1 (done on November 24)

- [x] Rule format v1.1: strict inequalities, counts, "earliest occurrence at least N days ago", encounter atoms, missing-data rules per atom, age computed by month, race and ethnicity, `opaque` (the part a rule cannot query), new category `human`
- [x] Translator v2: dependencies of text criteria must name concrete concepts (criteria written as "any event" went from 285 to 0); criteria that only a human can confirm go to `human` and are never sent to the large model; criteria that list several items no longer silently drop items
- [x] Re-translate the 100 pilot trials: executable rules 21% → 34%; independent re-check found about 10 real errors; this round cost US$1.74
- [x] Cascade: once a pair is ruled out, its text criteria are not asked; cheap rules are evaluated first. All approaches (including the baselines) do this
- [x] Replay v2: candidate gate (which pairs are tracked) defaults to `now`; pairs of deceased patients are no longer tracked; baselines reported under three caching modes; five runs R0 to R4, 0 disagreements with full recomputation, counts match the real runs item by item
- [x] Unified status labels: "ruled out" or "candidate, N items left to confirm", with the items left to confirm split by kind

Small issues to fix before the full translation (done on November 24):

- [x] "At most N times": added example phrasings to the prompt (no new `max_count`; scope A has only 5 such texts)
- [ ] "Currently hospitalized" (encounter not yet ended): not done, recorded as a known limitation (scope A has only 3)
- [x] Changed the wording of lab value ranges in the catalog to state that they are not reference ranges
- [x] The validator warns on thresholds like x.99 (only 3 in the full set)
- [x] Separate count of criteria with `opaque` inside a negation: 52 rules

### Layer 2: offline part at full scale (November 28 to 30)

- [x] Split the criteria of all 610,000 trials in the registry into a criteria table: 7,464,625 criteria, 5,098,129 distinct texts
- [x] Whole-registry basic statistics and upper-age-limit figures (first results of Experiment 6); charts drawn on December 1 ([results/16](results/16_registry_statistics.md))
- [x] Spark core-count comparison (criterion-splitting job, 1 to 24 cores)
- [ ] Sample 30,000 criteria and have the large model label them (Zihan Deng). Not done at 30,000; now an optional validation of Experiment 4 (counted cost US$0.35–1.96 with Haiku batch, see [results/17](results/17_translatable_share.md)). The 400-text agreement check that has to come first ran on December 2 and failed its 0.85 gate (0.7725), so the 30,000-row sample was not labelled with that prompt; a revised prompt `exp4-label-v2` passed the gate narrowly on a second check set (0.8525), and a random 8,200-row subsample was labelled with it: corrected share 25.8% (95% 20.8–31.2%), consistent with the classifier's 25.7% but not sharper (`scripts/exp4_label_sample.py`, [results/17](results/17_translatable_share.md) sections 7.6–7.9)
- [x] Train the "translatable or not" classifier and run it over the whole registry (Experiment 4) (Zihan Deng). Done on December 1, trained on our converter's labels: 25.7% of criteria would become a rule (95% 25.1–26.4%; plausible range about 25–32% after the domain-shift check) ([results/17](results/17_translatable_share.md))
- [x] Compare local and cloud models on the TrialGPT expert labels (test set of 545 criteria; see Experiment 3 in the research plan)
- [x] Translate the first five diseases (1,795 trials, 24,433 distinct criteria) into rules (November 24, prompt `conv3-v1`, cost US$20.51)
- [x] Cancer sample: 150 trials, 2,812 criteria (reported separately)
- [x] Scope for the three cancers: we chose option A, sample-only translation, used for Experiment 4
- [x] Full dependency index (built in the R5 replay, 1,795 trials)
- [x] Identical rule expressions are evaluated only once (32% of rule evaluations reused, results unchanged); streaming already ran only the per-batch engine
- [ ] Engineering left over from R5: stop storing evidence in results to make the state smaller; rewrite or reclassify the 258 criteria with "whole category" dependencies; the full state change table (about 30 million rows) was not written
- [x] Generate the main population: 16,000 regular + 3,000 enriched, 22,901 patients in total, 26,586,625 events (19.19 million in the replay window), events Parquet 1.42 GB; code vocabulary recomputed. Records before 2016-11-01 serve as the history at the start

### Layer 3: online part at full scale (moved up to start on November 24, target December 4)

Do this layer first, then go back to the remaining full translation and classifier in layer 2.

- [x] Event replayer: reads the event table and writes into Kafka by timestamp, adjustable speed, resumable (`jobs/07_replay_to_kafka.py`)
- [x] Spark Structured Streaming job: reads Kafka, computes with "one step per patient", writes PostgreSQL (`jobs/08_stream_match.py`). Identical row by row to offline R4, including restarts after two forced interruptions
- [x] Candidate gate (disease, age, sex; `now` mode) — already in the engine, just wired into streaming
- [x] Timers: handle age and time windows — already in the engine
- [x] Cascade — already in the engine
- [x] Large-model judging service (November 24): cache, direct answers when there is no relevant record, local answers, answers that would rule a patient out go to the cloud for review; bookkeeping and spending cap
- [x] Feed judging answers back asynchronously into each patient's state (November 24): answers use the same topic and do not advance the watermark; stale ones are dropped; the bridge answers only the latest, orders by closeness to "eligible", and can have an hourly cap. The verified numbers all come from the stub judge
- [x] Batch wrap-up channel (`jobs/11 --judge-batch`): selects the latest requests, asks the stream for a facts view, chunked bookkeeping, resume, budget, dry run, per round. Verified with the stub only
- [x] Smoke test of a real model through the stream (Haiku 5.5, 380 tasks, US$0.0465)
- [x] Large judging batch with a real model: 1,000-patient sample, all pending text criteria (November 26, US$12.07)
- [x] Judge the pairs with ≤2 items left across all patients (November 26–27, Haiku 5.5 only, US$7.78): of 45,143 pairs, 27,468 ruled out; streaming and offline fed the same answers, final pairs 0 differences, state changes differ by 2 rows on each side, only in the "which criteria changed" column
- [x] Trial update stream, consumer logic: fetch each day's changed trials from the API (`scripts/fetch_trial_updates.py`; November 23–30 fetched), classify each trial version, reuse existing rules, and match new and changed trials against existing patients (`src/ctm/trialupd/`, `jobs/13_trial_updates.py`). Done and checked on the host with an in-memory store: 0 differences from a from-scratch evaluation at 1,000 and 22,901 patients, idempotent (December 1, [results/19](results/19_trial_updates.md)) (Yuxi Luo)
- [x] Trial update stream, streaming path: Kafka → Spark Structured Streaming → PostgreSQL run on the real update days at 1,000 and 22,901 patients, 0 differences against the from-scratch reference; crash/restart and replay checks passed; latency measured (8.2 seconds from message to committed rows for one day at 22,901 patients) (December 1, [results/19](results/19_trial_updates.md) section 6b) (Yuxi Luo)
- [x] Convert the outstanding criteria texts of the trial updates (104 texts for November 25–30): done December 2 by hand with `scripts/convert_trial_updates.py`, one paid batch, US$0.17; all 35 in-scope versions now fully matchable ([results/19](results/19_trial_updates.md) section 7). Converting new texts on the spot inside the stream is not done; they stay "not yet converted" until the script is run
- [x] Baseline counters: B1, B2, B3, three caching modes, cascade on/off; real runs on 300 patients, all counts match
- [x] Wire "one step per patient" into Spark's stateful operator (state API v2, RocksDB state, event-time timers)
- [x] Run metrics written to the database: per micro-batch throughput, time per stage, latency, number of large-model requests needed (`batch_metrics`); cost to be added once the judging service is connected
- [x] First version of the backend API and dashboard (read-only FastAPI, 127.0.0.1:8893)
- [x] Web check on real answers (`stream_judge_1000`, rules `full_a_conv3`) and auto-refresh watched during a live replay of 1,000 patients at 200 events/s (December 3, [results/08_web.md](results/08_web.md) Section 8). Real answers arriving live were not seen (no model called in that run)

### Layer 4: experiments and web (December 5 to 8)

- [x] Local version of Experiment 1: fair comparison of R0 to R4 under three caching modes (pilot of 100 trials)
- [x] Experiment 1: rerun with the full rules (R5, no answers)
- [ ] Experiment 1: a short segment with real large-model calls for text criteria (Yuxi Luo). Not done; designed and counted on December 1 ([results/18](results/18_consistency_full_rules.md), section 6): US$0.37–1.84 expected (US$0.48–2.37 pessimistic) for the three segments, with one answer cache shared by all arms. It would add little: the counts per arm are already exact without answers, and the paid tasks of B2 and B3 are a subset of ours
- [x] Streaming run once with the full rules (1,000-patient sample, identical to offline)
- [x] Streaming over all patients with the full rules (finished on the evening of November 26, identical to offline; run in segments). Tried on November 26, it stopped at 17% (53 minutes, about 3.2 million events; 1,600–2,400 events per second and getting slower, it would take over 4 hours; memory reached 12.4 GiB). The slowness was in the driver collecting output and a single process writing to the database, not in the engine. Three stub experiment schemas and four old checkpoints were cleaned up (about 22.5 GB). Parallel database writes were then built (verified on 1,000 patients); the second all-patient run had its JVM killed by OOM in batch 1 (recorded in the kernel log). After lowering memory it reached 58% (batch 27) and stopped by rule because of data disk space. After reducing disk growth it reached 94% (batch 44) and stopped by rule because of virtual disk file growth. After compacting the virtual disk it ran the last few batches; the results are identical to offline
- [x] Parallel database writes: executors COPY into staging tables, one merge per batch, no duplicate writes after a crash; verified on 1,000 patients (identical to offline, identical column by column to the old writer, identical after two forced interruptions)
- [ ] Write less per batch (narrow rows only for state, etc.); index rebuild time; comparison before and after PostgreSQL configuration changes (Yuxi Luo)
- [x] Experiment 2: full recomputation at checkpoints, baseline with timers turned off (Yuxi Luo). Done on December 1 on a 5% patient sample (1,145 patients) with the full rule set, every patient compared at 20 checkpoints: timers on 0 different; timers off 304,299 wrong criterion results and 240,072 wrong trial statuses, all from time-dependent rules ([results/18](results/18_consistency_full_rules.md)). All 22,901 patients with every patient compared were not run
- [x] Per-criterion judging for Experiment 3: TrialGPT expert labels
- [x] Script and dry run for TREC 2021 ranking (`scripts/trec_rank.py`): 75 patients, 15,437 pairs, 202,910 requests (deduplicated; criterion splitting changed to match TrialGPT). Linear score, criterion splitting, NDCG gain and graded P@10 were checked against TrialGPT's code and paper; which classes AUROC uses cannot be verified, so three variants are reported. The earlier estimate of "Haiku about US$2.5–2.8, Sonnet about US$21" was wrong (it assumed one request per trial; we make one per criterion)
- [x] Experiment 3: paid TREC 2021 ranking run (November 29, [results/15](results/15_trec2021_ranking.md)). All 75 patients with Haiku would be about US$13.37 (pessimistic 23.05), which we cannot afford; we ran 20 random patients, Haiku 5.5 only, actual cost US$3.63. NDCG@10: our scoring 0.6698, TrialGPT linear scoring 0.6785, random order 0.3897. The intervals are wide; we cannot pair with TrialGPT patient by patient and use only the linear aggregation (without their second-step GPT-4 scoring); and the paper has no separate TREC 2021 number to compare against
- [x] Experiment 3: paired comparison of the scorings, cause of the AUROC gap (ties in the ruled-out block), added scoring `ours_then_linear` (ranks exactly like the linear score on these 20 patients, so no gain over that baseline), bound on the 69 unscored pairs (at most 0.005) (December 1, [results/15](results/15_trec2021_ranking.md) section 7) (Wentao Li)
- [x] Streaming part of Experiment 5: full-scale throughput, core-count and shuffle-partition comparison, where the time goes, latency at demo speed
- [x] Experiment 5: arrival rate raised step by step until the stream breaks, and multiple partitions read close to the latest offset (Yuxi Luo). Done on December 1 ([results/20](results/20_throughput_ladder.md)): 1,000 events/s sustained, 1,400 failing, with 22,901 patients; 4 partitions near the head identical to 1. The 100,000-patient population was not generated; a 2x cloned load-test population was run, the 4x clone and 8 partitions were not (disk)
- [x] Experiment 6: upper-age-limit charts; exclusion trends for other populations, distribution of numeric thresholds (Zihan Deng). Done on December 1 ([results/16](results/16_registry_statistics.md))
- [x] Patient page: record timeline; each trial shows "ruled out" or "candidate, N items left to confirm", with the items left split by kind (waiting for the large model, only a human can confirm, not in the data, the part a rule cannot query, rule evaluated to "unknown"); trials with "only one item left"
- [x] Trial page (inside the query page): how this trial's candidate list changes by month, the candidate patients, how many pairs each criterion ruled out; plus a separate trial registry statistics page
- [ ] Paste a free-text case description and match it on the spot (not done yet; the current query page queries by trial) (Wentao Li)
- [ ] Finalize all charts (each member for their own experiments)

### Layer 5: demo (December 9 to 11)

- [ ] Fix the demo flow and walk through it in full three times. The demo uses "ruled out / candidate (N items left to confirm)" and does not promise "fully eligible": most trials have criteria that records cannot decide. The focus is showing how one trial's candidate list changes month by month (Zihan Deng: demo script; Wentao Li: demo pages)
- [ ] Demo on the Mac: the bundle tool (`scripts/demo_bundle.py`) and the setup note ([setup/05_demo_on_mac.md](setup/05_demo_on_mac.md)) are written, with unit tests; the first real export is not yet run, and nothing is yet exercised on macOS (Wentao Li). For the live segment: never run `jobs/07_replay_to_kafka.py topics --recreate` on the Windows laptop, it empties the default topics that hold the recorded runs; only on a machine whose topics hold nothing we need
- [ ] Prepare a screen recording to use if something goes wrong live
- [ ] Slides and script for the class presentation
- [ ] Presentation notes (each member for their own part): what each module does, why it is done this way, likely questions

### Layer 6: wrap-up (December 12 to 18)

- [ ] Report, at most 10 pages, organized by the grading items (sections as in "Division of work")
- [ ] Clean up the code, README, run instructions (Zihan Deng)
- [ ] Push to GitHub (the Sapphirine organization required by the course)
- [ ] Record the video and upload to YouTube
- [ ] Submit on December 18

## Open decisions

| When | Decision |
|---|---|
| Done | Download and install list agreed; Claude Sonnet 5.5 chosen as the cloud model, key kept in `.env`; Docker Desktop opened; Ollama upgraded |
| Now (to decide) | Disease tiers: primary = type 2 diabetes, hypertension, chronic kidney disease; secondary = asthma, COPD. Agree or change? See research plan 3.1 |
| Decided November 24 | Translation scope: **option A**, first five diseases in full + cancer sample, translation about US$19 |
| Decided November 25 | Cloud spending cap for the whole project **US$60**. US$50.73 spent by December 2, about US$9.27 left |
| Decided November 25 | Haiku (thinking on, effort low) does the bulk of judging; Sonnet only a small share: a random audit sample, plus answers that would rule a patient out among the pairs closest to confirmation |
| Decided November 25 | Judging all patients and trials is not a goal (the proposal did not promise it either). The remaining roughly US$33 is used per the plan in section 8.1 of the research plan; the size of the patient sample is set first by a dry run |
| Before the demo (to decide) | How to match demo speed with judging speed: at 10 seconds per simulated month, about 1,200 new judging tasks per second (figure under the stub judge), while the local model can judge only 1–2 per second. Options: slow down the replay, connect a real model only for some patients and trials, set an hourly cap on the bridge |

To-do items outside the layer checklists:

| When | What | Owner |
|---|---|---|
| Now | Set a monthly spending limit in the Anthropic Console as a backstop | Zihan Deng |
| At the end of each layer | Spend ten-odd minutes reviewing the results and decide whether to adjust | All |
| From December 9 | Learn the presentation notes, rehearse the demo | All |
| From December 12 | Read through the report; each member records their own part of the video | All |
