# 15 TREC 2021 ranking: 20 random patients, Haiku 5.5, actual spend $3.63

The run took place from 2026-11-29 14:33 to 15:31 (local time). The option chosen was `topics:20:6893` (20 patients drawn at random with seed 6893); the cap for this step was $6.00.
Haiku 5.5 only (Batch API, adaptive thinking, effort low, max_tokens 2000, prompt judge-v2, the original medical note as `facts.note`), no Sonnet review. Run only on the host, without Docker.

## Conclusions

1. **Cost (measured, ledger): $3.632709**, 51,004 paid requests, **$0.0000712** per request on average.
   - The estimate (dry run) was $3.40, at $0.0000667 per request (from a 1,005-request pilot with medical notes; the pilot measured $0.0000618), pessimistic estimate $5.84. The actual unit price was 6.8% above the estimate, and the total cost 6.8% above.
   - The first chunk's unit price was $0.0000787, 18% above the estimate; it then fell chunk by chunk, to $0.0000628 for the last chunk (see section 1).
   - Within this step's cap of $6.00 (61% used); the spending limit was not triggered.
   - Judge ledger total: $22.435727 → **$26.068436**.
2. **Ranking results (measured, `score_topics_20_6893.json`)**: 20 patients, 3,958 patient–trial pairs, of which 69 pairs lack answers (see section 3); scored on 3,889 pairs. Our score NDCG@10 0.6698; the same answers with TrialGPT's linear score 0.6785; random order 0.3897 (section 2).
3. **Failures**: 0 error results; 0 batches failed as a whole; **64 unparseable answers** (0.13% of paid requests); in addition, 38 answers had a known minor format flaw and parsed successfully after a rule-based repair. No requests were resent.
4. **Memory and GPU (measured)**: peak memory of the run's process group 0.54 GB (cap 4 GB); system available memory at least 14.0 GiB; no GPU memory use by this run was seen (section 4).
5. **Paired comparison of the scorings (measured, no API calls, section 7)**: with the same answers, the linear score beats our score on AUROC eligible vs excluded by +0.0548 [0.0224, 0.0827] (18 of 20 patients, permutation p = 0.0017) and on AUROC eligible vs the rest by +0.0701 (all 20 patients); NDCG@10 and the three P@10 differences are not distinguishable from zero with 20 patients. The whole AUROC gap comes from our score giving every ruled-out trial the same value (-1). Of four scorings fixed in advance, "our score first, ties broken by the linear score" was chosen and passed the pre-set adoption rule; on these 20 patients it ranks exactly as the linear score. The 69 unscored pairs move any headline number by at most 0.005.

## 1. Cost and batches (measured, ledger `spend_ledger.jsonl`, purpose `judge:trec2021`)

| Chunk | Paid requests | Cost | Average price | Average input | Average cache read | Average output |
|---|---|---|---|---|---|---|
| 1 | 9,071 | $0.713799 | $0.0000787 | 505 | 767 | 198 |
| 2 | 9,447 | $0.760886 | $0.0000805 | 514 | 767 | 204 |
| 3 | 9,270 | $0.646155 | $0.0000697 | 433 | 767 | 177 |
| 4 | 9,221 | $0.615819 | $0.0000668 | 404 | 767 | 171 |
| 5 | 9,241 | $0.597546 | $0.0000647 | 353 | 767 | 173 |
| 6 | 4,754 | $0.298505 | $0.0000628 | 352 | 767 | 165 |
| Total | 51,004 | $3.632709 | $0.0000712 | 433 | 767 | 183 |

- Token totals: input 22,102,942, cache read 39,115,466, cache write 4,602, output 9,326,754.
- All `claude-haiku-5-5`, all ending with `end_turn`; 51,004 new ledger rows, no double-entry rows.
- The change in average price per chunk tracks the change in average input tokens (each chunk asked about different patients and trials, with criterion texts of different lengths); not investigated further.
- Requests: 20 patients, 3,958 pairs, 54,961 requests; after deduplication the dry run gave 51,007 distinct questions; 51,004 were actually sent, each question only once. The reason for the 3 fewer was not investigated.
- The run was split into 6 calls (10,000 requests each, 4,961 in the last), one batch per call; before each call the spending guard re-read the ledger, and all 6 chunks were allowed through.
- Answers: 54,891 requests have answers (50,940 paid answers, 3,951 duplicate requests for the same question taken from the cache). Verdicts: not met 29,401, uncertain 16,345, met 9,145.
- Time: 3,498 seconds from start to end (about 58 minutes), shorter than the expected 75–90 minutes. Per-chunk times were not recorded separately.
- Limits: `--max-usd 28.4357` (ledger total, = 22.435727 at the start + 6.00); $26.07 at the end; `CTM_JUDGE_ALLOW_OVER_CAP` was not set, and the $35.00 hard cap was never touched.

## 2. Ranking metrics (measured, `trec_rank.py score`)

Scoring uses only pairs with all answers (`--allow-partial` not added). The 95% intervals are from a bootstrap over patients (2,000 resamples, seed 6893).

| Metric | Our score | TrialGPT linear score (same answers) | Random order |
|---|---|---|---|
| NDCG@10 | 0.6698 [0.5604, 0.7658] | 0.6785 [0.5588, 0.7873] | 0.3897 |
| P@10 (TrialGPT's definition) | 0.6759 [0.5671, 0.7681] | 0.6840 [0.5734, 0.7788] | 0.3897 |
| P@10 (eligible) | 0.6211 [0.5103, 0.7220] | 0.6298 [0.5146, 0.7366] | 0.2683 |
| P@10 (relevant) | 0.7308 [0.6181, 0.8238] | 0.7381 [0.6224, 0.8357] | 0.5111 |
| AUROC eligible vs excluded (mean over patients) | 0.6947 [0.6666, 0.7206] | 0.7495 [0.7159, 0.7790] | 0.5 |
| AUROC eligible vs the rest (mean over patients) | 0.6906 [0.6551, 0.7226] | 0.7606 [0.7260, 0.7942] | 0.5 |
| AUROC excluded vs the rest (mean over patients) | 0.5724 [0.5304, 0.6112] | 0.5709 [0.5166, 0.6238] | 0.5 |
| AUROC eligible vs excluded (all pairs pooled) | 0.6939 | 0.7449 | 0.5 |

- There are only two baselines, both computed in the script: the ranking built from the same answers with TrialGPT's linear score, and random order (the expected value when all trials are tied; no cost). The script does not compare with the numbers published in the TrialGPT paper.
- The NDCG@10 and P@10 intervals of the two scores overlap heavily; on AUROC (eligible vs excluded, vs the rest) the linear score is higher by about 0.06–0.07, and the intervals barely overlap. The paired test is in section 7.
- Random order is computed over all 3,958 pairs and the other two columns over 3,889 pairs, so the denominators are not exactly the same.

## 3. Pairs missing answers

- 64 questions had unparseable answers (all recorded as `unparseable` under `failed` in the batch files; 6, 10, 11, 11, 20, 6 in the 6 chunks respectively; the cumulative count in the log is also 64). These questions have no answer; they correspond to 70 requests and 69 pairs.
- These 69 pairs are left out of scoring entirely (all 20 patients are still in). These questions were not resent (that would need another paid run).

## 4. Memory and GPU (measured)

- Before the start: available memory 16.05 / 31.43 GiB, available virtual memory 36.96 / 60.43 GiB, D drive free 126.0 GiB; GPU memory used 1,920 / 12,227 MiB (other programs).
- During the run, one sample every 5 minutes (`run_topics20_mem.jsonl`, 12 during the run; after the run ends, the sampling script records at most 2 more samples with no process and then stops itself):
  - the highest working set of this run's python processes was 266 MB, the peak working set of a single process 570 MB; `run_capped` reports a peak of 0.54 GB for the whole process group (cap 4 GB); it was not killed.
  - System available memory at least 14.0 GiB.
  - GPU memory used 2,000–2,328 MiB; python is not in the list of processes on the GPU. The changes in GPU memory come from other programs; this run did not use the GPU.
- After the end: GPU memory used 2,051 MiB; available memory 15.0 GiB. Peak of the scoring process 0.19 GB.

## 5. What was not measured or not verified

- Whether the verdicts themselves are correct: TREC only gives trial-level labels, with no per-criterion ground truth.
- The 64 unparseable answers were not asked again. Section 7.6 bounds their effect (at most 0.005 on any headline metric); the bounds are exact for the eligible-vs-excluded and eligible-vs-rest AUROC only, and are the results of extreme assignments, not proven bounds, for NDCG@10, P@10 and AUROC excluded vs the rest.
- Only 20 patients (drawn at random from 75), so the intervals are wide; it was not run on all 75 patients. 20 patients cannot separate scorings whose NDCG@10 or P@10 differ by about 0.01; only the AUROC differences of about 0.04 to 0.07 are distinguishable.
- The paired tests in section 7 are not corrected for multiple comparisons (7 metrics, 4 candidates, 2 baselines).
- The scoring candidates were fixed before their results were computed, but they were compared on the same 20 patients the gap was first seen on; the split check uses halves of only 10 patients, and the two halves chose different candidates (section 7.5). Whether "ties broken by the linear score" stays ahead of "ties broken by the inclusion fraction" on the other 55 patients is not known.
- The NDCG@10 and P@10 difference between our score and the linear score comes entirely from the 1e-9 in the linear score's denominator (section 7.3), which TrialGPT's code also has; we did not check whether it is intended there.
- Our scoring and the candidates were not tried with TrialGPT's second, language-model aggregation step, which we do not run.
- No direct comparison with the numbers published in the TrialGPT paper (candidate sets, models and criterion splitting all differ).
- The 3-question gap between the dry run's 51,007 questions and the 51,004 actually sent was not investigated.
- Why the average price fell chunk by chunk: we only saw that it tracks input tokens; not investigated in depth.
- GPU memory was only sampled as whole-card usage and the process list (per-process GPU memory shows as N/A); the sampling interval is 5 minutes, so peaks in between are not visible.

## 6. Commands and files

```powershell
# Check (no cost)
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\trec_rank.py check
# Paid run
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe -u scripts\trec_rank.py run --option topics:20:6893 --max-usd 28.4357 --i-accept-spend
# Scoring (no cost)
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\trec_rank.py score --option topics:20:6893
# Paired comparison, tie diagnostics, candidates, split check, bounds (no cost; section 7)
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\trec_scoring_analysis.py --option topics:20:6893
# The adopted scoring by name, and all scorings with partial pairs (each writes its own file; no cost)
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\trec_rank.py score --option topics:20:6893 --scorings ours,ours_then_linear
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\trec_rank.py score --option topics:20:6893 --scorings trialgpt_linear,ours,ours_then_linear --allow-partial
```

Files (`data/processed/judge/trec2021/`):
- `run_topics20.log` (run log), `run_topics20_mem.jsonl` (memory and GPU memory samples);
- `answers_topics_20_6893.jsonl` (answers for 54,891 requests), `score_topics_20_6893.json` (metrics), `dry_run.json` (dry run);
- batch files in `data/processed/judge/batches/trec2021/` (6 of them);
- `scoring_candidates_prereg.json` (candidates, choice rule and adoption rule, written before the candidates were computed), `scoring_analysis_topics_20_6893.json` (everything in section 7), `score_topics_20_6893__ours+ours_then_linear.json` and `score_topics_20_6893__trialgpt_linear+ours+ours_then_linear__partial.json`. `score_topics_20_6893.json` is unchanged.

Code: `ctm/judge/ranking_analysis.py` (pair counts, lexicographic scorings, paired tests, tie diagnostics), `ctm/judge/ranking.py` (`ours_then_linear_score` and the `SCORINGS` registry; the default scorings are unchanged), `scripts/trec_scoring_analysis.py`; tests in `tests/judge/test_ranking_analysis.py`.

## 7. Paired comparison of the scorings, and why ours is lower on AUROC

Measured on 2026-12-01 from the stored answers only (no API calls, no spend), `scripts/trec_scoring_analysis.py`, output `scoring_analysis_topics_20_6893.json`; peak memory 0.91 GB (cap 4 GB). The script first recomputes both baselines and checks that they equal `score_topics_20_6893.json` (they do). Same 3,889 pairs as section 2 unless stated.

### 7.1 Paired results: our score vs the linear score (same answers, same 20 patients)

Difference = linear minus ours, per patient, then averaged. Interval: paired bootstrap over patients, 2,000 resamples, seed 6893, percentile 95%. p (perm.): exact two-sided sign-flip permutation test on the mean difference (all 2^20 sign patterns). p (sign): two-sided sign test on the non-zero differences.

| Metric | Ours | Linear | Difference [95%] | Patients linear better / ours better / equal | p (perm.) | p (sign) | Distinguishable from 0 with 20 patients? |
|---|---|---|---|---|---|---|---|
| NDCG@10 | 0.6698 | 0.6785 | +0.0087 [-0.0207, 0.0354] | 13 / 6 / 1 | 0.565 | 0.167 | No |
| P@10 (TrialGPT's definition) | 0.6759 | 0.6840 | +0.0080 [-0.0004, 0.0185] | 6 / 4 / 10 | 0.145 | 0.754 | No |
| P@10 (eligible) | 0.6211 | 0.6298 | +0.0087 [-0.0006, 0.0200] | 6 / 3 / 11 | 0.145 | 0.508 | No |
| P@10 (relevant) | 0.7308 | 0.7381 | +0.0074 [-0.0016, 0.0177] | 6 / 3 / 11 | 0.172 | 0.508 | No |
| AUROC eligible vs excluded | 0.6947 | 0.7495 | **+0.0548 [0.0224, 0.0827]** | 18 / 2 / 0 | 0.0017 | 0.0004 | **Yes** |
| AUROC eligible vs the rest | 0.6906 | 0.7606 | **+0.0701 [0.0528, 0.0881]** | 20 / 0 / 0 | < 0.00001 | < 0.00001 | **Yes** |
| AUROC excluded vs the rest | 0.5724 | 0.5709 | -0.0015 [-0.0422, 0.0312] | 12 / 8 / 0 | 0.950 | 0.503 | No |

Per-patient differences (linear minus ours):

| Patient | Pairs | NDCG@10 | P@10 TrialGPT | P@10 eligible | P@10 relevant | AUROC elig. vs excl. | AUROC elig. vs rest | AUROC excl. vs rest |
|---|---|---|---|---|---|---|---|---|
| trec-20212 | 243 | +0.0170 | +0.0112 | +0.0225 | 0.0000 | +0.0871 | +0.0809 | +0.0822 |
| trec-20214 | 228 | -0.0319 | 0.0000 | 0.0000 | 0.0000 | +0.0239 | +0.0489 | -0.0262 |
| trec-202110 | 139 | +0.0007 | 0.0000 | 0.0000 | 0.0000 | +0.0304 | +0.0450 | -0.0339 |
| trec-202113 | 207 | +0.0197 | -0.0028 | 0.0000 | -0.0056 | +0.0840 | +0.0932 | -0.0178 |
| trec-202114 | 210 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | +0.0552 | +0.0718 | -0.0549 |
| trec-202116 | 239 | -0.0392 | 0.0000 | 0.0000 | 0.0000 | +0.0477 | +0.0172 | +0.0513 |
| trec-202119 | 170 | +0.0397 | 0.0000 | 0.0000 | 0.0000 | +0.0964 | +0.0986 | +0.0531 |
| trec-202126 | 183 | +0.0471 | +0.0151 | -0.0043 | +0.0344 | -0.0090 | +0.0058 | -0.0337 |
| trec-202127 | 313 | +0.0626 | -0.0051 | -0.0206 | +0.0103 | +0.0126 | +0.0262 | -0.0480 |
| trec-202142 | 129 | +0.1390 | +0.0571 | +0.0571 | +0.0571 | +0.0564 | +0.0569 | +0.0155 |
| trec-202143 | 216 | +0.0125 | 0.0000 | 0.0000 | 0.0000 | +0.0300 | +0.0686 | -0.0602 |
| trec-202146 | 221 | +0.0593 | +0.0589 | +0.0589 | +0.0589 | -0.1462 | +0.0703 | -0.2818 |
| trec-202148 | 165 | -0.0265 | 0.0000 | 0.0000 | 0.0000 | +0.1105 | +0.0957 | +0.0888 |
| trec-202149 | 167 | -0.1442 | -0.0250 | -0.0167 | -0.0333 | +0.0906 | +0.1071 | +0.0231 |
| trec-202160 | 231 | +0.0394 | +0.0040 | +0.0040 | +0.0040 | +0.0768 | +0.0798 | +0.0423 |
| trec-202165 | 192 | -0.1427 | 0.0000 | 0.0000 | 0.0000 | +0.1126 | +0.1198 | +0.0048 |
| trec-202167 | 232 | +0.0129 | -0.0048 | +0.0032 | -0.0127 | +0.0189 | +0.0120 | +0.0321 |
| trec-202169 | 92 | -0.0048 | 0.0000 | 0.0000 | 0.0000 | +0.2098 | +0.1515 | +0.1173 |
| trec-202171 | 162 | +0.0612 | +0.0517 | +0.0689 | +0.0344 | +0.0328 | +0.0329 | +0.0132 |
| trec-202174 | 150 | +0.0528 | 0.0000 | 0.0000 | 0.0000 | +0.0750 | +0.1196 | +0.0034 |

(trec-202146 has a single excluded trial, so its eligible-vs-excluded AUROC rests on one trial.)

### 7.2 How each scoring turns answers into a pair score

Labels (TREC 2021 qrels, checked against `qrels2021.txt` by `trec_rank.py check`): 2 = eligible, 1 = excluded, 0 = not relevant. In the 3,889 scored pairs: 1,076 eligible, 1,020 excluded, 1,793 not relevant.

- **Ours** (`ours_score`): if any inclusion criterion is answered not met or any exclusion criterion met, the pair is ruled out and scores **-1**, whatever else was answered. Otherwise the score is the share of inclusion criteria answered met (unknown counts as not met; exclusion answers other than met have no effect).
- **Linear** (`trialgpt_linear_score`, TrialGPT's matching score): met / (met + not met + unknown + 1e-9) over the inclusion criteria, minus 1 if any inclusion is not met, minus 1 if any exclusion is met. Unknown is handled exactly as in ours (counts in the denominator; exclusion unknown has no effect).
- So for a pair that is not ruled out the two scores are the same fraction (up to the 1e-9). They differ only (a) inside the ruled-out block, where the linear score keeps the inclusion fraction and subtracts 1 per failure type (range -2 to 0), and (b) through the 1e-9, which among equal fractions (2/4 vs 1/2, or 5/5 vs 3/3) puts the trial with more inclusion criteria first.
- On every eligible-vs-excluded pair of trials where our score orders the two, the linear score orders them the same way (no reversals in the 58,527 such pairs, table 7.3); it only breaks our ties. Ruled-out pairs stay below all others under the linear score too (the closest case is 71 pairs ruled out only by an exclusion with all inclusions met, at about -1e-9, versus 0 for a candidate with no inclusion met).

### 7.3 Where the AUROC gap comes from

Ruled out by our score, by label (the -1 block):

| Label | Pairs | Ruled out | Share | Of these: inclusion not met only / exclusion met only / both | Exactly 1 failing criterion | Mean inclusion fraction in the block | Linear <= -1.5 in the block |
|---|---|---|---|---|---|---|---|
| 2 eligible | 1,076 | 511 | 47.5% | 217 / 171 / 123 | 266 | 0.353 | 22.3% |
| 1 excluded | 1,020 | 856 | 83.9% | 253 / 254 / 349 | 275 | 0.273 | 38.2% |
| 0 not relevant | 1,793 | 1,507 | 84.0% | 742 / 176 / 589 | 496 | 0.189 | 37.8% |

Almost half of the eligible trials are ruled out by at least one answer (our judge rules them out; TREC's assessors did not), and inside the block they are distinguishable from excluded trials: more of their inclusion criteria are met and fewer have both an inclusion and an exclusion failure. Our score throws this away; a single exclusion answered met puts a trial with all inclusions met at the same -1 as a trial that fails everything.

Ties (per patient, then the median or mean over the 20 patients):

| | Ours | Linear |
|---|---|---|
| Distinct score values per patient (median) | 11.5 (7 to 22) | 62.5 (36 to 142) |
| Share of pairs in the largest tie group (mean) | 0.738 (0.556 to 0.873) | 0.149 (0.070 to 0.233) |
| Share of pairs in a tie group of 2 or more (mean) | 0.976 | 0.785 |

Under our score the largest tie group is the ruled-out block in every one of the 20 patients. Both AUROC and the tie-aware NDCG/P@10 count a tie as half a win (an average over all orders of the tied trials), so a tie group that holds both labels gives exactly 0.5 inside the group.

All eligible-vs-excluded pairs of trials within a patient (58,527 over the 20 patients), outcome under ours vs under linear; the contribution of each cell to the topic-mean AUROC difference (cells sum to the difference exactly):

| Ours | Linear | Pairs | Contribution to linear minus ours |
|---|---|---|---|
| eligible ahead | eligible ahead | 29,405 | 0 |
| tied | eligible ahead | 14,081 | +0.1266 |
| tied | tied | 1,367 | 0 |
| tied | excluded ahead | 8,273 | -0.0719 |
| excluded ahead | excluded ahead | 5,401 | 0 |
| any other combination | | 0 | 0 |
| **Total** | | 58,527 | **+0.0548** |

So 40.5% of the eligible-vs-excluded comparisons are ties under our score; the linear score resolves them correctly 14,081 times and wrongly 8,273 times, which is the whole gap. The ties by the value they sit at:

| Our tied value | Eligible-vs-excluded pairs tied | Share of all 58,527 | AUROC inside the group with the linear score as tie-breaker |
|---|---|---|---|
| -1 (ruled out) | 22,988 | 39.3% | 0.6258 |
| 0 (not ruled out, no inclusion met) | 353 | 0.6% | 0.5 (linear also tied) |
| between 0 and 1 | 190 | 0.3% | 0.4974 |
| 1 (all inclusions met) | 190 | 0.3% | 0.5658 |

For AUROC eligible vs the rest the same decomposition gives +0.1320 and -0.0619 from the tied cells (total +0.0701).

Splitting the step from ours to linear into its three parts (diagnostic scorings, each adding one part; not candidates):

| Step | NDCG@10 | AUROC eligible vs excluded | AUROC eligible vs rest |
|---|---|---|---|
| ours -> order the ruled-out block by the inclusion fraction | 0 (identical in all 20) | +0.0418 [0.0091, 0.0693] | +0.0700 [0.0472, 0.0935] |
| -> also subtract 1 per failure type (= linear with an exact fraction) | 0 (identical in all 20) | +0.0118 [-0.0012, 0.0250] | -0.0004 [-0.0152, 0.0119] |
| -> add the 1e-9 (= linear) | +0.0087 [-0.0207, 0.0354] | +0.0013 [0.0004, 0.0024] | +0.0006 [-0.0000, 0.0011] |

Ordering the ruled-out block leaves NDCG@10 and P@10 identical in all 20 patients, so the block does not reach the top 10 in any of them; it changes AUROC only. The NDCG@10 and P@10 differences between ours and linear come only from the 1e-9: among trials with equal inclusion fractions, most visibly those not ruled out with all inclusions met (140 eligible, 22 excluded, 45 not relevant), the linear score ranks the one with more inclusion criteria first, where our tie-aware metrics average over the tied order. Unknown answers are not the cause: both scorings count them the same way.

### 7.4 Candidate scorings (fixed in advance)

Before any candidate was computed, four candidates, a choice rule and an adoption rule were written to `scoring_candidates_prereg.json`. All are defined from the system's own semantics (`ctm.match.trial`: ruled out / possible / eligible, and "items left" = failing + pending criteria), compared lexicographically:

- `ours_then_linear`: our score, ties broken by the linear score.
- `ours_then_frac`: our score, ties broken by the fraction of inclusion criteria met.
- `status_items_left`: the system's status (ruled out < possible < eligible), then fewer items left first. Unlike ours, an exclusion answered unknown counts as an item left.
- `status_items_left_then_linear`: as above, remaining ties broken by the linear score.

Choice rule: highest J = (NDCG@10 + AUROC eligible vs excluded) / 2 (topic means). Adoption rule: present the chosen candidate as the main scoring only if (i) its paired 95% interval against ours on AUROC eligible vs excluded excludes 0, (ii) its NDCG@10 interval is not entirely below 0, and (iii) in the split check the candidate chosen on each half has a positive held-out J difference from ours.

All candidates, same 3,889 pairs (bootstrap intervals over patients, paired differences against ours with the paired bootstrap and p (perm.)):

| Scoring | NDCG@10 | P@10 TrialGPT | P@10 elig. | P@10 rel. | AUROC elig. vs excl. | AUROC elig. vs rest | AUROC excl. vs rest | J |
|---|---|---|---|---|---|---|---|---|
| ours (baseline) | 0.6698 | 0.6759 | 0.6211 | 0.7308 | 0.6947 | 0.6906 | 0.5724 | 0.6823 |
| linear (baseline) | 0.6785 | 0.6840 | 0.6298 | 0.7381 | 0.7495 | 0.7606 | 0.5709 | 0.7140 |
| ours_then_linear | 0.6785 | 0.6840 | 0.6298 | 0.7381 | 0.7495 | 0.7606 | 0.5709 | **0.7140** |
| ours_then_frac | 0.6698 | 0.6759 | 0.6211 | 0.7308 | 0.7365 | 0.7605 | 0.5495 | 0.7031 |
| status_items_left | 0.6391 | 0.6339 | 0.5976 | 0.6702 | 0.7044 | 0.6983 | 0.5928 | 0.6717 |
| status_items_left_then_linear | 0.6691 | 0.6665 | 0.6315 | 0.7015 | 0.7100 | 0.7052 | 0.5914 | 0.6895 |

| Candidate minus ours | NDCG@10 | p | AUROC elig. vs excl. | p | AUROC elig. vs rest | p | Other differences with an interval excluding 0 |
|---|---|---|---|---|---|---|---|
| ours_then_linear | +0.0087 [-0.0207, 0.0354] | 0.565 | +0.0548 [0.0224, 0.0827] | 0.0017 | +0.0701 [0.0528, 0.0881] | < 0.00001 | none |
| ours_then_frac | 0 (identical) | 1 | +0.0418 [0.0091, 0.0693] | 0.014 | +0.0700 [0.0472, 0.0935] | 0.00003 | none |
| status_items_left | -0.0307 [-0.0660, 0.0024] | 0.086 | +0.0097 [-0.0201, 0.0381] | 0.535 | +0.0078 [-0.0066, 0.0226] | 0.318 | P@10 TrialGPT -0.0420 [-0.0799, -0.0042], p 0.043; P@10 relevant -0.0605 [-0.0978, -0.0249], p 0.004 |
| status_items_left_then_linear | -0.0007 [-0.0415, 0.0399] | 0.974 | +0.0153 [-0.0151, 0.0436] | 0.340 | +0.0147 [0.0008, 0.0289] | 0.064 | none other |

Bootstrap intervals of the candidates on their own (95%, over patients): `ours_then_linear` NDCG@10 [0.5588, 0.7873], AUROC eligible vs excluded [0.7159, 0.7790] (the same as the linear column of section 2); `ours_then_frac` [0.5604, 0.7658] and [0.7029, 0.7667]; `status_items_left` [0.5326, 0.7325] and [0.6621, 0.7427]; `status_items_left_then_linear` [0.5455, 0.7784] and [0.6675, 0.7481].

- `ours_then_linear` gives exactly the same per-patient value as the linear score on every metric (paired difference 0 in all 20 patients), as section 7.2 predicts.
- Ordering by the system's status with items left (`status_items_left`) is worse at the top of the ranking: P@10 (relevant) drops by 0.06. By construction it ranks a pair with few pending items above one with more inclusions met but more pending items, and it counts an exclusion answered unknown as an item left; which of these causes the drop was not separated. It is ahead of ours only on AUROC excluded vs the rest, not distinguishably.

### 7.5 Split check

The 20 patient ids sorted and shuffled with seed 6893; half A = trec-202113, -14, -16, -26, -46, -48, -49, -60, -65, -69; half B = trec-202110, -19, -2, -27, -4, -42, -43, -67, -71, -74. The choice rule is applied on one half and the chosen candidate is evaluated on the other.

| Chosen on | J of the candidates on that half | Chosen | Held-out half: J chosen minus J ours | Held-out NDCG@10 difference | Held-out AUROC elig. vs excl. difference |
|---|---|---|---|---|---|
| A | ours_then_frac 0.6850, ours_then_linear 0.6798, status_items_left_then_linear 0.6557, status_items_left 0.6531 | ours_then_frac | +0.0146 (0.7213 vs 0.7067) | 0 (identical) | +0.0291 [0.0094, 0.0475], 8 of 10 better, p 0.025 |
| B | ours_then_linear 0.7482, status_items_left_then_linear 0.7234, ours_then_frac 0.7213, status_items_left 0.6904 | ours_then_linear | +0.0220 (0.6798 vs 0.6578) | -0.0192 [-0.0651, 0.0199], p 0.43 | +0.0632 [0.0037, 0.1156], 8 of 10 better, p 0.063 |

The two halves choose different candidates. What holds in both directions is the shared part: ordering the ruled-out block instead of tying it improves held-out AUROC; the held-out NDCG@10 change is 0 or not distinguishable from 0. Ten patients per half cannot tell `ours_then_linear` from `ours_then_frac`; on the full 20, `ours_then_frac` minus `ours_then_linear` is -0.0130 [-0.0264, -0.0004] on AUROC eligible vs excluded (permutation p 0.080, sign test p 0.064), at the edge of what 20 patients can show.

### 7.6 The 69 unscored pairs

The 70 missing answers (in 69 pairs: 16 eligible, 21 excluded, 32 not relevant) were filled in five ways and all 3,958 pairs scored. Both scorings are monotone in each answer (for inclusion: not met < unknown < met; for exclusion: met < unknown = not met), so "adversarial" (eligible pairs get the worst answers, all other pairs the best) and "oracle" (the reverse) are the exact lower and upper bounds for AUROC eligible vs excluded and eligible vs the rest; for the other metrics they are only extreme cases. `--allow-partial` (score a pair on its answered criteria only) is also shown.

| Missing answers set to | Ours NDCG@10 | Ours AUROC elig. vs excl. | Linear (= ours_then_linear) NDCG@10 | Linear AUROC elig. vs excl. |
|---|---|---|---|---|
| Left out (section 2, 3,889 pairs) | 0.6698 | 0.6947 | 0.6785 | 0.7495 |
| All favourable (inclusion met, exclusion not met) | 0.6714 | 0.6933 | 0.6794 | 0.7465 |
| All unfavourable (inclusion not met, exclusion met) | 0.6698 | 0.6918 | 0.6785 | 0.7465 |
| All unknown | 0.6714 | 0.6933 | 0.6794 | 0.7470 |
| Adversarial | 0.6698 | 0.6918 | 0.6785 | 0.7446 |
| Oracle | 0.6714 | 0.6933 | 0.6794 | 0.7484 |
| Answered criteria only (`--allow-partial`) | 0.6714 | 0.6933 | 0.6794 | 0.7469 |

The headline NDCG@10 can move by at most +0.0016 (ours) and +0.0009 (linear); AUROC eligible vs excluded by -0.0029 to -0.0014 (ours) and -0.0049 to -0.0011 (linear). The three P@10 variants move by at most +0.0013, AUROC eligible vs the rest by at most -0.0034 (linear) and -0.0030 (ours), AUROC excluded vs the rest by at most 0.0011, the pooled AUROC by at most 0.0027 (all from the output files). The gap between the scorings on AUROC eligible vs excluded stays between 0.0528 and 0.0551 under every fill. The unscored pairs do not change any conclusion.

### 7.7 Which scoring to report

The pre-set adoption rule is met (i: AUROC interval [0.0224, 0.0827] excludes 0; ii: NDCG@10 interval [-0.0207, 0.0354] is not entirely below 0; iii: held-out J differences +0.0146 and +0.0220). We therefore present **`ours_then_linear`** (our status first, the linear score as tie-breaker; `ctm.judge.ranking.ours_then_linear_score`, `trec_rank.py score --scorings ours_then_linear`) as the main TREC 2021 ranking score, and keep the original `ours` numbers of section 2 next to it. Suggested wording:

> With the same Haiku 5.5 answers, ranking trials by our status and breaking ties by TrialGPT's linear score gives NDCG@10 0.6785 [0.5588, 0.7873] and AUROC eligible vs excluded 0.7495 [0.7159, 0.7790] on 20 TREC 2021 patients. Our original score, which gives every ruled-out trial the same value, gives 0.6698 and 0.6947. The AUROC difference (+0.055, paired 95% interval [0.022, 0.083]) comes from ordering the trials our judge rules out; the NDCG@10 difference is not distinguishable from zero with 20 patients. On these patients the tie-broken score ranks exactly as TrialGPT's linear score, so it is not an improvement over that baseline.

Reasons: the change keeps the system's semantics (a ruled-out trial never ranks above a candidate), it removes a tie group that holds on average 74% of a patient's trials, and it was chosen by a rule fixed in advance. Caveats: it adds nothing over the linear score here; the split check did not pick it on both halves; and its NDCG@10/P@10 edge over ours comes from the 1e-9 in the linear score, not from a design choice. 20 patients cannot support finer distinctions than "ordering the ruled-out block helps AUROC by about 0.04 to 0.07".
