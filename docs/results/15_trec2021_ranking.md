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
- The NDCG@10 and P@10 intervals of the two scores overlap heavily; on AUROC (eligible vs excluded, vs the rest) the linear score is higher by about 0.06–0.07, and the intervals barely overlap. No paired test was done.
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

## 5. Not checked

- Whether the verdicts themselves are correct: TREC only gives trial-level labels, with no per-criterion ground truth.
- The 64 unparseable answers were not asked again; the corresponding 69 pairs are not in the scoring, which may bias the results slightly, in an unknown direction.
- No paired significance test was done on the difference between the two scores; there are only per-patient bootstrap intervals.
- Only 20 patients (drawn at random from 75), so the intervals are wide; it was not run on all 75 patients.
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
```

Files (`data/processed/judge/trec2021/`):
- `run_topics20.log` (run log), `run_topics20_mem.jsonl` (memory and GPU memory samples);
- `answers_topics_20_6893.jsonl` (answers for 54,891 requests), `score_topics_20_6893.json` (metrics), `dry_run.json` (dry run);
- batch files in `data/processed/judge/batches/trec2021/` (6 of them).
