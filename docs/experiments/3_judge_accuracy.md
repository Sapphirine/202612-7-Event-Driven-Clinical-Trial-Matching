# Experiment 3: how accurate is the LLM judge?

## Question

Criteria that cannot be written as rules are answered by an LLM: does the criterion's text hold for this patient (met, not met, unknown)? How often is that answer right, which errors does it make, and how well do the answers rank trials for a patient?

## Setup

| | Criterion level | Trial ranking |
|---|---|---|
| Data | TrialGPT expert annotations: 1,015 criteria, 53 patients (SIGIR 2016 case texts), 103 trials | TREC 2021 Clinical Trials: 20 of the 75 topics drawn at random (seed 6893), 3,958 (patient, trial) pairs from TrialGPT's candidate sets, 2021 trial texts |
| Labels | expert labels mapped to met / not met / unknown; 1,005 usable | trial-level labels 0 / 1 / 2 (not relevant, excluded, eligible) |
| Split | by patient: 460 criteria for choosing prompts and settings, 545 held out and run once | none |
| Judges | local Qwen3 8B (4-bit); Claude Sonnet 5.5; Claude Haiku 5.5 with and without thinking | Haiku 5.5 with thinking (effort low), Batch API, one request per criterion |
| Cost | about US$2.6 for all criterion-level runs (judging ledger after them) | US$3.63, 51,004 paid requests |

The bar for Haiku to replace Sonnet as the main judge was fixed before any result: accuracy of at least 81% and wrong rule-outs of at most 3% on the held-out set. A wrong rule-out is an answer that makes the patient fail the criterion when the expert does not; it is the costly error, because the cascade then stops asking the pair's other criteria.

## Result

**Haiku with thinking meets the bar only narrowly (81.8%, wrong rule-outs 2.75%), and its interval reaches below it. In ranking, our trial score is no better than TrialGPT-style linear scoring of the same answers, and is worse on AUROC because it ties all ruled-out trials.**

Held-out set, 545 criteria:

| Judge | Accuracy (95% interval) | Wrong rule-out | Wrongly met | Says unknown |
|---|---|---|---|---|
| Local Qwen3 8B | 72.1% | 9.4% | 16.7% | 10.5% |
| Haiku 5.5, thinking off | 78.0% (74.3-81.3) | 3.1% | 5.5% | 36.5% |
| Haiku 5.5, thinking on | 81.8% (78.4-84.9) | 2.75% (1.7-4.5) | 7.5% | 29.4% |
| Sonnet 5.5 | 84.2% | 1.7% | 7.3% | 28.6% |
| Haiku with thinking, rule-out answers re-checked by Sonnet | 83.7% | 0.9% | | |

- Haiku with thinking against Sonnet on the same criteria: 24 right only for Haiku, 37 only for Sonnet (exact McNemar p = 0.12). No significant difference is visible, which does not make them equal; the point estimate is 2.4 points lower. Haiku costs about 1/11 of Sonnet per request.
- Escalating local answers to the cloud by the local model's confidence does not work: its most common error is saying "not met" where the answer is "unknown", with confidence near 1. Re-checking only the answers that would rule the patient out does work.
- This is why the system lets Haiku answer the bulk and keeps Sonnet for a small share.

TREC 2021 ranking, 20 topics (95% intervals by resampling topics):

| Metric | Our score | Linear score, same answers | Random order |
|---|---|---|---|
| NDCG@10 | 0.6698 [0.5604, 0.7658] | 0.6785 [0.5588, 0.7873] | 0.3897 |
| P@10 (TrialGPT's definition) | 0.6759 [0.5671, 0.7681] | 0.6840 [0.5734, 0.7788] | 0.3897 |
| AUROC eligible vs excluded | 0.6947 [0.6666, 0.7206] | 0.7495 [0.7159, 0.7790] | 0.5 |

- Paired over topics, the linear score is ahead on AUROC eligible vs excluded by +0.0548 [0.0224, 0.0827] (better on 18 of 20 topics, permutation p = 0.0017). NDCG@10 and P@10 differences cannot be told from zero with 20 topics.
- The whole AUROC gap comes from ties: our score gives every ruled-out trial the same value, and that block holds on average 74% of a topic's trials. A tie-breaking variant (our score first, then the linear score), chosen by a rule fixed in advance, ranks exactly like the linear score on these topics, so it gains nothing over that baseline.
- 64 answers could not be parsed (0.13%) and were not re-asked, so 69 pairs are left out and 3,889 scored; filling them in any of five ways moves a headline number by at most 0.005.

## What it does not show

- The criterion-level test set is small (545 criteria), so intervals are about 3 to 4 points wide either side.
- TrialGPT's published 87.3% uses its own six-class labels and is not comparable with our three-class mapping. There is no comparison with TrialGPT's published ranking numbers either: candidate sets, models and criterion splitting differ, the paper reports no separate TREC 2021 figure, and we do not run its second, model-based aggregation step.
- Only 20 of 75 topics, so the ranking intervals are wide. TREC labels are per trial, so the correctness of individual answers cannot be checked there.
- The synthetic patients have no labels, so accuracy on them is not measured; the bulk judging runs on them measure workload and outcomes only (see [validation](../validation.md)).

## Reproduce

```powershell
# criterion level (TrialGPT annotations): prepare, then each judge; --max-usd caps the judging ledger
.venv\Scripts\python scripts/judge_trialgpt.py prepare
.venv\Scripts\python scripts/judge_trialgpt.py --prompt-version judge-v2 local --concurrency 4
.venv\Scripts\python scripts/judge_trialgpt.py --prompt-version judge-v2 cloud --max-usd 8 --mode batch
.venv\Scripts\python scripts/judge_trialgpt.py --prompt-version judge-v2 cloud --model claude-haiku-5-5 --thinking adaptive --effort low --max-tokens 2000 --split test --max-usd 2.9
.venv\Scripts\python scripts/judge_trialgpt.py --prompt-version judge-v2 analyze
.venv\Scripts\python scripts/judge_haiku.py think
# TREC 2021 ranking: check (free), paid run, scoring and paired comparison (free)
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\trec_rank.py check
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe -u scripts\trec_rank.py run --option topics:20:6893 --max-usd 28.4357 --i-accept-spend
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\trec_rank.py score --option topics:20:6893
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\trec_scoring_analysis.py --option topics:20:6893
```

Paid runs need `ANTHROPIC_API_KEY` in `.env` and stop at the given spending cap.
