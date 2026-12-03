# Experiments

Six experiments, each in its own note with the question, the setup, the result, what it does not show and the commands to reproduce it. Checks that are not experiments (stream against offline replay, rule conversion, cost) are in [validation.md](../validation.md).

| # | Question | Headline | Note |
|---|---|---|---|
| 1 | How much work does re-checking only the affected criteria save? | 1.7% of the criterion evaluations of the per-batch baseline; LLM requests the same within 0.4%, so the saving is in rule work, not in model calls | [1_savings.md](1_savings.md) |
| 2 | Does the incremental engine ever differ from a full recomputation? | 0 differences in 35.7M criterion results on a 5% patient sample; 304,299 wrong results with timers off | [2_consistency.md](2_consistency.md) |
| 3 | How accurate is the LLM judge? | Haiku 81.8%, meeting the 81% bar only narrowly (Sonnet 84.2%); in ranking our score is no better than linear scoring (NDCG@10 0.67 against 0.68) | [3_judge_accuracy.md](3_judge_accuracy.md) |
| 4 | What share of registry criteria can become rules? | about 26% (range 25-32%), against our converter's own labels; the first independent check failed its gate, the second passed narrowly; the decline by year is not confirmed | [4_convertible_share.md](4_convertible_share.md) |
| 5 | How many events per second does the stream sustain? | 1,000 events/s with all patients (median latency 83 s); 1,400 is the first rate that fails; with twice the patients 500 sustained, 800 not | [5_throughput.md](5_throughput.md) |
| 6 | Whom do trials exclude, and has that changed? | upper age limits rose from 39% to about 54-55% of adult trials; 45% exclude pregnant or breastfeeding women; descriptive only | [6_exclusions.md](6_exclusions.md) |

All six ran on one laptop. Experiments 1, 2, 5 and 6 call no model. Experiments 3 and 4 used paid model calls; their cost is in each note and in the cost table of [validation.md](../validation.md#cost).
