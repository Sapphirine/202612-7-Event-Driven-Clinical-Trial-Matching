# Experiment 4: what share of registry criteria can become rules?

## Question

Our converter turns a criterion into an executable rule when the records can decide it. Across the whole registry, what share of criteria would it convert, and does that share differ by year or disease area?

## Setup

| | |
|---|---|
| Registry | all 7,464,625 criterion rows of 613,368 trials (5,098,129 distinct texts) |
| Training labels | our converter's six-way output: the five chronic diseases (27,331 rows) and a cancer sample (2,812 rows), 30,143 rows in total |
| Classifier | TF-IDF (word 1-2-grams, character 3-5-grams) with multinomial logistic regression; five folds grouped by trial |
| Correction | shares corrected with the classifier's confusion matrix; 95% intervals from a bootstrap over validation trials |
| Independent check | Haiku 5.5 with a short labelling prompt: two agreement checks of 400 converter-labelled texts each, gate 0.85 fixed in advance; then 8,200 random registry rows |
| Hardware | one laptop, host Python under a 6 GB memory cap; the classifier run calls no model |
| Cost | US$0.21 for all labelling |

## Result

**About 26% of registry criteria would become rules, with a plausible range of 25-32%, measured against our converter's own labels. The first independent check failed its gate; a revised one passed narrowly and agreed with the estimate without narrowing it. The slow decline by year could not be confirmed.**

| Estimate | Rule share (95% interval) |
|---|---|
| Classifier, all rows | 25.7% (25.1-26.4%); full rules 18.2% |
| Classifier, interventional trials | 25.5% (24.9-26.2%) |
| Classifier, distinct texts | 19.9% (19.2-20.5%) |
| Domain-shift check: five-disease model corrected with its error on cancer | 29.4% (26.9-31.7%) |
| 8,200 labelled registry rows, mapped onto the converter's scale | 25.8% (20.8-31.2%) |

![Estimated rule share by year of first posting and by condition group](../figures/exp4_registry_rule_share.png)

*All 7,464,625 criterion rows classified by the final model; shares corrected for the classifier's confusion matrix, 95% intervals from 1,000 cluster-bootstrap resamples of validation trials. Open squares: the five-disease model corrected with its error on the cancer sample. The intervals do not include the uncertainty of the converter itself or the shift between the training diseases and the rest of the registry.*

- The classifier separates rule from non-rule well on unseen texts of the training diseases (AUROC 0.943, calibration error 0.007) and less well on cancer, which it was not trained on (AUROC 0.906; mean predicted rule probability 23.9% against 19.7% labelled). The two classifier estimates differ by 3.7 points, which is why we read the range as 25-32%.
- By year of first posting the classifier's share falls slowly, from 28.0% (2005) to 24.2% (2026); by condition group it ranges from 37.7% (nutritional and metabolic diseases) to 20.6% (neoplasms).
- Check 1 agreed with the converter on rule versus not for 77.3% of 400 texts (95% 72.9-81.1%), below the gate, so the registry was not labelled with that prompt. Reading 60 of the 91 disagreements ourselves, we found 47 labeller errors and 6 converter errors. Correcting for converter errors of that kind would move 25.7% to about 28% (roughly 26-32%); that is an estimate under assumptions, not a measurement.
- Check 2, with a revised prompt on 400 different texts, agreed for 85.25% (341 of 400, 340 needed; 95% 81.4-88.4%). The labeller then calls fewer rules than the converter (29.5% against 33.25%).
- On the 8,200 random registry rows the labeller calls 24.8% rules (95% 23.8-25.7%). Mapped onto the converter's scale with check 2's rates this is 25.8%. The interval is about 5 points either side and comes almost entirely from the 400 check texts, so a larger registry sample would not narrow it.
- By five year groups the labelled shares lie between 23.5% and 25.7%, each about 2.5 points either side. That neither confirms nor contradicts the classifier's decline.

![Classifier reliability and per-class recall](../figures/exp4_classifier_validation.png)

*Left: reliability of the predicted probability of "rule" on held-out rows whose text was not in the training fold; folds by trial. Right: recall per class, pooled cross-validation and the five-disease model applied to the cancer sample. Labels are our converter's output, not ground truth.*

## What it does not show

- Every number means "what our converter, with our data catalogue, would turn into a rule". The labels are not ground truth, and the classifier's interval leaves out converter error and the shift from five chronic diseases to the whole registry.
- The labelling checks assume that the agreement rates measured on 400 training-disease texts carry over to registry texts and to every year group. Check 2's disagreements were not read one by one. Our reading of check 1's disagreements is not an expert review.
- The planned validation with 30,000 model-labelled criteria was not run in that form; the 8,200-row subsample replaced it.
- Year and condition trends are descriptive and partly reflect how close each area is to the training diseases.

## Reproduce

```powershell
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_translatable.py train
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_translatable.py apply
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 4 -- .venv\Scripts\python.exe scripts\exp4_translatable.py charts
# labelling checks and the registry subsample (paid; --max-usd caps the judging ledger)
.venv\Scripts\python.exe scripts\exp4_label_sample.py sample-check2
.venv\Scripts\python.exe scripts\exp4_label_sample.py run --set check2 --prompt-version v2 --max-usd 28.068436
.venv\Scripts\python.exe scripts\exp4_label_sample.py check-report --set check2 --prompt-version v2
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_label_sample.py sample-registry-sub --rows 8200
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_label_sample.py plan --prompt-version v2
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_label_sample.py run --set registry_sub --prompt-version v2 --max-usd 28.068436 --batch-requests 1000
.venv\Scripts\python.exe scripts\run_capped.py --max-gb 6 -- .venv\Scripts\python.exe scripts\exp4_label_sample.py analyze --set registry_sub --prompt-version v2
```

The analysis of the registry subsample was fixed in a plan file before the first registry batch was sent. Outputs are under `data/processed/stats/exp4/`.
