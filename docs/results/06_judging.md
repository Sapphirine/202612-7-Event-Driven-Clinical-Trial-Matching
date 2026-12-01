# LLM judging service for text criteria (result 06)

Written 2026-11-24 (revised the same day: the fact view now uses the core's `ctm.match.facts`; added an adapter for the streaming bridge, Section 7; corrected the statement about "ask only the latest one"). On 2026-11-25 Section 11 (Haiku 5.5) and the service configuration in the cache key were added.
Code: `src/ctm/judge/`; jobs `jobs/09_judge.py` (answer from a file), `jobs/10_judge_requests.py` (regenerate R4's judging requests);
scripts `scripts/judge_trialgpt.py`, `scripts/judge_structured.py`, `scripts/judge_bench_local.py`; tests `tests/judge/`.
All numbers come from files under `data/processed/judge/` (each section gives its source).

## 1. Conclusions first

| Question | Result |
|---|---|
| TrialGPT expert labels (test set, 545 items) | Local qwen3 **72.1%**; cloud Sonnet 5.5 **84.2%**; tiered (rules chosen on the dev set) **77.8%–78.4%**, escalating 21%–29% to the cloud |
| The two errors that matter most (test set, share of all items) | Wrongly ruling the patient out: local 9.4%, cloud **1.7%**, tiered 6.1%–7.2%; wrongly saying the criterion is met: local 16.7%, cloud **7.3%**, tiered 10.8%–13.8% |
| Send only the local answers that "would rule the patient out" to the cloud for recheck | Only 11% escalated, wrong rule-outs **1.3%** (lower than cloud only), accuracy 78.7%; the cost is that "wrongly met" stays at 16.7% |
| Structured records (200 real R4 requests) | The two tiers agree 60%. We looked at 24 disagreements: cloud right in 21, local right in 1, 2 unclear. The local model often invents values and dates |
| Cost per judgment | Cloud batch **US$0.0007** (text record, about 1,060 input tokens) / **US$0.0014** (structured record, about 1,640 tokens); local 0 |
| Local speed (RTX 5070 Ti) | Default settings **1.16 per second** (concurrency does not help); with `OLLAMA_NUM_PARALLEL=4` **2.0–2.4 per second**; 8 is not faster |
| How many of the 3,726,197 requests are really different | By (criterion, facts_hash) **3,616,451 (97%)**; without patient identity 2,974,697 (80%); "only the latest one per (patient, criterion)" **317,601 (8.5%)** |
| Requests with no relevant record at all | 109,910 (2.9%), 164 criteria. In this case the cloud **always** answers: exclusion criterion "not met", inclusion criterion "unknown". So the answer can be given without calling a model |
| Answering all 3.73M | Local about 18 days (2.4 per second); cloud batch about US$5,100 (US$0.0014 each). **This is ten years of workload in a real deployment**: when running live, each request is answered before the next one arrives, and nothing can be "skipped"; spread over ten years it is about 1,000 per day, a few minutes of work for one GPU |
| Answering only the latest 318,000 in experiments | Local about 37 hours, cloud batch about US$430. **Applies only to compressed replay and final-state-only experiments**: ten years compressed into tens of minutes, so old requests of the same (patient, criterion) are superseded by new ones before they are answered. This is a way to make the experiments affordable, not a saving of the method itself |
| Escalation rate of the tiered setup on structured records | 31% (394 real requests, rechecking only answers that would rule out); the cloud changed 49% of them |
| Spent this time | **US$2.40** (cap 8), all recorded in `data/processed/judge/spend_ledger.jsonl` |
| Haiku 5.5 (2026-11-25, Section 11) | Thinking off: test set 78.0%, wrong rule-outs 3.1%, **did not meet** the pre-set "about as good as Sonnet" bar (≥ 81.0% and ≤ 3.0%). Thinking on (adaptive, effort low, chosen on the dev set): 81.8%, 2.75%, **just meets it**, with wide intervals; price about 1/11 of Sonnet. Haiku with thinking on answers everything, and answers that would rule out go to Sonnet for recheck: 83.7%, wrong rule-outs 0.9%, US$0.10 per thousand. The two rounds together cost US$0.18 new |

**Recommendations:**
- **The method itself (live deployment)**: when there is no relevant record, give the answer by rule directly; the local model answers everything, and **only answers that would rule the patient out go to the cloud for recheck**; cache answers by (criterion text, facts_hash, prompt version). Ten years of workload is all 3.73M (about 1,000 per day): a local GPU keeps up easily; cloud recheck at the 31% rate seen on structured records is about 1.16 million, about US$1,600 at batch price (over ten years), about double with regular calls.
- **Experiments (compressed replay / final state only)**: to be affordable, ask only the latest one per (patient, criterion). The superseded old requests would all need answers in a live deployment (an answer stays valid until the next request); in compressed replay they are superseded before they are answered, and answering them would be useless, so they can be skipped. 318,000 is 1.5–2 days on one GPU, plus about 100,000 cloud rechecks × US$0.0014 ≈ **US$140**; if the budget is not enough, recheck only part (for example "not met" on inclusion criteria), or do it only for the patients used in experiment 3. The report must state that this is a saving of the experiments, and must not say that the method saves 91% over answering every request.
- **Demo (compressed replay + online judging)**: the same rules plus a priority queue: (patient, trial) pairs only one or two items away from "eligible" are asked first; one GPU does about 8,600 per hour, enough for the few hundred patients watched in a demo; the cloud does only rule-out rechecks (regular calls, about US$0.003 each), with an hourly cap. How to wire it is in the adapter in Section 7.
- **Do not draw conclusions from the local model alone.** Neither its confidence nor its logprob catches its most common error (saying "not met" when it should say "unknown").

## 2. What was done

### 1. Requests and answers (contract)

Request: `request_id, patient_id, trial_id, criterion_id, criterion_text, criterion_kind (inclusion|exclusion), ts, facts_hash, facts`.
Answer: `request_id, patient_id, trial_id, criterion_id, facts_hash, verdict (met|not_met|unknown), confidence, tier (local|cloud|cache|rule), model, evidence, prompt_version, latency_ms, cost_usd, answered_at` (plus `extra`: local answer, escalation reason, tokens).

- `verdict` says "whether the criterion text holds for this patient"; it is not flipped for inclusion/exclusion, same as the rules; the engine handles that at the trial level.
- `facts` is the **fact view**: all record facts covered by this criterion's `text_depends_on` (time spans of diagnoses and medications, every lab result, times of procedures and visits, death), plus age, sex, race and ethnicity at request time (for the prompt).
- The fact view and `facts_hash` now both come from the core's `ctm.match.facts` (`FactHasher`, `facts_hash`, `select_keys`, `fact_view`, and `criterion_facts`, which gives (view, hash) in one call); the stream writes `judge_requests` / `judge_tasks` with the same code. `ctm.judge.facts` no longer has its own copy; it only re-exports these names, and adds only the service's own `is_uninformative` (for the shortcut) and `render_view` (written into the prompt). Tests check that these names in `ctm.judge.facts` **are** the core objects, and check, over many ways of writing dependencies, that when one event is added: the view changes ⇔ the hash changes.
- Two things to know: `facts_hash` **does not include age, sex or request time** (`demo:*` has no facts); and it **includes event IDs**, and event IDs contain the patient ID, so the hash is per patient (see Section 6).

### 2. Service

`ctm.judge.service.JudgeService`: cache → (optional) shortcut when there is no relevant record → local model → escalate to the cloud by rule.

| Component | How |
|---|---|
| Prompt | `judge-v2` (`ctm/judge/prompt.py`): one criterion, one patient (the fact view rendered as text, or a passage of the original record). When information is missing, follow screening practice: an **exclusion criterion** with no sign counts as "not met", an **inclusion criterion** with no evidence counts as "unknown". `judge-v1` (no inclusion/exclusion distinction) is kept for comparison; on the dev set both tiers were worse with it |
| Local | Ollama `qwen3-8b-ctm`, native `/api/chat`, output constrained with a JSON schema, thinking off, temperature 0, token logprobs requested |
| Cloud | Sonnet 5.5, thinking off with `between_tools`, system prompt cached; regular calls or Batch API; every call first passes the spending cap and is recorded in `data/processed/judge/spend_ledger.jsonl` |
| Escalation signal | Candidates: self-reported confidence, "probability of the chosen verdict" from logprobs, agreement rate of 3 samples of the same question at temperature 0.7. On the dev set logprob was best; sampling agreement was not better and needs 3 times the compute, so it is not used |
| Escalation rule | `EscalationPolicy(signal, threshold, escalate_verdicts)`; `escalate_verdicts` can contain `rule_out`: answers that would rule the patient out (exclusion criterion "met", inclusion criterion "not met") are always escalated |
| Cache | SQLite, key = (hash of criterion text, facts_hash, prompt version, **service configuration**); service configuration = local model, cloud model, escalation rule, shortcut (added 2026-11-25, see Section 11); duplicate questions in the same batch are asked only once |
| Shortcut | No record at all in the fact view: exclusion criterion gets "not met", inclusion criterion gets "unknown", no model call (`tier = rule`) |
| Order | `ctm.judge.policy`: keep only the latest request per (patient, criterion); (patient, trial) pairs closest to a decision are asked first (smaller `blocking` first; if absent, use the number of requests of this pair in the queue instead) |

## 3. Accuracy on TrialGPT expert labels

Source: `data/processed/judge/trialgpt/report_judge-v2.json` (v1 in `report.json`).

### 1. Data and label conversion

1,015 items (53 patients, 103 trials); each patient is a text record. Expert labels are converted to "whether the criterion text holds":

| Criterion type | Expert label | Converted to |
|---|---|---|
| Inclusion | included / not included / not enough information | met / not_met / unknown |
| Inclusion | not applicable (9 items) | Removed (the criterion does not apply to this patient; it cannot be said to hold or not) |
| Exclusion | excluded / not excluded / not enough information | met / not_met / unknown |
| Exclusion | not applicable (46 items) | not_met (exclusion criterion does not apply = patient is not excluded) |

In addition, 1 item had empty criterion text and was removed. 1,005 items remain: met 160, not_met 552, unknown 293.
Random split by patient: dev set 21 patients, 460 items; test set 32 patients, 545 items (seed 6893). The prompt version and escalation rules were chosen on the dev set only.

### 2. Results (test set, 545 items)

| | Accuracy | Wrong rule-out | Wrongly met | met precision/recall | not_met precision/recall | unknown precision/recall | Escalated |
|---|---|---|---|---|---|---|---|
| Local qwen3 | 72.1% | 9.4% | 16.7% | 0.64 / 0.80 | 0.73 / 0.95 | 0.83 / 0.28 | — |
| Cloud Sonnet 5.5 | **84.2%** | **1.7%** | **7.3%** | 0.92 / 0.82 | 0.86 / 0.92 | 0.76 / 0.72 | 100% |
| Tiered, selection method one | 77.8% | 7.2% | 10.8% | | | | 28.6% |
| Tiered, selection method two | 78.4% | 6.1% | 13.8% | | | | 20.7% |
| Recheck only "would rule out" answers | 78.7% | **1.3%** | 16.7% | | | | 11.4% |
| logprob ≥ 0.99 and recheck "would rule out" | 82.0% | 1.5% | 13.8% | | | | 27.2% |
| Reference: TrialGPT's own GPT-4 answers (included in the dataset) | 92.3% | 1.7% | 3.1% | | | | |

- **Wrong rule-out** = the answer makes the patient fail on this criterion (inclusion "not met" or exclusion "met"), while the expert does not think so. This is the most expensive error: because of it, the engine's cascade stops asking the pair's other criteria.
- **Wrongly met** = the answer says this criterion passes (inclusion "met" or exclusion "not met"), while the expert does not think so.
- Selection method one (set in advance): the rule with the fewest escalations whose dev-set accuracy is within 1 percentage point of cloud only → "logprob ≥ 0.85, and local met answers are always escalated". Dev set 80.9%, dropping to 77.8% on the test set.
- Selection method two (added after the first results came out, looking only at the dev set): additionally require wrong rule-outs to be no more than 0.5 points above the cloud → "logprob ≥ 0.99".
- The last two rows were not chosen by dev-set rules; they are listed because they show the real situation of tiering: **the local model's most common error is saying "not met" for "unknown" (70 of 127 unknowns on the dev set), and its logprob on these errors is also close to 1**, so no confidence threshold can catch them. The confidence-independent rule "would it rule the patient out" turns out to be the most useful.
- Prompt: `judge-v1` → `judge-v2`, on the dev set local 71.5% → 75.7%, cloud 78.9% → 81.7%. The main difference is "an exclusion criterion with no sign counts as not met", which is exactly the experts' labeling practice (many of the 484 "not excluded" exclusion items are just not mentioned in the record).
- About the TrialGPT paper: its GitHub README states per-criterion accuracy of 87.3% and inter-expert agreement of 88.7%–90.0%. Those use the paper's own six-class labels and calculation, which differ from the three-class conversion here, so they cannot be compared directly. The last row of the table above is the GPT-4 answers in the same data, converted the same way; the experts labeled after seeing the GPT-4 answers (the data has `explanation_correctness`), so this row is biased upward and is only for reference.

### 3. Cost and time (TrialGPT)

- Cloud batch, 1,005 items, US$0.71 (`judge-v2` also US$0.71), **US$0.0007 per item**; on average 1,064 input tokens, 74 output tokens.
- Local average 707 input tokens, 38 output tokens; while this set was measured, other tasks were running on the machine at the same time; median latency per item 2.7 seconds, not representative of the speed with an idle GPU (see Section 5).

## 4. Check on structured records (real R4 requests)

Source: `data/processed/judge/structured/report_judge-v2.json`, `review_judge-v2.md`, `empty_views_judge-v2.json`.

From all 3,726,197 requests, 394 were randomly kept (with fact views, `jobs/10_judge_requests.py`), one per (criterion, facts_hash); a random 200 were asked to both tiers.

| | Local | Cloud |
|---|---|---|
| met | 65 | 63 |
| not_met | 130 | 75 |
| unknown | 5 | 62 |

- Agreement 120 / 200 (60%). The most common disagreement is "local not_met, cloud unknown", 42 times, the same as seen on TrialGPT: the local model is too quick to say "not met".
- We looked at 39 items (24 disagreements, 15 agreements, fixed random draw):
  - The 24 disagreements: **cloud right in 21**, local right in 1 ("diagnosed endocrine disease"; the cloud counted prediabetes), 2 where both readings are defensible.
  - Many local errors are **inventions**: "all eGFR > 75" was stated as "twice below 60"; a visit in 2020-11 was stated as "emergency visit within 6 months"; seeing eGFR 61.8, it said "not between 20–70".
  - The cloud is cautious: if what is required is not recorded, it says "unknown"; for example, when FEV1 / FVC is present but FEV1 is not, it refuses to say met. This follows the convention for inclusion criteria.
  - The conclusions of the 15 agreements are all correct (in 1 of them the local reasoning is wrong: it said pharyngitis from 4 weeks ago was 5 days ago).
- Average input tokens: local 1,203, cloud 1,636 (the two tokenize differently). Cloud batch **US$0.0014** per item.

**How the models answer when there is no relevant record**: each of the 164 criteria that had an "empty view" was asked once (no record at all in the view):

| | Criteria | Weighted requests | Cloud | Local |
|---|---|---|---|---|
| Exclusion | 137 | 93,157 | All 137 not_met | All 137 not_met |
| Inclusion | 27 | 16,753 | All 27 unknown | 15 not_met, 12 unknown |

So "no relevant record → not_met for exclusion, unknown for inclusion" agrees fully with the cloud, and no model call is needed (Section 6).

## 5. Local speed

Source: `data/processed/judge/bench/local_throughput.jsonl`. RTX 5070 Ti laptop version (12 GB), qwen3 8B q4_K_M, real R4 requests (average 975 input tokens, 44 output tokens), logprobs on.

| Ollama setting | Client concurrency | Per second | Output tokens per second | Per-item latency p50 / p95 |
|---|---|---|---|---|
| Default (automatically chose 1 parallel slot) | 1 | 1.16 | 51 | 0.84 / 1.2 seconds |
| Default | 4 / 8 | 1.12 / 1.17 | 49 / 51 | 3.5 / 6.7 seconds (queueing) |
| Default, no logprobs | 1 | 1.18 | 51 | 0.84 seconds |
| `OLLAMA_NUM_PARALLEL=4` (VRAM 10.9 GB) | 4 | 2.00 | 88 | 1.7 / 3.3 seconds |
| `OLLAMA_NUM_PARALLEL=4` | 8 | **2.36** | 103 | 3.1 / 4.3 seconds |
| `OLLAMA_NUM_PARALLEL=8`, 4K context per slot | 8 / 16 | 2.09 / 2.09 | 90 | 3.1 / 8.7 seconds |

- Default Ollama opens only 1 slot, and client concurrency makes no difference. To be twice as fast, Ollama must be started with `OLLAMA_NUM_PARALLEL=4` (one was started temporarily on another port and shut down after the test; system settings were not changed).
- logprobs cost almost no time.
- Projection: 3,726,197 ÷ 2.36 per second ≈ **18.3 days** (37 days with default settings). This is the time to answer all ten years at once; in a live deployment the same volume is spread over ten years. Asking only the latest 317,601 in experiments ≈ **37 hours**.

## 6. How many are really different (R4, all patients)

Source: `data/processed/judge/r4/counts.json`, `per_criterion.csv`. `jobs/10_judge_requests.py` uses the same code as the stream (`initial_blob`, then one `burst` per patient per second, finally advancing to the end of the window) to replay the 22,901 patients once; the request count is the same as the stream (full run **3,726,197**; 1,000-patient sample **158,909**, matching acceptance), and the fact view is computed for each request along the way. 12 processes, 392 seconds.

| How "different" is counted | Count | Share |
|---|---|---|
| All requests | 3,726,197 | 100% |
| (criterion, facts_hash) | 3,616,451 | 97.1% |
| (criterion text, facts_hash) — the cache key | 3,615,517 | 97.0% |
| (criterion text, fact content), without event IDs (not per patient) | 2,974,697 | 79.8% |
| The question the model actually sees: facts by days before today, plus age and sex | 3,567,314 | 95.7% |
| (patient, criterion), i.e. "only the latest one" | **317,601** | **8.5%** |
| (patient, trial) | 99,824 | |
| Fact view is empty | 109,910 | 2.9% |

- **`facts_hash` depends on patient identity**: its representation of facts contains event IDs, and event IDs are computed from the patient ID. Of 3,289,788 distinct hash values only 144 appear for more than one patient (these should be the empty views: with no facts the hash depends only on how the dependencies are written; not checked one by one). So the same criterion sentence with the same record content becomes a different cache key for a different patient. Computing by content (without event IDs) could save 17% more, but that requires changing the core's hash, which was not changed this time.
- Even by content, only 20% is saved: the engine already sends a request only when the facts it depends on change, so almost every request has new facts. **In compressed replay the real bulk is "outdated"**: the same (patient, criterion) is asked 11.7 times on average, and earlier answers are all superseded by later ones. In a live deployment these 11.7 times are spread over years; each is answered before the next and is valid during that time, so all must be answered; only compressed replay and final-state experiments can skip them.
- Requests are very concentrated: the top 10 criteria account for 33%, the top 100 for 89%. The top one ("cellulitis, heart failure ... that the emergency team considers to need hospitalization") depends on 250 keys and was asked 339,087 times.

**The "no relevant record → give the answer directly" shortcut**: saves 109,910 (2.9%). According to Section 4, the model itself answers this way too (exclusion not_met, inclusion unknown). Where it can go wrong:
1. The dependency list misses a relevant concept (the catalog codes chosen during translation are incomplete); the model also sees an empty view, so the model will also be wrong; the shortcut is no worse than the model, but both are wrong.
2. Some inclusion criteria can actually be decided for people with no records (for example "no history of heart disease"); the shortcut's "unknown" is conservative.
3. It depends on the conventions of `judge-v2`; a prompt change requires re-validation.

## 7. How to serve during the demo

During the demo the engine sends about 1,000 requests per simulated day (3.73M / 3,652 days); replaying at "10 seconds per month" that is about 3,000 per second, which one GPU cannot possibly keep up with.

This "about 3,000 per second" and the "about 1,200 new tasks per second" measured in `07_async_judging.md` count different things and do not contradict each other:
- **3,000 per second** is **all requests** sent by the engine, computed by spreading the 3.73M of the synchronous replay (R4, no answers) over time; without answers, the same question is sent again each time the facts change;
- **1,200 per second** is the new **tasks** in `judge_tasks` in the async run (answers from a stub): the same (criterion, facts_hash) counts as one task, and those already superseded by newer requests are not counted.

Both are three orders of magnitude above one GPU's 1–2 per second; the conclusion is the same. Approach (`jobs/09_judge.py --latest-only --priority --shortcut-no-facts`, or the streaming bridge + the adapter below):

1. **Ask only the latest**: when a new request arrives for the same (patient, criterion), the old one is dropped directly (318,000 / 3.726 million). This is needed, and allowed, only for compressed replay (see Section 1).
2. **Empty views take the shortcut**, and cache hits are returned directly.
3. **Priority**: (patient, trial) pairs with smaller `blocking` are asked first (those only one or two items away from "eligible"), and within a pair, fewer requests first; without `pair_status`, the number of requests of this pair in the queue is used instead.
4. The local model answers everything; **only answers that would rule the patient out go to the cloud for recheck** (about 10%), regular calls, back within seconds.

One GPU (2.4 per second) does about 8,600 per hour. If the demo watches a few hundred patients with a few dozen pairs each, the most important ones can be answered within a few minutes of each refresh.
Cloud recheck: on structured records about 31% of local answers would rule the patient out (Section 8); a regular call costs US$0.0028 each, and rechecking all of them is about **US$7.5 per hour**;
with a small budget, recheck only the highest-priority part (US$1 per hour ≈ 350), and show the rest with the local answer first, marked "pending recheck".

### Wiring into the streaming bridge: `ctm.judge.bridge_adapter:judge`

The streaming bridge (`ctm.stream.bridge`, `jobs/11_judge_bridge.py`) accepts `--judge module:function`, with the contract `judge(requests) -> answers`.
The adapter wires the judging service in (it has not been run against the stream, only tested with a fake client, `tests/judge/test_bridge_adapter.py`):

```powershell
.venv\Scripts\python jobs\11_judge_bridge.py --schema stream --judge ctm.judge.bridge_adapter:judge
```

- Each request in turn: cache → shortcut when there is no relevant record (if the task has no stored fact view, "unknown") → local model → **only local answers that would rule the patient out (and those the local model could not answer) go to the cloud for recheck**.
- Within one call, cloud slots go first to the pairs closest to a decision (smaller `pair_to_confirm` from the bridge first).
- The cloud has an hourly cap (rolling hour) and a spending cap (`SpendGuard`, recorded in `data/processed/judge/spend_ledger.jsonl`). A recheck not sent to the cloud keeps the local answer, with the reason in `extra.cloud_skipped`, and is **not cached**, so it will be rechecked the next time it is asked; it can also be set to give "unknown".
- **By default local only, cloud off**, so no money is spent. Configuration via environment variables (or a JSON file pointed to by `CTM_JUDGE_CONFIG`, whose key names are the variable names without `CTM_JUDGE_`, in lowercase):

| Variable | Meaning | Default |
|---|---|---|
| `CTM_JUDGE_CLOUD` | Turn on cloud recheck | `0` |
| `CTM_JUDGE_MAX_USD` | Cap on the spending ledger **total** (USD); required when the cloud is on, otherwise startup fails | None |
| `CTM_JUDGE_CLOUD_PER_HOUR` | Max cloud calls per hour | `200` |
| `CTM_JUDGE_ESCALATE` | `rule_out` (recheck those that would rule out) or `none` | `rule_out` |
| `CTM_JUDGE_ON_CLOUD_SKIP` | Recheck not sent to the cloud: `local` (keep the local answer) or `unknown` | `local` |
| `CTM_JUDGE_LOCAL` / `_LOCAL_MODEL` / `_LOCAL_URL` | Local model (the address must be localhost) | `1` / `qwen3-8b-ctm` / `http://localhost:11434` |
| `CTM_JUDGE_SHORTCUT` | Shortcut when there is no relevant record | `1` |
| `CTM_JUDGE_CACHE` | SQLite cache (`none` = in memory only) | `data/processed/judge/cache.sqlite` |

Turning on cloud recheck (example: ledger total at most US$20, at most 300 per hour):

```powershell
$env:CTM_JUDGE_CLOUD = "1"; $env:CTM_JUDGE_MAX_USD = "20"; $env:CTM_JUDGE_CLOUD_PER_HOUR = "300"
.venv\Scripts\python jobs\11_judge_bridge.py --schema stream --judge ctm.judge.bridge_adapter:judge
```

Note that `CTM_JUDGE_MAX_USD` is the cap on the whole ledger, not the increment for this run: spending already in the ledger counts too.

## 8. Run example

`jobs/09_judge.py` run once on the 394 sampled R4 requests (local answers everything, only those that would rule out are rechecked, empty-view shortcut, priority):

Source: `data/processed/judge/runner_demo/answers.jsonl`, `data/processed/judge/runner_demo.log`. Default Ollama (1 slot), local concurrency 4, cloud regular calls.

| Item | Result |
|---|---|
| Answers | 394: local 261, cloud 120, shortcut 13 (during this run the shortcut still always gave "unknown"; later changed to answer by type) |
| Escalation rate | 120 / 381 = **31%** (11% on text records): on structured records the local model more often says "not met" for inclusion criteria |
| Cloud changed the local verdict | 59 of 120 (49%): 45 "not met" → "unknown", 12 "not met" → "met" |
| Speed | 0.83 per second (1 GPU slot plus waiting for the cloud; with `OLLAMA_NUM_PARALLEL=4` it can reach about 2 per second) |
| Latency p50 / p95 | Local 3.7 / 6.0 seconds (queueing with 4 concurrent); the cloud step 1.7 / 5.7 seconds; escalated in total 5.6 / 10.5 seconds |
| Cost | US$0.34; **US$0.0028** per regular cloud call |
| Cache | 381 answers; duplicate questions in the same batch asked only once; a second run hits the cache for everything |

## 9. What the core and the stream need to do

Already done (the core change that moved the fact view into `src/ctm/match/facts.py`, see the first item, and stream result 07):
- The core exposes `fact_view` / `criterion_facts` (`ctm.match.facts`); the judging service now uses it, and the copy was deleted;
- The stream stores the fact view in `judge_tasks.facts_z`, and the bridge puts it into the request;
- "Only the latest one" is done in the bridge (superseded tasks are marked `superseded` and not judged);
- The bridge puts `pair_status`'s `blocking` / `to_confirm` into the request (`pair_blocking`, `pair_to_confirm`), and the adapter uses them to rank cloud slots;
- Answers are matched back by facts_hash, and a different hash is recorded as outdated.

Not done yet:

| What | Why |
|---|---|
| `facts_hash` without event IDs (computed from fact content) | Now the hash is split by patient, so the same content cannot share the cache; by content could save 17% more |
| Age and sex either go into the hash, or are added separately to the cache key | Now two patients of different ages whose other facts are the same would share one answer (currently this happens only for empty views) |

## 10. How to rerun

```powershell
# Tests (no network, no GPU)
.venv\Scripts\python -m pytest tests/judge

# A. TrialGPT
.venv\Scripts\python scripts/judge_trialgpt.py prepare
.venv\Scripts\python scripts/judge_trialgpt.py --prompt-version judge-v2 local --concurrency 4
.venv\Scripts\python scripts/judge_trialgpt.py --prompt-version judge-v2 cloud --max-usd 8 --mode batch
.venv\Scripts\python scripts/judge_trialgpt.py --prompt-version judge-v2 local --samples 3 --split dev   # sampling agreement
.venv\Scripts\python scripts/judge_trialgpt.py --prompt-version judge-v2 analyze

# D. Regenerate R4 judging requests (about 7 minutes)
.venv\Scripts\python jobs/10_judge_requests.py --patients 0 --workers 12 --parts 96 --sample 400

# B. Structured records
.venv\Scripts\python scripts/judge_structured.py --prompt-version judge-v2 run --n 200 --max-usd 8
.venv\Scripts\python scripts/judge_structured.py --prompt-version judge-v2 report
.venv\Scripts\python scripts/judge_structured.py --prompt-version judge-v2 empty --max-usd 8

# C. Local speed (add --url when another Ollama with OLLAMA_NUM_PARALLEL=4 is started)
.venv\Scripts\python scripts/judge_bench_local.py --n 48 --concurrency 1,4,8

# Answer from a file
.venv\Scripts\python jobs/09_judge.py --requests data/processed/judge/r4/sample_requests.jsonl `
    --out data/processed/judge/runner_demo/answers.jsonl --tiers local,cloud --threshold 0 `
    --escalate-verdicts rule_out --shortcut-no-facts --priority --max-usd 8
```

`--max-usd` is the total cap of `data/processed/judge/spend_ledger.jsonl`.

## 11. Claude Haiku 5.5 as the judge (2026-11-25)

### Conclusions first

- **(The results below are with thinking off; with thinking on it meets the bar, see "Addendum" in this section.) Haiku (thinking off) is worse than Sonnet and does not meet the pre-set "about as good" bar.** The bar (set before seeing results): test-set accuracy ≥ 81.0% **and** wrong rule-outs ≤ 3.0%.
  Haiku: accuracy **78.0%** (95% interval 74.3–81.3%), wrong rule-outs **3.1%** (2.0–4.9%). Neither condition is met, although both miss only slightly.
  With a sample of 545 the interval is about ±3–4 percentage points wide, so "missing slightly" cannot be read as "actually about the same"; but the paired comparison is clear: on the same 545 items, 29 are right only for Haiku and 63 only for Sonnet, exact McNemar p = 0.0005. The dev set points the same way (77.6% vs 81.7%, p = 0.027).
- **Haiku's errors are mainly saying "unknown" more often**: for items the experts labeled "not met", Haiku said "unknown" 56 times (Sonnet 20); unknown rate 36.5% (Sonnet 28.6%). "Wrongly saying met" is actually lower than Sonnet (5.5% vs 7.3%).
- **Much cheaper**: batch US$0.000039 each (text record) / US$0.000072 (structured), about 1/18–1/19 of Sonnet. The fixed prefix (system prompt, 766 tokens) **can be cached** on Haiku.
- **Following the team's plan, "Haiku as the main judge, Sonnet for a small share"**: Haiku answers everything, and only **answers that would rule the patient out** go to Sonnet for recheck (6% escalated): accuracy 80.0%, wrong rule-outs **0.9%** (lower than Sonnet alone at 1.7%), US$0.08 per thousand (Sonnet alone US$0.71). Accuracy is still 4 points below Sonnet, and the gap is in "unknown".
- New spending this time **US$0.056** (judging ledger 2.396 → 2.452).

### Addendum: Haiku with thinking on (same day, done later)

**Conclusions first:**
- **With thinking on (adaptive, effort low), Haiku meets the pre-set bar**: test-set accuracy **81.8%** (95% interval 78.4–84.9%) ≥ 81.0%, wrong rule-outs **2.75%** (1.7–4.5%) ≤ 3.0%. Both just pass the line, and the intervals are wide: the true values could quite possibly be below the line.
- Compared with Sonnet (same 545 items): 24 right only for Haiku, 37 only for Sonnet, McNemar p = 0.12, **no significant difference visible**, but the point estimate is still 2.4 points lower. Better than Haiku with thinking off: 51 right only for it, 30 only for thinking off, p = 0.026.
- "Unknown" drops from 36.5% to **29.4%** (Sonnet 28.6%).
- Price: batch per item (text record) **US$0.000062**, 1.6 times thinking off, about **1/11** of Sonnet.
- The configuration was **chosen on the dev set only** (effort low vs medium), and the test set was run only once.
- Haiku (thinking on) answers everything, and those that would rule out go to Sonnet for recheck: test set **83.7%**, wrong rule-outs **0.9%**, 5.7% escalated, US$0.10 per thousand.
- New spending in this round **US$0.127** (ledger 2.452 → 2.579).

**How it was chosen.** First, 10 regular calls each to estimate the price (dev-set rows, max_tokens 4000), then one batch run each over the 460 dev-set items:

| Dev set, 460 items | Accuracy | Wrong rule-out | Wrongly met | Unknown | Per item (batch) | Average output tokens |
|---|---|---|---|---|---|---|
| Haiku thinking on, effort low | **80.7%** (76.8–84.0) | 3.0% | 9.1% | 23.7% | US$0.000061 | 166 |
| Haiku thinking on, effort medium | 80.4% (76.6–83.8) | 3.9% | 9.6% | 22.0% | US$0.000072 | 212 |
| Haiku thinking off (reference) | 77.6% | 3.7% | 7.6% | 29.1% | US$0.000039 | 81 |
| Sonnet (reference) | 81.7% | 2.8% | 9.6% | 22.2% | US$0.00071 | 74 |

By the pre-set rule (highest dev-set accuracy; on a tie, fewer wrong rule-outs, then cheaper), **effort low** was chosen. The two differ in accuracy by only 1 item, which counts as a tie; low has fewer wrong rule-outs and is cheaper.

**Parameters sent** (only thinking and length changed): `thinking={"type": "adaptive"}`, `output_config={"effort": "low"}`, `max_tokens=2000`, everything else the same as with thinking off (judge-v2 unchanged, system prompt with 5-minute cache, no sampling parameters sent).
max_tokens raised from 300 to 2000: thinking tokens count as output and also count toward max_tokens. The longest output was 748 tokens; for all 1,715 calls with thinking on (dev set 2×460, test set 545, structured 200, regular calls 30 + 20), `stop_reason` was always `end_turn`, **none were truncated**.
(4000 was not used: the spending cap reserves as if "every item fills max_tokens", and at 4000 the reservation for a 460-item batch would exceed the US$2.90 cap.)

**Test set, 545 items (run only once):**

| | Accuracy | Wrong rule-out | Wrongly met | Unknown |
|---|---|---|---|---|
| Haiku thinking on (low) | **81.8%** (78.4–84.9) | **2.75%** (1.7–4.5) | 7.5% (5.6–10.1) | 29.4% |
| Haiku thinking off | 78.0% (74.3–81.3) | 3.1% (2.0–4.9) | 5.5% (3.9–7.8) | 36.5% |
| Sonnet 5.5 | 84.2% (80.9–87.0) | 1.7% (0.9–3.1) | 7.3% (5.4–9.8) | 28.6% |

- Paired, against Sonnet: both right 422, only Haiku right 24, only Sonnet right 37, both wrong 62; p = 0.12.
- Paired, against Haiku with thinking off: both right 395, only thinking on right 51, only thinking off right 30, both wrong 69; p = 0.026.
- **Where the extra "unknown" went** (thinking off → thinking on, among the 545): of those that were "unknown", 52 changed to "not met" (34 right, 18 wrong), 10 changed to "met" (3 right, 7 wrong); in the other direction, 23 that had a verdict became "unknown" (13 right, 10 wrong). That is, the main gain is pulling back from "unknown" the items the experts labeled "not met"; the cost is that "wrongly met" rises from 5.5% to 7.5% (the same as Sonnet).
- Calibration: 55 items with confidence ≥ 0.95 are 98.2% accurate, 228 items at 0.85–0.95 are 94.3%, 117 items at 0.75–0.85 are 79.5%, 119 items at 0.6–0.75 are 58.0%.
- 3 answers could not be parsed and were scored as "unknown" (plus 1 more on the dev set). We looked at the raw text: all are valid verdicts and reasons, only with an extra `, "}"}` at the end of the JSON. A looser parser could recover them, but we did not change the scoring after seeing the test set; in future, structured output (`output_config.format`) could avoid this; not tested.

**Tiered setups (test set, using the per-item answers of Haiku with thinking on, no new spending):**

| Setup | Accuracy | Wrong rule-out | Wrongly met | Escalated | Per thousand |
|---|---|---|---|---|---|
| (a) Haiku only (thinking on) | 81.8% | 2.75% | 7.5% | 0 | US$0.06 |
| (b) Haiku (thinking on), those that would rule out go to Sonnet | **83.7%** | **0.9%** | 7.7% | 5.7% | US$0.10 |
| (c) Confidence < 0.8 goes to Sonnet | 85.7% | 1.8% | 7.2% | 28.8% | US$0.27 |
| (d) Local, those that would rule out go to Haiku (thinking on) | 78.9% | 0.9% | 16.9% | 11.4% | US$0.007 |
| Reference: Sonnet only | 84.2% | 1.7% | 7.3% | 0 | US$0.71 |

The threshold of (c) was not chosen on the dev set; 0.8 is listed only for reference (0.7 gives 84.2%, 0.9 gives 84.2%); do not take its 85.7% as a conclusion.

**Structured records (the same 200 items, thinking on, low):** agrees with Sonnet **174/200 (87%)** (78% with thinking off); agrees with local in 126. Answers that would rule the patient out: Sonnet 48, Haiku 50, both rule out 43, at least one rules out 55; agreement on rule-outs 43/55 (78%). There is no gold standard; this is only agreement.

**Cost and speed (thinking on, low):**

| | Haiku thinking on | Haiku thinking off | Sonnet |
|---|---|---|---|
| Batch per item, text record | **US$0.000062** | US$0.000039 (1.6 times) | US$0.00071 (about 11 times) |
| Batch per item, structured (measured, 200 items) | **US$0.00012** | US$0.000072 | US$0.00136 |
| Average output tokens (including thinking) | 177 | 81 | 74 |
| Regular-call latency (30 calls, one at a time, dev-set rows) | p50 **1.08 seconds**, p95 2.84 seconds, max 5.0 seconds | p50 0.74, p95 1.07 seconds | See Section 8 |
| Batch turnaround | 545 items about 6.8 minutes | About 6.5–6.8 minutes | About 6.8 minutes |

**Cache key**: the thinking setting, effort and max_tokens all go into the service configuration (`CloudClient.config_id`), so answers with thinking on and off are never mixed in the cache.

**Not measured**: effort high and above; structured output with thinking on; latency and concurrency of Haiku with thinking on in the local-first setup; a formal choice of the (c) threshold on the test set.

### How it was called (as close to Sonnet as possible)

`CloudClient(model="claude-haiku-5-5")` (`ctm/judge/clients.py`; accepts only `claude-sonnet-5-5` and `claude-haiku-5-5`). The prompt `judge-v2` was not changed by a single character.
Parameters sent: `model="claude-haiku-5-5"`, `max_tokens=300`, `thinking={"type": "disabled"}`, `output_config={"effort": "low"}`,
system prompt with `cache_control: {"type": "ephemeral"}` (5 minutes), one user message, temperature / top_p / top_k **not sent**.
The only difference from Sonnet is how thinking is written: Sonnet uses `{"type": "between_tools"}` (`disabled` is not accepted on Sonnet); according to the docs this value is rejected on Haiku, so Haiku uses `disabled` (the docs say this is allowed when effort is low/medium/high). The API accepted these parameters, and no error inconsistent with the docs appeared.
Of the 1,005 + 200 batch requests, 2 answers could not be parsed (test set, scored as "unknown"; the raw text was not saved, so there is no way to see what they looked like); the rest were all normal.

### TrialGPT (same rows, judge-v2)

Source: `data/processed/judge/haiku_report.json` (`scripts/judge_haiku.py analyze`), per-item answers `trialgpt/cloud_judge-v2_haiku.jsonl`.

| Test set, 545 items | Accuracy | Wrong rule-out | Wrongly met | Says "unknown" |
|---|---|---|---|---|
| Haiku 5.5 | **78.0%** (74.3–81.3) | **3.1%** (2.0–4.9) | 5.5% (3.9–7.8) | 36.5% |
| Sonnet 5.5 | 84.2% (80.9–87.0) | 1.7% (0.9–3.1) | 7.3% (5.4–9.8) | 28.6% |
| Local qwen3 | 72.1% (68.2–75.7) | 9.4% (7.2–12.1) | 16.7% (13.8–20.1) | 10.5% |

Dev set, 460 items: Haiku 77.6% / wrong rule-outs 3.7% / wrongly met 7.6%; Sonnet 81.7% / 2.8% / 9.6%. Values in parentheses are 95% Wilson intervals.

Paired (test set, the same 545 items): both right 396, only Haiku right 29, only Sonnet right 63, both wrong 57; the two give the same verdict on 452 items (83%).

**Calibration of self-reported confidence** (test set, Haiku): 75 items with confidence above 0.95 are 98.7% accurate, 184 items at 0.85–0.95 are 92.9%, 149 items at 0.75–0.85 are 70.5%, 96 items at 0.6–0.75 are 53.1%. The high end is trustworthy, the middle is optimistic; about the same as Sonnet (Sonnet in the same four bands: 97.5%, 93.5%, 77.3%, 74.1%).

### Structured records (the same 200 R4 requests)

Source: `structured/answers_judge-v2_haiku.jsonl`.

- Three-way: all three agree 104, Haiku = Sonnet (local differs) 52, local = Haiku 17, local = Sonnet 16, all three differ 11.
- Haiku and Sonnet agree **156/200 (78%)**; local and Sonnet 120 (60%), local and Haiku 121 (60.5%).
- **Answers that would rule the patient out**: Sonnet 48, Haiku 50, both rule out 40, at least one rules out 58 — that is, the two agree on rule-outs 40/58 (69%).
  Of the 64 times the local model said to rule out, Haiku agreed 38 times and Sonnet 34 times.
- There is no gold standard here; one can only say that the two cloud models are close to each other, not which one is right.

### Cost and speed

| | Haiku 5.5 | Sonnet 5.5 |
|---|---|---|
| Batch per item (text record, about 1,060 tokens) | **US$0.000039** | US$0.00071 |
| Batch per item (structured, about 1,640 tokens) | **US$0.000072** | US$0.00136 |
| Cache | Every call reads the 766-token cached prefix (Haiku's minimum cacheable length is 512); cache reads are 72% (text) / 47% (structured) of input tokens | Same prefix |
| Batch turnaround | Batches of 545 and 460 items both about 6.5–6.8 minutes (including polling every 20 seconds), 200 items about 6.5 minutes | Last time about 6.8 minutes |
| Regular-call latency (30 calls, one at a time) | p50 **0.74 seconds**, p95 1.07 seconds, max 2.5 seconds | Last time p50 1.7 seconds, p95 5.7 seconds (Section 8, 4 concurrent) |

(In addition, 1 regular call was made first to try the parameters; it is in the ledger at US$0.0001 and not among the 30.)

### Simulation of tiered setups (using existing per-item answers, no new spending)

Cost per thousand is computed at the measured batch unit price (Haiku US$0.039 per thousand, Sonnet US$0.706 per thousand, local 0). Test set, 545 items:

| Setup | Accuracy | Wrong rule-out | Wrongly met | Escalation rate | Per thousand |
|---|---|---|---|---|---|
| (a) Haiku only | 78.0% | 3.1% | 5.5% | 0 | US$0.04 |
| (b) Haiku, those that would rule out go to Sonnet for recheck | 80.0% | **0.9%** | 5.7% | 6.1% | US$0.08 |
| (c) Haiku, confidence < 0.7 goes to Sonnet | 80.9% | 3.5% | 6.4% | 14.5% | US$0.14 |
| (c) Haiku, confidence < 0.8 goes to Sonnet | 82.0% | 3.1% | 7.3% | 26.4% | US$0.23 |
| (c) Haiku, confidence < 0.9 goes to Sonnet | 84.8% | 2.0% | 7.3% | 67.3% | US$0.51 |
| (d) Local, those that would rule out go to Haiku | 78.4% | 1.7% | 17.1% | 11.4% | US$0.004 |
| Reference: local, those that would rule out go to Sonnet | 78.7% | 1.3% | 16.7% | 11.4% | US$0.08 |
| Reference: Sonnet only | 84.2% | 1.7% | 7.3% | 0 | US$0.71 |
| Reference: local only | 72.1% | 9.4% | 16.7% | 0 | 0 |

The dev set points the same way: (b) 78.9% / 1.96%; (c) at 0.8 gives 81.7% (equal to Sonnet), and 0.9 also gives 81.7%. The (c) threshold was not formally chosen on the dev set; all three are listed in the table; do not look only at the best one.
(d) is so cheap it is almost free, and its wrong rule-outs equal Sonnet's, but the 17% "wrongly met" all comes from the local model, which Haiku cannot touch.

**Our reading**: if the goal is "few wrong rule-outs, little money", (b) fits best — it rules out more accurately than Sonnet alone, at about 1/9 of the cost; the price is 4 points lower accuracy, almost all in "unknown" (saying "unknown" more often only leaves the patient at "possible"; it never wrongly rules them out). To get accuracy close to Sonnet, use (c) with a threshold around 0.8, at about half the money. Haiku alone does not meet the pre-set bar.

### Could the cache serve Haiku's answers as Sonnet's

Yes, before this fix: the cache key was (hash of criterion text, facts_hash, prompt version), without the model. When two configurations shared the default `data/processed/judge/cache.sqlite`, the Sonnet configuration would get answers written by Haiku (the `model` field in the answer record is correct, but the caller wanted Sonnet). Likewise, unrechecked "rule out" answers written by a local-only configuration would be used directly by a configuration that wants recheck.
Fixed: the key now includes the service configuration (local model, cloud model, escalation rule, shortcut; `JudgeService.service_key()`), the table changed to `answers_v2`, and the old table is no longer read. Test `test_cache_never_serves_another_models_answer`.

### Not measured

- Haiku with thinking on (effort low/medium plus thinking) was not tried to see whether it says "unknown" less; this time only "thinking off, effort low", the same as Sonnet, was measured.
- The prompt was not changed for Haiku (judge-v2 unchanged, as required). The excess of "unknown" might be fixable with the prompt, but that would need re-selection on the dev set.
- Structured records have no gold standard, only agreement rates.
- Regular-call latency was measured one at a time; concurrency and rate limiting were not tested; batch turnaround has only 3 batches.
- The raw text of the 2 parse failures was not saved, so it is unknown whether it was a format problem or something else.

### Rerun

```powershell
.venv\Scripts\python scripts/judge_trialgpt.py --prompt-version judge-v2 cloud --model claude-haiku-5-5 --max-usd 2.9 --split test
.venv\Scripts\python scripts/judge_trialgpt.py --prompt-version judge-v2 cloud --model claude-haiku-5-5 --max-usd 2.9 --split dev
.venv\Scripts\python scripts/judge_structured.py --prompt-version judge-v2 cloud --model claude-haiku-5-5 --max-usd 2.9
.venv\Scripts\python scripts/judge_haiku.py latency --n 30 --max-usd 2.9
.venv\Scripts\python scripts/judge_haiku.py analyze
# Thinking on: two dev-set levels -> choose -> test set once -> latency -> structured -> summary (data/processed/judge/haiku_think_report.json)
.venv\Scripts\python scripts/judge_trialgpt.py --prompt-version judge-v2 cloud --model claude-haiku-5-5 --thinking adaptive --effort low --max-tokens 2000 --split dev --max-usd 2.9
.venv\Scripts\python scripts/judge_trialgpt.py --prompt-version judge-v2 cloud --model claude-haiku-5-5 --thinking adaptive --effort medium --max-tokens 2000 --split dev --max-usd 2.9
.venv\Scripts\python scripts/judge_haiku.py think
.venv\Scripts\python scripts/judge_trialgpt.py --prompt-version judge-v2 cloud --model claude-haiku-5-5 --thinking adaptive --effort low --max-tokens 2000 --split test --max-usd 2.9
.venv\Scripts\python scripts/judge_haiku.py latency --n 30 --split dev --seed 30 --thinking adaptive --effort low --max-tokens 2000 --max-usd 2.9
.venv\Scripts\python scripts/judge_structured.py --prompt-version judge-v2 cloud --model claude-haiku-5-5 --thinking adaptive --effort low --max-tokens 2000 --max-usd 2.9
.venv\Scripts\python scripts/judge_haiku.py think
```

## 12. Batch judge for the streaming bridge (`judge_batch`, 2026-11-25)

### Conclusions first

- `ctm.judge.bridge_adapter:judge_batch(requests) -> answers` is for the bridge's batch path (`--judge-batch ctm.judge.bridge_adapter:judge_batch`). **Off** by default: without `CTM_JUDGE_CLOUD=1` and `CTM_JUDGE_MAX_USD` it fails immediately and spends nothing.
- Default configuration: Haiku 5.5, adaptive thinking, effort low, max_tokens 2000 (measured in Section 11, no truncation).
- Real smoke test: 20 unseen structured requests, one batch, back in about 6.7 minutes, all 20 answered, cost **US$0.0021** (US$0.0001 each); calling again with the same 20, all came from the cache, **US$0**.
- Tested with a fake API: the spending cap lets through only what fits; resuming after a crash neither resubmits nor double-records spending; results are matched by `custom_id`; errored results are not returned; format repair; Sonnet recheck with its own cap; the cache is separated by configuration (`tests/judge/test_batch_judge.py`, 12 tests).
- **The TrialGPT numbers were not recomputed with the new format repair**; the tables in Section 11 stay as they are (those 3+1 items are still counted as "unknown").

### What one call does

1. Those that do not call a model: items without criterion text are skipped (left pending); tasks with no stored fact view (`facts` is null) are **neither answered nor sent** (left pending; previously given "unknown", changed: no view does not mean no facts); an empty fact view takes the shortcut (exclusion gets "not met", inclusion gets "unknown", tier `rule`); cache hits (tier `cache`). The cache key includes the service configuration (model, thinking, effort, max_tokens, whether rechecked), so a changed configuration never gets another configuration's answers.
2. The same question (criterion text + facts_hash + inclusion/exclusion) is asked only once at a time.
3. **Batches already submitted are used first**: if a batch file of the same configuration contains this question — if not yet collected, wait for it and collect it; if collected, use the answer in it directly. Nothing is submitted twice.
4. New questions are submitted to the Batch API in chunks (default 10,000; single-batch limit 100,000). **The spending cap is checked before submitting**: estimate per item = measured average batch price of structured requests × 1.5 (Haiku thinking on: 0.00012 × 1.5 = US$0.00018); only as many items as satisfy `ledger total + items × estimate ≤ CTM_JUDGE_MAX_USD` are let through, possibly none; the log records how many were let through, how many were not, why, and the worst case computed from max_tokens. Those not let through are not returned and are left for next time.
5. As soon as a batch is submitted, `data/processed/judge/batches/<batch id>.json` is written (each item's question key, criterion, configuration, time), and only then does waiting start. Results are matched back by `custom_id`; each item's actual usage is recorded in the ledger (deduplicated by batch id + custom_id, so collecting twice records only once).
6. errored / expired / canceled results and unparsable answers are not returned; they are counted, with the raw text stored in the batch file; the same question is sent at most 2 times and then no more (to avoid spending money repeatedly).
7. Format repair fixes only one measured defect: a complete answer followed by an extra `, "}"}`. Anything else that cannot be parsed stays unparsable.

### Sonnet recheck (optional, off by default)

On only when `CTM_JUDGE_ESCALATE=rule_out` (must be written explicitly) **and** `CTM_JUDGE_ESCALATE_MAX_USD` is greater than 0. When on, answers that would rule the patient out (exclusion "met", inclusion "not met") are submitted as a second batch to Sonnet 5.5; the final answer uses Sonnet's, and `extra` records Haiku's verdict (`first_verdict`) and which was used (`used`). Recheck spending is recorded as `judge:bridge:recheck`, cumulatively at most `CTM_JUDGE_ESCALATE_MAX_USD`, and is also subject to the total cap. When the recheck budget is not enough, Haiku's verdict is returned first, marked `escalation_skipped`, not cached, and recheck is tried again next time.

### Caps

- `CTM_JUDGE_MAX_USD` is the cap on the **judging ledger total** (`data/processed/judge/spend_ledger.jsonl`, including earlier spending).
- The project's total cloud spending cap is US$60, and the rule-conversion ledger (US$24.28) is closed, so the judging ledger can never exceed **US$35**: if `CTM_JUDGE_MAX_USD` is greater than 35 it fails immediately, unless `CTM_JUDGE_ALLOW_OVER_CAP=1` is also set (guard against mistakes). This check also applies to the per-request adapter.

### Settings

| Variable | Meaning | Default |
|---|---|---|
| `CTM_JUDGE_CLOUD` | Must be 1 | `0` (the batch path fails immediately) |
| `CTM_JUDGE_MAX_USD` | Cap on the judging ledger total | None (must be set, ≤ 35) |
| `CTM_JUDGE_BATCH_MODEL` / `_BATCH_THINKING` / `_BATCH_EFFORT` / `_BATCH_MAX_TOKENS` | Model and settings for batches | `claude-haiku-5-5` / `adaptive` / `low` / `2000` |
| `CTM_JUDGE_BATCH_CHUNK` | Max items per batch | `10000` |
| `CTM_JUDGE_BATCH_POLL_S` / `_BATCH_MAX_WAIT_S` | Poll interval / max wait per call (seconds; batches not finished are collected by the next call) | `30` / `3600` |
| `CTM_JUDGE_BATCH_DIR` | Batch file directory | `data/processed/judge/batches` |
| `CTM_JUDGE_ESCALATE` + `CTM_JUDGE_ESCALATE_MAX_USD` | Sonnet recheck (both must be set) | Off |
| `CTM_JUDGE_CACHE` | Answer cache | `data/processed/judge/cache.sqlite` |
| `CTM_JUDGE_SHORTCUT` | Empty-view shortcut | `1` |

(a) Haiku only:
```powershell
$env:CTM_JUDGE_CLOUD = "1"; $env:CTM_JUDGE_MAX_USD = "30"
```
(b) Haiku + Sonnet recheck of those that would rule out, recheck spending at most US$3:
```powershell
$env:CTM_JUDGE_CLOUD = "1"; $env:CTM_JUDGE_MAX_USD = "30"
$env:CTM_JUDGE_ESCALATE = "rule_out"; $env:CTM_JUDGE_ESCALATE_MAX_USD = "3"
```

### Resuming (including drain's chunk_id)

- `judge_batch(requests, chunk_id=None)`. drain passes `chunk_id` (an integer unique within one drain schema); in that case `CTM_JUDGE_RUN` must be set (for example the drain's schema name), otherwise it fails immediately. The batch file records `run`, `chunk_id`, `chunk_key = run:chunk_id`, so two drains using the same chunk_id are never mixed.
- **Resuming is keyed by "question"** (criterion text + facts_hash + inclusion/exclusion), the same with or without chunk_id: if a batch file of the same configuration contains this question — if the batch has not ended, wait for it; if it has ended, read the results (reading results costs nothing); the ledger is deduplicated by batch id + custom_id, so nothing is recorded twice. **A question in a batch that is still running is never sent again**, even with a different chunk_id or no chunk_id.
- **Before submitting a batch, an "intent" file is written first** (`intent-<id>.json`: run, chunk_id, all custom_ids, question hashes); after create succeeds, the batch file is written, then the intent is deleted. Every custom_id of a batch starts with the intent id.
- On the next call, if there is an intent file but no batch file (the process died around create): search the API's batch list (`client.messages.batches.list`); for ended batches, look at the custom_id prefix of the first result — if found, pick it up; **if not found, but there is a still-running batch with the same item count (whose custom_ids cannot be seen), or the list cannot be fetched, or the intent is less than 2 minutes old**, it **refuses to resubmit** and raises an error explaining what to check; only when it is certain that no such batch exists is the intent marked void (renamed `abandoned-intent-…`), and only then may the questions be sent again.
- Wait timeout (`CTM_JUDGE_BATCH_MAX_WAIT_S`): this call returns only the answers it already has (cache, shortcut), and does not return the rest; the batch stays in the file, and collection continues the next time the same questions come.
- The same question is sent at most 2 times (resumes included).
- A drain chunk is a few thousand items, smaller than `CTM_JUDGE_BATCH_CHUNK` (default 10,000), so one drain chunk is usually one API batch; only when the spending cap lets through part of it does this chunk send fewer (those not sent are not returned, and the drain side keeps them pending).

### Spot check (`scripts/judge_audit.py`)

Export the delivered answers as JSONL (each line with request fields `criterion_id, criterion_text, criterion_kind, facts_hash, facts` and the delivered `verdict`, optionally `model`, `tier`), randomly sample N (fixed seed), re-ask them with Sonnet batch, and report the agreement rate (Wilson 95% interval), split by delivered verdict and by model, plus the share of "rule out" confirmed by Sonnet. It does not read or write the database and does not change any stored answer; `tier = rule` items are not sampled. Spending cap and resuming as above (batch files in `batches/audit/`).
```powershell
.venv\Scripts\python scripts/judge_audit.py --input answers_export.jsonl --n 200 --seed 6893 --max-usd 30
```

### Not done

- Not run against the real streaming bridge (the bridge's batch path is being added on the stream side); only the smoke test was run.
- When a batch has not finished, this call returns only the answers it has, and the rest are left for next time; the bridge side must accept "fewer returned this time".
- The spot-check script has not really been run (only tested with a fake API).
