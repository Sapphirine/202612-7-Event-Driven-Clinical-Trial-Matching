# Two LLM tiers: local + cloud

Written 2026-11-24.

Text criteria go to the local model first; when the local model is not confident, they are passed to the cloud model.
Large offline jobs (translating criteria into rules, labelling criteria, TREC evaluation) use only the cloud model.

## 1. Which two models are used

| Tier | Model | Where | Price |
|---|---|---|---|
| Local | `qwen3-8b-ctm` (i.e. Qwen3 8B, 4-bit quantization q4_K_M, 8K context) | Ollama 0.40.18 on this machine | Free |
| Cloud | Claude Sonnet 5.5, model name `claude-sonnet-5-5` | `https://api.anthropic.com` | See the table below |

### How the local model was chosen

| Candidate | Disk | Downloads | Why chosen / not chosen |
|---|---|---|---|
| **qwen3:8b q4_K_M** | 5.2 GB | 44.6 million | **Chosen.** One of the most widely used 8B models; stable JSON output; "thinking" can be turned off for fast answers |
| qwen3.5:9b q4_K_M | 6.6 GB | 27.3 million (whole series) | Newer, but larger than the 6.5 GB limit; the vision part is not needed; little GPU memory headroom |
| llama3.1:8b q4_K_M | 4.9 GB | 121 million | The most established, but not updated for two years; weaker medical reasoning than Qwen3 |

`qwen3-8b-ctm` changes only one thing from `qwen3:8b-q4_K_M`: the context is reduced from the default 40K to 8K.
At the default 40K it needs 11.6 GB, which does not fit on the GPU; part of it runs on the CPU and the speed drops to 49 tokens per second.
At 8K it needs only 6.3 GB, all on the GPU.

### Cloud prices (official pricing page, checked 2026-11-24)

Unit: USD / million tokens.

| Model | Input | Output | Cache write (5 minutes) | Cache read | Batch input | Batch output |
|---|---|---|---|---|---|---|
| **Sonnet 5.5** | 2.00 | 10.00 | 2.50 | 0.10 | 1.00 | 5.00 |
| Haiku 5.5 (for comparison, prompt ≤ 100,000 tokens) | 0.10 | 0.50 | 0.125 | 0.01 | 0.05 | 0.25 |

- Batch (Batch API) halves the price of all tokens.
- The cache and batch discounts can be combined (stated on the official pricing page). Batch + cache read = 0.05.
- For Sonnet 5.5 the cacheable fixed prefix must be at least 512 tokens.

## 2. How to start and check

### Local

```powershell
ollama --version                 # should be 0.40.18
ollama list                      # should list qwen3-8b-ctm and qwen3:8b-q4_K_M
ollama ps                        # check whether the model is loaded and 100% on the GPU
nvidia-smi                       # check GPU memory
```

After installation Ollama starts automatically with Windows, at `http://localhost:11434`.
The OpenAI-compatible API is `http://localhost:11434/v1`.

If `qwen3-8b-ctm` is lost, rebuild it with these two lines (no re-download):

```powershell
Set-Content -Encoding ascii Modelfile "FROM qwen3:8b-q4_K_M`nPARAMETER num_ctx 8192"
ollama create qwen3-8b-ctm -f Modelfile
```

Notes:
- Add `"reasoning_effort": "none"` to requests to turn off Qwen3's thinking; otherwise answers are much slower.
- Every time an `ollama` command runs, the first terminal line prints an ERROR about `mlx_compile_cache_new_`. This is an error from the MLX part (for Apple silicon) on Windows and does not affect use.
- The local model takes 6.3 GB of GPU memory. Do not run it at the same time as the E6694 experiments. After use, `ollama stop qwen3-8b-ctm` frees the GPU memory (it is also freed automatically after 5 minutes of no use).

### Cloud

- The key goes in `.env` at the repository root (`ANTHROPIC_API_KEY=`), not in git. The template is `.env.example`.
- Scripts read `.env` only at run time; there is no key in the code.
- Scripts always call `https://api.anthropic.com` directly and do not use the environment variable `ANTHROPIC_BASE_URL` (on this machine it points elsewhere and cannot be used).
- The smoke scripts use only `httpx` and do not depend on the `anthropic` package (`anthropic` is installed via `requirements.txt` and later code can use it).

```powershell
python scripts/smoke/llm_local_smoke.py              # local, 5 cases
python scripts/smoke/llm_cloud_smoke.py              # cloud: test the key first, then run 5 cases
python scripts/smoke/llm_batch_smoke.py              # batch: the same 5 cases as one batch
python scripts/smoke/llm_cost_plan.py                # cost estimate (no API calls)
```

The shared prompt, the 5 test cases and the JSON checks are in `scripts/smoke/llm_common.py`.

## 3. Smoke test results

5 test cases: 5 different patients, each paired with one criterion (glycated hemoglobin range, brain metastasis exclusion, anticoagulant exclusion, pregnancy test, lower limit of kidney function).
Required output `{"label": "met"|"not_met"|"unknown", "confidence": 0-1, "evidence": "..."}`.

### Local qwen3-8b-ctm

| Item | Result |
|---|---|
| Valid JSON | 5 / 5 |
| Label matches the expected one | 5 / 5 |
| Time to first token | 0.09 seconds on average |
| Generation speed | 66 tokens per second on average (each case has only 35–60 tokens, so real throughput will be higher) |
| Total time per case | 0.8 seconds on average |
| First load | 8.5 seconds |
| GPU memory | The model takes 6.3 GB; the whole card went from 1.6 GB to 7.8 GB (12 GB in total) |

### Cloud Sonnet 5.5 (regular calls)

| Item | Thinking off | Thinking on (effort=low) |
|---|---|---|
| Valid JSON | 5 / 5 | 5 / 5 |
| Label matches the expected one | 5 / 5 | 5 / 5 |
| Latency per case | 1.8 seconds on average | 1.4 seconds on average |
| Input per case | fixed prefix 1,170 (cached) + 120–166 | Same as left |
| Output per case | 63–79 tokens | 65–75 tokens |
| Cost per case | first case $0.004 (cache write), then about $0.0011 | Same as left |

- The key works. The key-test request used 16 tokens in and 4 tokens out.
- The cache works: the first case wrote 1,169 tokens, and the next 4 all read from the cache.
- With effort=low the model hardly thinks; the output is about the same as with thinking off.
- Sonnet 5.5 does not accept `thinking: {"type": "disabled"}`; to turn off thinking you have to write `{"type": "between_tools"}`.

### Cloud Sonnet 5.5 (batch)

The same 5 cases were submitted as one batch (batch ID `msgbatch_01HoCDGAyETmx4MncMUi7RN2`).

| Item | Result |
|---|---|
| Can this key use batches | Yes; accepted immediately after submission |
| From submission to completion | 298 seconds (about 5 minutes); downloading results took under 1 second |
| Valid JSON / labels match | 5 / 5, 5 / 5 |
| Cache | Works in batches too: the first case wrote 1,169, the next 4 all read from the cache |
| Total cost of 5 cases | $0.0041 (the same 5 cases with regular calls about $0.0085) |

Batch rules (official documentation):

| Item | Rule |
|---|---|
| Discount | Input, output, cache read and write are all half price |
| Maximum per batch | 100,000 requests or 256 MB, whichever comes first |
| How long until results | Mostly within 1 hour; requests not finished after 24 hours expire (not charged) |
| Result retention | 29 days after creation |
| Can it be used with the cache | Yes, the discounts combine. Hits are "best effort", not guaranteed. The documentation recommends the 1-hour cache for batches |
| Unsupported parameters | `stream`, `speed` (fast mode), `fallbacks`, `max_tokens: 0` |
| Result order | Not guaranteed; match back by `custom_id` |

Just 5 cases took 5 minutes, which shows that batches have a fixed queueing time and do not suit cases that need results right away.

All cloud tests today cost about $0.02 in total.

### Limits of this key (read from response headers)

| Item | Value |
|---|---|
| Requests per minute | 10,000 |
| Input tokens per minute | 5,000,000 (cache reads not counted) |
| Output tokens per minute | 1,000,000 |

This matches the official Build tier limits for Sonnet 5.5. Under the Build tier, the batch API allows 2,000 requests per minute and at most 300,000 queued batch requests; the monthly spending limit is US$1,000 (the project's own cap is not set yet, see research plan 8.1; it is best to also set a monthly cap in the console).

## 4. Cost estimate

### Assumptions

| Job | Count | Fixed prefix (cacheable) | Input per item | Output per item | Basis |
|---|---|---|---|---|---|
| (a) Translate criteria into JSON rules | 150,000 | 8,000 | 80 | 150 | Estimate: rule syntax and examples about 2K, medical code vocabulary about 6K |
| (b) TREC per-criterion judging | 45,000 | 1,170 | 40 + patient text 600 (one copy per request) | 72 | Prefix and output are measured |
| (c) Label sampled criteria into four classes | 30,000 | 1,500 | 60 | 15 | Estimate |

"10 per request" means one request carries 10 criteria, and the fixed prefix is counted only once.

### Results (Sonnet 5.5, USD)

| Job | Items per request | Regular | Regular + cache | Batch | Batch + cache | Haiku batch + cache (comparison) |
|---|---|---|---|---|---|---|
| (a) Translation 150,000 | 1 | 2,649 | 369 | 1,324 | 184 | 12 |
| (a) Translation 150,000 | 10 | 489 | 261 | 244 | **130** | 7 |
| (b) TREC 45,000 | 1 | 195 | 95 | 98 | 48 | 2.5 |
| (b) TREC 45,000 | 10 | 52 | 42 | 26 | **21** | 1.1 |
| (c) Labels 30,000 | 1 | 98 | 13 | 49 | 6 | 0.4 |
| (c) Labels 30,000 | 10 | 17 | 9 | 9 | **4** | 0.2 |

Two more points:
- (a) has 22.5 million output tokens alone, which costs US$112 even at the batch price. So (a) with Sonnet exceeds US$60 however much is saved.
- In batches the cache is "best-effort hit", not guaranteed. If only half hit, (a) becomes 202, (b) becomes 24, (c) becomes 7.

### Is US$60 enough

| Job | Sonnet + batch + cache + 10 per request | Fits in US$60? |
|---|---|---|
| (b) TREC judging | about 21 (24 with poor cache hits) | Yes |
| (c) Four-class labels | about 4 (7 when poor) | Yes |
| (a) Translating all 150,000 criteria | about 130 (at least 112) | **No** |
| (b) + (c) combined | about 25–31 | Yes, about 30 left |

### What cannot use batches

A batch may take up to 24 hours (see the measurement above), so it suits only offline work. The two cases below need results within seconds and can only use regular calls (the cache can be added):

| Case | Why | Roughly how much per item |
|---|---|---|
| During streaming, the local model is not confident and escalates to the cloud | Each micro-batch must be written to the database within seconds | about $0.001 (short medical record, cache read) |
| Real-time queries on the web page | The user is waiting | about $0.001–0.003 |

At $0.0011 each, 10,000 escalations cost about US$11.

### Recommended configuration

1. (b) and (c) use Sonnet 5.5 + batch + cache + about 10 per request. About US$25–31 in total.
2. (a) cannot use Sonnet on everything. Three options; one must be chosen:
   - Translate only the criteria of the focus diseases: with about US$30 left, about 30,000–35,000 criteria can be done.
   - First use the classifier from (c) to filter out criteria that cannot be translated, translate only the translatable ones, then see how many remain.
   - Switch (a) to Haiku 5.5 (batch + cache about US$7–12), have Sonnet review a sample of 200, and report the agreement rate (section 9 of the research plan already has this step).
3. Do not put the whole code vocabulary in: give only the relevant part by criterion type (conditions / lab tests / drugs); the fixed prefix can drop from 8K to 2–3K.
4. Online escalation uses regular calls + cache, with thinking off.
5. Before each scale-up, run 500 first, update the numbers in `scripts/smoke/llm_cost_plan.py` with the measured tokens, and recompute.
6. To raise cache hits in batches, use the 1-hour cache (the write price is 2 times the input price; it pays off after two hits).

## 5. Related files

| File | Purpose | In git |
|---|---|---|
| `.env` | key and model name | No |
| `.env.example` | template, empty values only | Yes |
| `scripts/smoke/llm_common.py` | prompt, 5 test cases, reads `.env` | Yes |
| `scripts/smoke/llm_local_smoke.py` | local test | Yes |
| `scripts/smoke/llm_cloud_smoke.py` | cloud regular-call test | Yes |
| `scripts/smoke/llm_batch_smoke.py` | cloud batch test | Yes |
| `scripts/smoke/llm_cost_plan.py` | cost estimate | Yes |
