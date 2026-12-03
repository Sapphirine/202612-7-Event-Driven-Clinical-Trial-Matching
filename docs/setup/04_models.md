# Language models

How to set up the models the project calls. Only the cloud models were used in the paid runs; the local model is optional.

| Use | Model | Where |
|---|---|---|
| Rule conversion | Claude Sonnet 5.5 (`claude-sonnet-5-5`), Batch API with prompt caching | Anthropic API |
| Judging text criteria, bulk | Claude Haiku 5.5 (`claude-haiku-5-5`), adaptive thinking, effort low, mostly Batch API | Anthropic API |
| Re-checking answers that would rule a patient out, audits | Claude Sonnet 5.5 | Anthropic API |
| Optional first tier, tests | `qwen3-8b-ctm`: Qwen3 8B, 4-bit (q4_K_M), 8K context | Ollama on the local machine |

How accurate each judge is, and why Haiku answers the bulk, is in [Experiment 3](../experiments/3_judge_accuracy.md).

## Cloud

1. Copy `.env.example` to `.env` (not in git) and set `ANTHROPIC_API_KEY`.
2. Run the smoke tests:

```bash
python scripts/smoke/llm_cloud_smoke.py      # checks the key, then 5 test cases with regular calls
python scripts/smoke/llm_batch_smoke.py      # the same 5 cases as one batch
python scripts/smoke/llm_cost_plan.py        # cost estimate only, no API call
```

- Scripts read `.env` at run time; no key is in the code.
- Scripts call `https://api.anthropic.com` directly and ignore `ANTHROPIC_BASE_URL` from the shell.
- Every paid call is written to a spending ledger. Paid scripts take `--max-usd` and stop before a call that could pass it.
- The shared smoke prompt, the 5 test cases (5 patients, each with one criterion) and the JSON checks are in `scripts/smoke/llm_common.py`. Each answer must be `{"label": "met"|"not_met"|"unknown", "confidence": 0-1, "evidence": "..."}`.

Prices used in our cost estimates (US$ per million tokens, from the provider's pricing page on 2026-11-24):

| Model | Input | Output | Cache write (5 min) | Cache read | Batch input | Batch output |
|---|---|---|---|---|---|---|
| Sonnet 5.5 | 2.00 | 10.00 | 2.50 | 0.10 | 1.00 | 5.00 |
| Haiku 5.5 (prompt up to 100,000 tokens) | 0.10 | 0.50 | 0.125 | 0.01 | 0.05 | 0.25 |

Things to know about the Batch API:

- Every token costs half, and the discount combines with prompt caching. Cache hits in a batch are best effort; the 1-hour cache helps.
- A batch holds at most 100,000 requests or 256 MB. Most finish within an hour; requests not finished after 24 hours expire and are not charged. Results are kept for 29 days.
- There is a fixed queueing time (even 5 requests took about 5 minutes), so anything that needs an answer within seconds uses regular calls.
- Results come back in any order; match them by `custom_id`.
- Sonnet 5.5 rejects `thinking: {"type": "disabled"}`; use `{"type": "between_tools"}` to turn thinking off. The cacheable prefix must be at least 512 tokens.

## Local (optional)

Install Ollama, pull `qwen3:8b-q4_K_M`, and create the 8K-context variant (at the default 40K context the model no longer fits on a 12 GB GPU and slows down):

```bash
printf 'FROM qwen3:8b-q4_K_M\nPARAMETER num_ctx 8192\n' > Modelfile
ollama create qwen3-8b-ctm -f Modelfile
ollama ps                                   # loaded, and 100% on the GPU?
python scripts/smoke/llm_local_smoke.py     # the 5 test cases
```

- The endpoint is `http://localhost:11434/v1` (OpenAI-compatible); set `OLLAMA_BASE_URL` and `OLLAMA_MODEL` in `.env` if yours differ.
- Send `"reasoning_effort": "none"` to turn off Qwen3's thinking; otherwise answers are much slower.
- The model takes about 6.3 GB of GPU memory; `ollama stop qwen3-8b-ctm` frees it, and Ollama frees it after 5 idle minutes.
- On Windows every `ollama` command may print an error about `mlx_compile_cache_new_` on its first line; it comes from the Apple-silicon part and can be ignored.

## Troubleshooting

- **401 or "invalid key".** Check that `.env` is in the repository root and that the shell does not override `ANTHROPIC_API_KEY`.
- **A batch seems stuck.** Batches queue, sometimes for a long time; a batch that has not finished after 24 hours expires.
- **A paid script stops early.** Its `--max-usd` or the ledger's hard cap was reached; check the ledger before raising either.
- **The local model is slow.** Check `ollama ps`: if it is not 100% on the GPU, the context is too large or another program holds GPU memory.
