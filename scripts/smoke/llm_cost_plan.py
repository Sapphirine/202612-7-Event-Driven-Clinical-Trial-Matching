"""Cost plan for the cloud-tier workloads (no API calls; pure arithmetic).

Prices: official pricing page, read 2026-11-24 (USD per million tokens).
Token sizes: measured in llm_cloud_smoke.py where possible, otherwise stated assumptions
(edit WORKLOADS below and re-run once a 500-item pilot gives real numbers).

Run:  python scripts/smoke/llm_cost_plan.py
"""
from __future__ import annotations

PRICES = {
    #                 input  output  5m-cache-write  cache-read   (standard, non-batch)
    "sonnet-5.5": dict(inp=2.00, out=10.00, cw=2.50, cr=0.10),
    "haiku-5.5": dict(inp=0.10, out=0.50, cw=0.125, cr=0.01),   # prompts <= 100K tokens
}
BATCH_FACTOR = 0.5  # Batch API: 50% off every token class; stacks with caching multipliers

# prefix = fixed instructions (cacheable, identical across requests)
# shared = per-request context not cached (e.g. the patient note), counted once per request
# item_in / item_out = per-criterion input / output tokens
WORKLOADS = {
    "(a) criteria -> JSON rules, 150K": dict(
        n=150_000, prefix=8_000, shared=0, item_in=80, item_out=150,
        note="prefix = rule grammar + examples (~2K) + EHR code vocabulary (~6K); output = one JSON rule"),
    "(b) TREC judgments, 45K": dict(
        n=45_000, prefix=1_170, shared=600, item_in=40, item_out=72,
        note="prefix 1,170 and output 72 measured; TREC patient note ~600 tokens"),
    "(c) 4-class labels, 30K": dict(
        n=30_000, prefix=1_500, shared=0, item_in=60, item_out=15,
        note="output = short JSON label"),
}

CONFIGS = [  # (name, batch?, cache?)
    ("standard", False, False),
    ("standard+cache", False, True),
    ("batch", True, False),
    ("batch+cache", True, True),
]


def cost(w: dict, price: dict, per_req: int, batch: bool, cache: bool, hit: float = 1.0) -> float:
    reqs = -(-w["n"] // per_req)
    uncached_in = w["shared"] + per_req * w["item_in"]
    out = per_req * w["item_out"]
    if cache:
        # misses write the prefix at 1.25x, hits read it at the cache-read price
        prefix_cost = w["prefix"] * (hit * price["cr"] + (1 - hit) * price["cw"])
    else:
        prefix_cost = w["prefix"] * price["inp"]
    per = (prefix_cost + uncached_in * price["inp"] + out * price["out"]) / 1e6
    return reqs * per * (BATCH_FACTOR if batch else 1.0)


def main() -> None:
    for name, w in WORKLOADS.items():
        print(f"\n{name}   [{w['note']}]")
        hdr = f"{'per request':<12}" + "".join(f"{c[0]:>16}" for c in CONFIGS) + f"{'Haiku b+c':>12}"
        print(hdr)
        for per_req in (1, 10):
            row = f"{per_req:<12}"
            for _cname, b, c in CONFIGS:
                row += f"{'$' + format(cost(w, PRICES['sonnet-5.5'], per_req, b, c), ',.0f'):>16}"
            row += f"{'$' + format(cost(w, PRICES['haiku-5.5'], per_req, True, True), ',.1f'):>12}"
            print(row)
        out_floor = w["n"] * w["item_out"] / 1e6 * PRICES["sonnet-5.5"]["out"] * BATCH_FACTOR
        print(f"  Sonnet output-token floor even with batch: ${out_floor:,.0f}")
        b_half = cost(w, PRICES['sonnet-5.5'], 10, True, True, hit=0.5)
        print(f"  Sonnet batch+cache, 10/request, if only 50% cache hits: ${b_half:,.0f}")


if __name__ == "__main__":
    main()
