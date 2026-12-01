"""Counted estimate of what converting the not yet converted criteria of some update days would cost.

Nothing is called: the update files are resolved exactly as the consumer does
(:class:`ctm.trialupd.resolve.Resolver`, last message per trial), the criteria that
have no conversion are counted (distinct texts, since the converter works per
distinct ``text_hash``), and the price per text comes from what the full
conversion of scope A actually cost (``spend_ledger.jsonl``, field ``usd``, and its
token counts, rows whose purpose starts with ``convert3:pilot``; divided by the
number of distinct texts that conversion produced). A second estimate scales by
text length (US$ per character of the converted texts), because new texts can be
longer or shorter than the average.
"""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import Any, Iterable

from .resolve import Resolver, load_jsonl
from .study import read_update_day

TOKEN_KEYS = ("input_tokens", "cache_read_input_tokens", "cache_creation_input_tokens", "output_tokens")


def ledger_prices(ledger: str | Path, conversions: str | Path, prefix: str = "convert3:pilot",
                  tag: str = "pilot") -> dict[str, Any]:
    """Measured cost of the scope-A conversion, per distinct text and per character (files are streamed)."""
    usd, n_req = 0.0, 0
    tok = Counter()
    with Path(ledger).open(encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            r = json.loads(line)
            if not str(r.get("purpose", "")).startswith(prefix):
                continue
            usd += float(r.get("usd") or 0)
            n_req += 1
            for k in TOKEN_KEYS:
                tok[k] += int((r.get("usage") or {}).get(k) or 0)
    texts, chars, item_usd = set(), 0, []
    for r in load_jsonl(conversions):
        if tag in (r.get("tags") or []) and r["text_hash"] not in texts:
            texts.add(r["text_hash"])
            chars += len(r.get("text") or "")
            if r.get("usd") is not None:
                item_usd.append(float(r["usd"]))
    n = len(texts)
    item_usd.sort()
    p95 = item_usd[int(0.95 * (len(item_usd) - 1))] if item_usd else None
    return {"ledger_purpose_prefix": prefix, "ledger_rows": n_req, "usd_total": round(usd, 4),
            "distinct_texts": n, "chars": chars,
            "usd_per_text": usd / n if n else None, "usd_per_char": usd / chars if chars else None,
            "usd_per_text_p95_item": p95,
            "note_p95": "95th percentile of the per-text share recorded with each conversion (batch share, "
                        "before repairs); the pessimistic estimate takes the largest of the three prices",
            "tokens_total": dict(tok), "tokens_per_text": {k: round(v / n, 1) for k, v in tok.items()} if n else {}}


def latest_messages(files: Iterable[str | Path], extra: Iterable[str | Path] = ()) -> dict[str, dict]:
    last: dict[str, dict] = {}
    for f in files:
        for m in read_update_day(f):
            last[m["nct_id"]] = m
    for f in extra:
        for m in load_jsonl(f):
            last[m["nct_id"]] = m
    return last


def per_day(resolver: Resolver, files: list) -> list[dict]:
    """Each day on its own (against the base rule set): scope, kinds, criteria sources, and the share of
    in-scope trials whose every criterion already has rules (matched fully without a new conversion)."""
    out = []
    for f in files:
        msgs = list(read_update_day(f))
        kinds, sources = Counter(), Counter()
        in_scope = full = 0
        texts = set()
        for m in msgs:
            v = resolver.resolve(m)
            if v.in_scope:
                in_scope += 1
                base = resolver.base_version(v.nct_id)
                kinds["new" if base is None else "same_as_base" if base.hash == v.hash else "changed"] += 1
                for s, n in v.counts.items():
                    sources[s] += n
                u = v.unconverted()
                full += not u
                texts |= {c["meta"]["text_hash"] for c in u}
            elif resolver.in_base(v.nct_id):
                kinds["left_scope"] += 1
        out.append({"day": Path(f).name.split(".")[0], "trials": len(msgs), "in_scope": in_scope,
                    "by_kind": dict(kinds), "criteria_by_source": dict(sources),
                    "unconverted_distinct_texts": len(texts),
                    "in_scope_fully_matchable": full,
                    "share_fully_matchable": round(full / in_scope, 3) if in_scope else None})
    return out


def estimate(resolver: Resolver, files: list, ledger: str | Path, conversions: str | Path,
             extra: Iterable = ()) -> dict[str, Any]:
    files = [Path(f) for f in files]
    n_msgs = 0
    for f in files:
        with f.open(encoding="utf-8") as fh:
            n_msgs += sum(1 for line in fh if line.strip())
    last = latest_messages(files, extra)
    reasons, kinds, sources = Counter(), Counter(), Counter()
    unconv: dict[str, dict] = {}
    rows_unconv = 0
    for nct, m in sorted(last.items()):
        v = resolver.resolve(m)
        reasons[v.reason] += 1
        if v.in_scope:
            base = resolver.base_version(nct)
            kinds["new" if base is None else "same_as_base" if base.hash == v.hash else "changed"] += 1
            for s, n in v.counts.items():
                sources[s] += n
            for c in v.unconverted():
                rows_unconv += 1
                h = c["meta"]["text_hash"]
                e = unconv.setdefault(h, {"text_hash": h, "chars": len(c["text"]), "trials": []})
                e["trials"].append(nct)
        elif resolver.in_base(nct):
            kinds["left_scope"] += 1
    price = ledger_prices(ledger, conversions)
    n = len(unconv)
    chars = sum(e["chars"] for e in unconv.values())
    by_text = n * price["usd_per_text"] if price["usd_per_text"] else 0.0
    by_chars = chars * price["usd_per_char"] if price["usd_per_char"] else 0.0
    by_p95 = n * price["usd_per_text_p95_item"] if price["usd_per_text_p95_item"] else 0.0
    est = {
        "distinct_texts": n, "rows": rows_unconv, "chars": chars,
        "usd_by_text": round(by_text, 4), "usd_by_chars": round(by_chars, 4),
        "usd_expected": round(max(by_text, by_chars), 4), "usd_pessimistic": round(max(by_text, by_chars, by_p95), 4),
        "tokens_by_text": {k: round(v * n) for k, v in price["tokens_per_text"].items()},
    }
    return {"files": [f.name for f in files], "messages": n_msgs, "trials": len(last),
            "scope": dict(reasons), "in_scope_by_kind": dict(kinds), "criteria_by_source": dict(sources),
            "per_day": per_day(resolver, files),
            "not_yet_converted": est, "price": price,
            "unconverted_examples": sorted(unconv.values(), key=lambda e: e["text_hash"])[:50],
            "note": "estimate only; no conversion was run and no API was called"}
