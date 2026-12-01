"""Classification-only prompt for the Experiment 4 validation sample.

The model assigns each criterion one of the converter's six labels without writing the rule itself. It gets the
same information the converter's status decision relies on: the converter's instructions (status definitions and
the expression language, so it can tell what a rule can state) and the data catalogue (what the patient records
contain). Only the answer format differs: one short line per criterion, so output tokens stay small.

The system prompt is fixed and cached; the user message carries the numbered criteria.
"""

from __future__ import annotations

import re

from ctm.convert.prompt_v2 import INSTRUCTIONS_V3

PROMPT_VERSION = "exp4-label-v1"

# one-letter answer codes -> the six labels used in ctm.analysis.translatable.LABELS
CODES = {"R": "rule_full", "P": "rule_partial", "T": "text", "U": "unobservable", "H": "human", "N": "not_patient"}

_HEADER = """# TASK FOR THIS RUN: CLASSIFY ONLY
You will NOT write expressions. For each criterion, decide what the converter described below would output and
answer with one letter. The full converter instructions and the data catalogue follow; use them to decide.

Letters:
R = "rule" with NO opaque part (everything the criterion requires can be written as an expression)
P = "rule" WITH at least one opaque part (a multi-item criterion where some items can be written and some cannot)
T = "text"
U = "unobservable"
H = "human"
N = "not_patient"

=== CONVERTER INSTRUCTIONS (for reference; their output format does NOT apply here) ===
"""

_FOOTER = """
=== END OF CATALOGUE ===

# ANSWER FORMAT FOR THIS RUN (overrides any format above)
One line per criterion, in input order, exactly "<id> <letter>", for example:
1 R
2 U
3 T
No other text, no JSON, no explanations."""


def system_prompt(catalogue_text: str) -> str:
    return _HEADER + INSTRUCTIONS_V3 + "\n" + catalogue_text + _FOOTER


def user_message(items: list[tuple[str, str]]) -> str:
    """``items``: (polarity, text) pairs; numbered from 1 in the message."""
    lines = [f"Classify these {len(items)} criteria. Answer with one line per criterion: <id> <letter>.", ""]
    for i, (pol, text) in enumerate(items, 1):
        t = " ".join(str(text).split())
        lines.append(f"{i}. [{pol}] {t}")
    return "\n".join(lines)


_LINE = re.compile(r"^\s*(\d+)\s*[.:)\-]?\s*([RPTUHN])\b", re.M)


def parse_labels(text: str, n: int) -> dict[int, str] | None:
    """Labels by 1-based id. ``None`` when no line parses; ids outside 1..n are ignored; when an id repeats the
    first answer counts. Missing ids are simply absent (counted as unusable by the caller)."""
    out: dict[int, str] = {}
    for m in _LINE.finditer(text or ""):
        i = int(m.group(1))
        if 1 <= i <= n and i not in out:
            out[i] = CODES[m.group(2)]
    return out or None
