"""Classification-only prompts for the Experiment 4 validation sample (``exp4-label-v1`` and ``exp4-label-v2``).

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


# =====================================================================================================================
# exp4-label-v2
#
# Written after the v1 check set failed its gate (binary agreement 0.7725 < 0.85, see
# docs/experiments/4_convertible_share.md). v1 already carried the converter's own instructions and catalogue; reading
# the disagreements showed that most were v1 answers that never looked the concepts up (rule for concepts the
# catalogue lacks, non-rule for plain catalogue concepts). v2 changes only how the answer is produced:
#   1. the evidence comes BEFORE the letter: catalogue ids for a rule, the missing concept for unobservable, a few
#      words otherwise, so the letter is decided after the lookup;
#   2. an explicit decision order (the converter's own order) and the multi-item rule restated for letters;
#   3. each criterion carries its trial's title and conditions, as the converter's requests did;
#   4. fewer items per request and a larger output budget (set by the caller: 10 items, max_tokens 1000);
#   5. six worked answer lines built from the converter's own examples (none taken from a check set).
# The converter instructions and the catalogue are the same text as in v1.
# =====================================================================================================================

PROMPT_VERSION_V2 = "exp4-label-v2"

_HEADER_V2 = """# TASK FOR THIS RUN: CLASSIFY ONLY
You will NOT write expressions. For each criterion, decide which status the converter described below would give it.
The converter instructions and the data CATALOGUE below are the definitions. Decide by looking concepts up in the
CATALOGUE, not by general medical knowledge: a concept is available only if a catalogue line names it or clearly
covers it. Many common concepts are NOT in the catalogue (the instructions list examples); check before answering
R or P.

Letters:
R = "rule" with NO opaque part (every required item is in the catalogue and the logic fits the expression language)
P = "rule" WITH at least one opaque part (a list of items where at least one item can be written and others cannot)
T = "text"
U = "unobservable"
H = "human"
N = "not_patient"

Decide in this order (the converter's order):
1. Not about the patient (site, logistics, headings, notes on study procedures) -> N.
2. Only a person can confirm it (consent, willingness, compliance, plans and intentions, investigator opinion with
   no recorded facts, childbearing potential with contraception requirements) -> H.
3. Find every concept the criterion requires in the CATALOGUE (C, L, M, P, E ids, or age / sex / race /
   ethnicity).
4. A list of items (or / and): every item found and expressible -> R; some found and expressible, the rest not
   -> P (the rest become opaque parts). If the main requirement itself cannot be checked, do not use P: use the
   status of the main requirement.
5. No required concept is found -> U.
6. Concepts found, but the logic is beyond the expression language ("clinically significant" without numbers,
   stable dose, contraindication or allergy to a recorded drug, relative to ULN, anchored on another event, a
   formula) -> T.
7. Otherwise -> R.
Each criterion shows the trial it comes from; use it only to understand the criterion (for example "the disease
under study").

=== CONVERTER INSTRUCTIONS (for reference; their output format does NOT apply here) ===
"""

_FOOTER_V2 = """
=== END OF CATALOGUE ===

# ANSWER FORMAT FOR THIS RUN (overrides any format above)
One line per criterion, in input order: "<id> | <evidence> | <letter>". Write the evidence FIRST, then the letter.
Evidence: for R the catalogue ids used (or age / sex); for P the ids used and "opaque: <concept>"; for U
"missing: <concept>"; for T, H, N at most six words. At most 15 words of evidence. Examples (ids from the catalogue
above):
1 | C24 | R
2 | missing: ECOG performance status | U
3 | C5 M12 L12 L11; uncontrolled without numbers | T
4 | consent | H
5 | C24; opaque: breastfeeding | P
6 | site requirement | N
No other text, no JSON, no explanations."""


def system_prompt_v2(catalogue_text: str) -> str:
    return _HEADER_V2 + INSTRUCTIONS_V3 + "\n" + catalogue_text + _FOOTER_V2


def user_message_v2(items: list[tuple[str, str, str]]) -> str:
    """``items``: (polarity, text, trial context) triples; numbered from 1 in the message."""
    lines = [f"Classify these {len(items)} criteria. One line per criterion: <id> | <evidence> | <letter>.", ""]
    for i, (pol, text, ctx) in enumerate(items, 1):
        t = " ".join(str(text).split())
        lines.append(f"{i}. [{pol}] {t}")
        c = " ".join(str(ctx or "").split())
        if c:
            lines.append(f"   trial: {c}")
    return "\n".join(lines)


def trial_context(title: str | None, conditions) -> str:
    """The converter's trial line: title (<= 160 chars) and conditions (<= 300 chars)."""
    cond = "; ".join(str(c) for c in (list(conditions) if conditions is not None else []))[:300]
    return f"{(title or '')[:160]} | conditions: {cond}"


_LINE_V2 = re.compile(r"^\s*(\d+)\s*[.:)]?\s*\|(.*)\|\s*([RPTUHN])\s*\.?\s*$", re.M)


def parse_answers_v2(text: str, n: int) -> tuple[dict[int, str], dict[int, str]] | None:
    """(labels, evidence) by 1-based id from "<id> | <evidence> | <letter>" lines. ``None`` when no line parses;
    ids outside 1..n are ignored; when an id repeats the first answer counts."""
    labels: dict[int, str] = {}
    evidence: dict[int, str] = {}
    for m in _LINE_V2.finditer(text or ""):
        i = int(m.group(1))
        if 1 <= i <= n and i not in labels:
            labels[i] = CODES[m.group(3)]
            evidence[i] = m.group(2).strip()
    return (labels, evidence) if labels else None


def parse_labels_v2(text: str, n: int) -> dict[int, str] | None:
    got = parse_answers_v2(text, n)
    return got[0] if got else None


_ID = re.compile(r"\b([CLMPE]\d{1,3})\b")


def cited_ids(evidence: str) -> list[str]:
    """Catalogue ids written in an evidence string (for checking that a rule answer cites real entries)."""
    return _ID.findall(evidence or "")
