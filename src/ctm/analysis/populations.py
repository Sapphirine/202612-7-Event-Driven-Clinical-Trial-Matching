"""Keyword rules that recognise exclusion criteria aimed at a population (Experiment 6).

A criterion "targets" a population when, after deleting the phrases in ``drop`` (known false friends such as
"respiratory depression"), its text matches ``match``. Only rows with ``polarity == "exclusion"`` are counted by
the callers, so a match means "this trial excludes (some of) these people".

The patterns are written so that Python's ``re`` and RE2 (used by ``pyarrow.compute`` for the registry-wide
pass) give the same answer: no look-around, no back-references; flags inline. ``tests/analysis`` checks that
both engines agree on the examples.
"""

from __future__ import annotations

import hashlib
import math
import re
from dataclasses import dataclass


@dataclass(frozen=True)
class Population:
    name: str
    label: str            # human-readable label used in figures
    match: str            # pattern; a hit means the criterion targets this population
    drop: str | None      # phrases deleted before matching (false friends)


_RENAL = r"(renal|kidney)"
_HEPATIC = r"(hepatic|liver)"
_ORGAN_STATE = r"(impairment|insufficiency|failure|dysfunction|disease|function|damage)"
_JOIN = r"(\s*(/|,|\bor\b|\band\b|\band/or\b)\s*"

POPULATIONS: dict[str, Population] = {p.name: p for p in [
    Population(
        "pregnancy", "Pregnant or breastfeeding",
        r"(?i)pregnan|breast[- ]?feed|\blactating\b|\blactation\b|nursing (mothers?|wom[ae]n|females?)",
        None,
    ),
    Population(
        "renal", "Renal impairment",
        r"(?i)" + _RENAL + _JOIN + _HEPATIC + r")?\s+" + _ORGAN_STATE
        + r"|impaired " + _RENAL + r"|\b(hemo|haemo|peritoneal )?dialysis\b|creatinine clearance|\bcrcl\b"
        r"|\begfr\b|\bgfr\b|glomerular filtration|\bcreatinine\b|\bckd\b|\besrd\b|\beskd\b"
        r"|end[- ]stage (renal|kidney)|nephropath|nephrotic",
        None,
    ),
    Population(
        "hepatic", "Hepatic impairment",
        r"(?i)" + _HEPATIC + _JOIN + _RENAL + r")?\s+(" + _ORGAN_STATE[1:-1] + r"|enzymes?|cirrhosis)"
        r"|impaired " + _HEPATIC + r"|cirrho|child[- ]pugh|\b(alt|ast|sgot|sgpt)\b|transaminase"
        r"|aminotransferase|bilirubin|hepatic encephalopathy",
        None,
    ),
    Population(
        "hiv", "People with HIV",
        r"(?i)\bhiv\b|human immunodeficiency virus|acquired immun\w* ?deficiency|(?-i:\bAIDS\b)",
        None,
    ),
    Population(
        "mental", "Mental illness",
        r"(?i)psychiatr|\bmental (illness|disorder|disease|health (condition|disorder|problem))"
        r"|schizo|bipolar|psychos[ie]s|psychotic|depressi|suicid|anxiety disorder|post-?traumatic stress"
        r"|\bptsd\b|obsessive[- ]compulsive|eating disorder|anorexia nervosa|bulimi|personality disorder",
        r"(?i)respiratory depression|(bone )?marrow depression|myelodepressi|st[- ]?(segment )?depression"
        r"|\bcns depressi|central nervous system depressi|myocardial depression|depressed (level of )?consciousness"
        r"|ventilatory depression|cardiac depression",
    ),
]}


def matches(text: str, pop: Population) -> bool:
    """Python-side reference implementation of the rule (the registry pass uses RE2 with the same patterns)."""
    if pop.drop:
        text = re.sub(pop.drop, "", text)
    return re.search(pop.match, text) is not None


def arrow_match(texts, pop: Population):
    """Boolean pyarrow array: which strings of ``texts`` (a pyarrow string array) match ``pop``."""
    import pyarrow.compute as pc

    if pop.drop:
        texts = pc.replace_substring_regex(texts, pop.drop, "")
    return pc.match_substring_regex(texts, pop.match)


def sample_key(seed: int, *parts: str) -> int:
    """Order-independent pseudo-random key; the k smallest keys form a reproducible random sample."""
    h = hashlib.blake2b(("|".join([str(seed), *parts])).encode("utf-8"), digest_size=8)
    return int.from_bytes(h.digest(), "big")


def wilson(k: int, n: int, z: float = 1.959964) -> tuple[float, float]:
    """Wilson score interval for a binomial proportion k/n (returns (nan, nan) for n == 0)."""
    if n <= 0:
        return (math.nan, math.nan)
    p = k / n
    den = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / den
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / den
    return (max(0.0, centre - half), min(1.0, centre + half))
