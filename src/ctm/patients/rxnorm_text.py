"""Best-effort ingredient extraction from RxNorm product names (text only, no RxNorm download).

    "24 HR Metformin hydrochloride 500 MG Extended Release Oral Tablet"  -> ["metformin"]
    "Amoxicillin 250 MG / Clavulanate 125 MG Oral Tablet"               -> ["amoxicillin", "clavulanate"]
    "{21 (ethinyl estradiol 0.03 MG / levonorgestrel 0.15 MG Oral Tablet) / 7 (inert ingredients 1 MG Oral Tablet) } Pack [Levora 0.15/30 28 Day]"
                                                                         -> ["ethinyl estradiol", "levonorgestrel"]

Steps: lower-case; drop the brand in [...]; for packs {...} parse each (...) group;
drop leading quantity / package prefixes ("1 ML", "120 ACTUAT", "24 HR", "NDA020503",
"Abuse-Deterrent"); split on " / "; each component is "<name> <strength> <unit> ...",
so the name is the text before the first number; finally strip salt / form words
("hydrochloride", "sodium", "acetate", ...) from the end of the name.

`parse_ingredients` returns (ingredients, status):
    ok           every component had a name followed by a strength
    no_strength  names found, but at least one component had no strength (less sure)
    failed       nothing usable
"""
from __future__ import annotations

import re

_BRAND_RE = re.compile(r"\[[^\]]*\]")
_PACK_GROUP_RE = re.compile(r"\(([^()]*)\)")
_PREFIX_RES = [
    re.compile(r"^nda\d+\s+"),
    re.compile(r"^(abuse-deterrent|breath-actuated)\s+"),
    re.compile(r"^\d+(\.\d+)?\s+(ml|hr|actuat|day)\s+"),
]
_NUM_TOKEN_RE = re.compile(r"^\d")
_DOSE_FORM_RE = re.compile(
    r"\s+(?=(oral|chewable|sublingual|topical|injectable|injection|extended|delayed|metered|inhalation|"
    r"transdermal|vaginal|prefilled|ophthalmic|mucosal|pen|auto-injector|drug|intrauterine|granules|dry)\b)")

# Salt / qualifier words removed from the END of an ingredient name.
SALT_WORDS = {
    "hydrochloride", "hydrobromide", "sodium", "disodium", "potassium", "calcium",
    "maleate", "sulfate", "succinate", "tartrate", "bitartrate", "citrate", "besylate",
    "mesylate", "fumarate", "acetate", "phosphate", "bromide", "propionate",
    "dipropionate", "furoate", "valerate", "hyclate", "monohydrate", "medoxomil",
    "porcine", "modified", "macrocrystals", "(usp)", "usp",
}
# If stripping leaves only one of these, keep the original (e.g. "ferrous sulfate").
MINERAL_WORDS = {"sodium", "potassium", "calcium", "magnesium", "ferrous", "ferric", "zinc"}
# Components that are not drugs.
NON_INGREDIENTS = {"inert ingredients", "inert ingredient"}
# Biosimilar suffix ("trastuzumab-oysk" -> "trastuzumab").
_BIOSIMILAR_RE = re.compile(r"^([a-z]{6,})-[a-z]{4}$")


def normalize_name(name: str) -> str:
    words = name.replace(",", " ").split()
    words = [_BIOSIMILAR_RE.sub(r"\1", w) for w in words]
    stripped = list(words)
    while len(stripped) > 1 and stripped[-1] in SALT_WORDS:
        stripped.pop()
    if len(stripped) == 1 and stripped[0] in MINERAL_WORDS:
        stripped = words  # "ferrous sulfate", "calcium carbonate": the salt is the drug
    return " ".join(stripped)


def _strip_prefixes(s: str) -> str:
    changed = True
    while changed:
        changed = False
        for rx in _PREFIX_RES:
            new = rx.sub("", s)
            if new != s:
                s, changed = new, True
    return s


def _parse_component(comp: str) -> tuple[str | None, bool]:
    """'metformin hydrochloride 500 mg extended release oral tablet' -> ('metformin', True)."""
    tokens = comp.split()
    for i, tok in enumerate(tokens):
        if _NUM_TOKEN_RE.match(tok):
            name = " ".join(tokens[:i])
            return (normalize_name(name) if name else None), True
    # no strength at all: the name is the text before any dose-form word
    comp = _DOSE_FORM_RE.split(comp, maxsplit=1)[0].strip()
    return (normalize_name(comp) if comp else None), False


def _parse_simple(text: str) -> tuple[list[str], bool]:
    text = _strip_prefixes(text.strip())
    names, all_strength = [], True
    for comp in re.split(r"\s+/\s+", text):
        name, has_strength = _parse_component(comp.strip())
        all_strength &= has_strength
        if name and name not in NON_INGREDIENTS:
            names.append(name)
    return names, all_strength


def parse_ingredients(description: str | None) -> tuple[list[str], str]:
    if not description or not description.strip():
        return [], "failed"
    s = " ".join(_BRAND_RE.sub(" ", description.lower()).split())
    if s.startswith("{"):
        groups = _PACK_GROUP_RE.findall(s)
        if not groups:
            return [], "failed"
        names, clean = [], True
        for g in groups:
            n, c = _parse_simple(g)
            names += n
            clean &= c
    else:
        names, clean = _parse_simple(s)
    out = list(dict.fromkeys(n for n in names if n))  # dedupe, keep order
    if not out or any(not re.fullmatch(r"[a-z][a-z0-9 \-()]*", n) for n in out):
        return out, "failed"
    return out, ("ok" if clean else "no_strength")
