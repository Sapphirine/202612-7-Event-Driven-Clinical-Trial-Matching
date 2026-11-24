"""Split a ClinicalTrials.gov eligibility text into individual criteria.

Pure Python, standard library only (it runs inside Spark Python workers and on the host).

Main entry points
-----------------
``split_criteria(text)``          -> list of dicts (polarity, seq, text, heading, n_children, n_chars, text_hash)
``split_study(nct_id, text)``     -> same, plus ``criterion_id`` and ``nct_id``
``normalize_for_hash(text)``      -> the normalised string that ``text_hash`` is the sha1 of

Rules (see docs/results/01_registry.md for the measured failure cases)
---------------------------------------------------------------------
* One output row per *top-level* item. Nested sub-bullets, indented continuation lines and
  lazily wrapped lines stay inside their parent's text (children are joined with "; ").
* A heading line sets the polarity:
    - "Inclusion Criteria:", "Key inclusion criteria", "Inclusion criteria for parents:",
      the old PDQ cancer headings "DISEASE CHARACTERISTICS:", "PATIENT CHARACTERISTICS:",
      "PRIOR CONCURRENT THERAPY:" (requirements the patient must meet)  -> inclusion
    - "Exclusion Criteria:", "Non-inclusion criteria:", "Patients ... are excluded:" -> exclusion
    - text before any such heading, or a heading that names both            -> unknown
* Other short lines ending in ":" (e.g. "Hepatic:", "Cohort B:", "Patients must have:") are
  sub-headings: they are not rows, they go into the ``heading`` column. A sub-heading that
  stands right before a polarity heading (a cohort label) is kept as a prefix:
  "Part B > Inclusion Criteria".
* Exception: a lead-in that ends in ":" and asks for *one/any/at least one of the following*
  under inclusion/unknown polarity keeps the following list as its children (one row),
  because the list is a disjunction and meaningless when split.
* Plain prose with no bullets: one row per line (wrapped lines that clearly continue the
  previous line are joined). Long paragraphs are not split into sentences.
* Inline enumerations such as "2. Age 18-75. 3. ECOG 0-1. 4. ..." on one line are split when
  the numbers form a consecutive run.
* Rows whose whole text is a placeholder ("None", "N/A", "Not specified", ...) are dropped.
"""
from __future__ import annotations

import hashlib
import html
import re
import unicodedata
from dataclasses import dataclass, field

__all__ = ["split_criteria", "split_study", "normalize_for_hash", "text_hash", "POLARITY_ABBR"]

POLARITY_ABBR = {"inclusion": "inc", "exclusion": "exc", "unknown": "unk"}

# ----------------------------------------------------------------------------- cleaning

_MD_ESCAPE = re.compile(r"\\([\\`*_{}\[\]()#+\-.!<>|~=^&])")
_HTML_COMMENT = re.compile(r"<!--.*?-->", re.S)
_BR = re.compile(r"<br\s*/?>", re.I)
_WS = re.compile(r"\s+")


def _clean_raw(text: str) -> str:
    text = text.replace("\r\n", "\n").replace("\r", "\n").replace("\t", "    ")
    text = text.replace(" ", " ").replace(" ", "\n").replace(" ", "\n")
    text = _HTML_COMMENT.sub("", text)
    text = _BR.sub("\n", text)
    text = _MD_ESCAPE.sub(r"\1", text)
    if "&" in text:
        text = html.unescape(text)  # "&gt;", "&#39;" (some records carry escaped HTML entities)
    return text


def _squash(s: str) -> str:
    s = _WS.sub(" ", s).strip()
    # markdown emphasis that wraps the whole line
    # \uff1a = fullwidth colon
    s = re.sub(r"^(\*\*|__)(.+?)\1(\s*[:\uff1a])?$", lambda m: m.group(2) + (m.group(3) or ""), s)
    return s.strip()


_LEAD_JUNK = re.compile(r"^[\s*\-–—•·.,;:)\]\"'`_]+(?=\S)")
_TRAIL_JUNK = re.compile(r"(?<=\S)[\s\-–—*_`]+$")


def _tidy(s: str) -> str:
    """Drop stray marker characters left at the ends of an item ("- Pregnant", ") Age", "Other:--")."""
    s = _LEAD_JUNK.sub("", s)
    s = _TRAIL_JUNK.sub("", s)
    if s.count('"') == 1:
        s = s.replace('"', "")
    return s.strip()


# ----------------------------------------------------------------------------- bullets

_SYM = r"[*\-+•●○◦▪■□➢►✓✔–—·]"
_BULLET = re.compile(
    r"""^(?P<m>
        (?P<sym>""" + _SYM + r""")(?=\s|(?<=[•●▪■➢►✓✔])\S|(?<=-)[A-Z][a-z])
      | (?P<o>o)(?=\s)
      | (?P<num2>\(?\d{1,3}(?:\.\d{1,3})+\.?\)?)(?=\s)
      | (?P<num>\(?\d{1,3}[.)\uff0e\u3001]|\(\d{1,3}\)|\d{1,3}\s*-(?=\s))(?=\s|[^\W\d_])
      | (?P<roman>\(?(?:i|ii|iii|iv|v|vi|vii|viii|ix|x|xi|xii)[.)])(?=\s)
      | (?P<alpha>\(?[a-zA-Z][.)])(?=\s)
    )\s*(?P<t>.*)$""",
    re.X | re.I,
)
_DOUBLE_GLYPH = re.compile(r"^[•●▪■◦○]\s*")
# \uff0e = fullwidth full stop, \u3001 = ideographic comma (also in _BULLET's num branch and _INLINE_NUM)
_LEADING_NUM = re.compile(r"^(\d{1,3})[.)\uff0e\u3001]\s*(?=[^\W\d_])")


@dataclass
class _Bullet:
    family: str  # sym | num | num2 | alpha
    number: int | None
    text: str


def _match_bullet(s: str) -> _Bullet | None:
    m = _BULLET.match(s)
    if not m:
        return None
    if m.group("sym") or m.group("o"):
        fam = "sym"
    elif m.group("num2"):
        fam = "num2"
    elif m.group("num"):
        fam = "num"
    elif m.group("roman"):
        # "i." could be roman or a letter: both count as the "alpha" family
        fam = "alpha"
    else:
        fam = "alpha"
    if fam == "alpha" and m.group("alpha") and s[:1].isupper() and not re.match(r"^\(?[A-Z][.)]\s+\S", s):
        return None
    num = None
    if fam == "num":
        d = re.search(r"\d+", m.group("m"))
        num = int(d.group()) if d else None
    return _Bullet(fam, num, m.group("t"))


# ----------------------------------------------------------------------------- headings

_EXC_KW = re.compile(
    r"non[- ]?inclus|exclus(?:ion|ión|ão)|\bexclu(?:de|ded|ding)\b|ineligib|not eligible|ausschluss|"
    # Chinese: "exclude", "not included", "not enrolled", "except"
    r"\u6392\u9664|\u4e0d\u7eb3\u5165|\u4e0d\u5165\u9009|\u9664\u5916",
    re.I,
)
_INC_KW = re.compile(
    r"inclus(?:ion|ión|ão)|\binclu(?:de|ded)\b|eligib|einschluss|"
    # Chinese: "include", "enrol", "enrolment criteria"
    r"\u7eb3\u5165|\u5165\u9009|\u5165\u7ec4\u6807\u51c6",
    re.I,
)
_STRONG_NOUN = re.compile(
    r"inclusion|exclusion|eligibility|ineligibility|einschluss|ausschluss|inclusión|exclusión|"
    r"inclusão|exclusão|"
    # Chinese: "include", "enrol", "exclude", "enrolment"
    r"\u7eb3\u5165|\u5165\u9009|\u6392\u9664|\u5165\u7ec4",
    re.I,
)
_PDQ = re.compile(r"^(disease characteristics|patient characteristics|prior concurrent therapy)\b", re.I)
_NOCOLON_HEAD = re.compile(
    r"^(?:(?:key|main|major|general|additional|other|specific|study|subject|patient|participant|"
    r"principal|basic|primary|secondary)s?\s+){0,3}"
    r"(?:inclusion|exclusion|non[- ]?inclusion|eligibility|ineligibility)"
    r"(?:\s*(?:and|/|&)\s*(?:inclusion|exclusion))?"
    r"(?:\s+(?:criteria|criterion|criterias|requirements?))?"
    r"(?:\s+(?:for|in|of)\s+.{1,60})?"
    # Chinese: "<enrolment | inclusion | exclusion | enrolment | non-inclusion> criteria"
    r"|(?:\u5165\u9009|\u7eb3\u5165|\u6392\u9664|\u5165\u7ec4|\u4e0d\u7eb3\u5165)\u6807\u51c6"
    r"|crit[eè]res? d['’](?:in|ex)clusion|criterios? de (?:in|ex)clusi[oó]n"
    r"|(?:ein|aus)schlusskriterien",
    re.I,
)
_COHORT = re.compile(
    r"\b(?:cohorts?|parts?|groups?|arms?|sub-?stud(?:y|ies)|stages?|phases?|modules?|segments?|periods?|"
    r"healthy (?:volunteers|subjects|controls|participants)|controls?|population)\b",
    re.I,
)
_DISJ = re.compile(
    r"\b(?:(?:at least|any|only)\s+(?:one|1)\s+of|one of|any of|either|one or more of|1 or more of)\b"
    r"|(?:≥|>=)\s*1\s+of\b",
    re.I,
)


def _polarity_of(head: str) -> str | None:
    if _PDQ.match(head):
        return "inclusion"
    exc = bool(_EXC_KW.search(head))
    inc = bool(_INC_KW.search(head))
    if exc and re.search(r"non[- ]?inclus", head, re.I):
        return "exclusion"
    if exc and inc:
        # "Inclusion and exclusion criteria", "Inclusion/Exclusion"
        if _STRONG_NOUN.search(head) and re.search(r"inclus\w*\s*(?:and|/|&|or)\s*exclus|exclus\w*\s*(?:and|/|&|or)\s*inclus", head, re.I):
            return "unknown"
        # "Patients eligible for inclusion will be excluded if" -> trust the first strong noun
        m = _STRONG_NOUN.search(head)
        if m:
            return "exclusion" if _EXC_KW.match(head, m.start()) else "inclusion"
        return "exclusion"
    if exc:
        return "exclusion"
    if inc:
        return "inclusion"
    return None


def _strong_heading(content: str, is_bullet: bool):
    """Return (polarity, heading, rest) if the line is a polarity heading, else None."""
    t = content.strip().strip("*_#").strip()
    if not t:
        return None
    m = re.match(r"^(.{1,160}?)\s*[:\uff1a]\s*(.*)$", t)  # \uff1a = fullwidth colon
    if m:
        head, rest = m.group(1).strip(" -–—*"), m.group(2).strip()
        pol = _polarity_of(head)
        if pol is None:
            return None
        nwords = len(head.split())
        has_noun = bool(_STRONG_NOUN.search(head)) or bool(_PDQ.match(head))
        if has_noun and re.search(r"criteri|requirement|\b(?:inclusion|exclusion|eligibility)\s*$", head, re.I) or _PDQ.match(head):
            if nwords <= 15:
                return pol, head, rest
            return None
        if has_noun and nwords <= 4:
            return pol, head, rest
        # verb forms ("Patients will be excluded if they have:") only as a bare lead-in line
        if not rest and not is_bullet and nwords <= 15:
            return pol, head, rest
        return None
    head = t.rstrip(" .-–—")
    if _NOCOLON_HEAD.fullmatch(head):
        pol = _polarity_of(head)
        if pol:
            return pol, head, ""
    return None


# ----------------------------------------------------------------------------- pass 1


@dataclass
class _Item:
    text: str
    indent: int
    family: str  # sym | num | num2 | alpha | prose
    number: int | None
    pieces: list = field(default_factory=list)
    n_children: int = 0
    last_line: str = ""
    from_heading: bool = False  # text that followed "Inclusion Criteria:" on the same line
    flat_list: bool = False  # item written as "* • text" (see _pass1)
    flat_indent: int | None = None

    def __post_init__(self):
        self.text = _tidy(self.text)
        self.pieces = [self.text]
        self.last_line = self.text

    @property
    def is_bullet(self) -> bool:
        return self.family != "prose"

    def add_cont(self, s: str) -> None:
        self.pieces.append(" " + s)
        self.last_line = s

    def add_child(self, s: str) -> None:
        joined = "".join(self.pieces).rstrip()
        sep = " " if (not joined or joined[-1] in ":;,.(") else "; "
        self.pieces.append(sep + s)
        self.n_children += 1
        self.last_line = s

    def full(self) -> str:
        return _squash("".join(self.pieces))

    def own(self) -> str:
        return _squash(self.pieces[0])


_CONT_END = re.compile(r"(?:[,(\-/&]|\b(?:and|or|of|with|the|to|in|a|an|for|by|at|than|from|if)\s*)$", re.I)


def _is_soft_continuation(prev: str, s: str) -> bool:
    if not prev:
        return False
    # \u3002 = ideographic full stop, \uff1b = fullwidth semicolon
    if prev.rstrip().endswith((".", ";", ":", "!", "?", "\u3002", "\uff1b")):
        return False
    return s[:1].islower() or bool(_CONT_END.search(prev))


def _pass1(text: str):
    events: list = []
    cur: _Item | None = None
    top_indent: int | None = None
    top_family: str | None = None
    prev_blank = True

    def close():
        nonlocal cur
        if cur is not None:
            events.append(("I", cur))
            cur = None

    for raw_line in _clean_raw(text).split("\n"):
        if not raw_line.strip():
            prev_blank = True
            continue
        indent = len(raw_line) - len(raw_line.lstrip(" "))
        s = _squash(raw_line)
        if not s:
            prev_blank = True
            continue
        b = _match_bullet(s)
        content = _squash(b.text) if b else s

        sh = _strong_heading(content, b is not None)
        if sh and not (b and sh[2] and not re.search(r"criteri", sh[1], re.I)):
            pol, head, rest = sh
            close()
            events.append(("H", pol, head))
            top_indent, top_family = None, None
            if rest:
                cur = _Item(rest, indent, "prose", None)
                cur.from_heading = True
                top_indent = indent
            prev_blank = False
            continue

        if b is not None:
            if not content:
                prev_blank = False
                continue
            fam = b.family
            is_child = False
            if cur is not None and top_indent is not None:
                if indent > top_indent:
                    is_child = True
                elif indent == top_indent and cur.is_bullet:
                    if fam == "num2" and top_family == "num":
                        is_child = True
                    elif fam == "alpha" and top_family in ("num", "sym") and (
                        cur.n_children > 0 or cur.full().endswith(":")
                    ):
                        is_child = True
            elif cur is not None and not cur.is_bullet and cur.full().endswith(":") and indent >= cur.indent:
                is_child = True
            if is_child and cur.flat_list and (cur.flat_indent is None or indent <= cur.flat_indent):
                # "* • first item" followed by indented "* second item" ...: the registry's markdown
                # nested a flat list under its first item; treat the children as siblings
                flat_indent = indent
                close()
                cur = _Item(_DOUBLE_GLYPH.sub("", content), indent, fam, b.number)
                cur.flat_list, cur.flat_indent = True, flat_indent
            elif is_child:
                if cur.flat_list and cur.flat_indent is None:
                    cur.flat_indent = indent
                cur.add_child(content)
            else:
                close()
                num = b.number
                flat = False
                if fam == "sym":
                    # "* 1. text" / "- 1. text": the number is the real item number
                    m = _LEADING_NUM.match(content)
                    if m:
                        num, content = int(m.group(1)), content[m.end():]
                    if _DOUBLE_GLYPH.match(content):
                        content, flat = _DOUBLE_GLYPH.sub("", content), True
                cur = _Item(content, indent, fam, num)
                cur.flat_list = flat
                if top_indent is None or indent <= top_indent:
                    top_indent, top_family = indent, fam
            prev_blank = False
            continue

        # ---- plain line
        if cur is not None and top_indent is not None and indent > top_indent and cur.is_bullet:
            cur.add_cont(s)
        elif cur is not None and not prev_blank and cur.is_bullet:
            cur.add_cont(s)  # lazy continuation of a bullet
        elif cur is not None and not prev_blank and not cur.is_bullet and _is_soft_continuation(cur.last_line, s):
            cur.add_cont(s)
        elif _tidy(s).endswith((":", "\uff1a")) and len(s) <= 300:  # \uff1a = fullwidth colon
            close()
            events.append(("W", _tidy(s).rstrip(":\uff1a ").strip()))
            top_indent, top_family = None, None
        else:
            close()
            cur = _Item(s, indent, "prose", None)
            if top_indent is None or indent <= top_indent:
                top_indent, top_family = indent, "prose"
        prev_blank = False
    close()
    return events


# ----------------------------------------------------------------------------- inline enumerations

_INLINE_NUM = re.compile(r"(?:(?<=\s)|(?<=[.;:,)]))(\d{1,2})[.)\uff0e\u3001]\s*(?=[^\W\d_]|\()")


def _split_inline(text: str, own: int | None) -> list[str]:
    cands = [(int(m.group(1)), m.start(), m.end()) for m in _INLINE_NUM.finditer(text)]
    if not cands:
        return [text]
    start_num = own + 1 if own is not None else 1
    run, want = [], start_num
    for n, s, e in cands:
        if n == want and s > 0:
            run.append((s, e))
            want += 1
    if own is not None:
        if len(run) < 1:
            return [text]
    else:
        if len(run) < 2:
            return [text]
        prefix = text[: run[0][0]].strip()
        if prefix.endswith((":", "\uff1a")):  # \uff1a = fullwidth colon
            return [text]
    pieces, prev = [], 0
    for s, e in run:
        pieces.append(text[prev:s])
        prev = e
    pieces.append(text[prev:])
    return [p for p in (_squash(x) for x in pieces) if p]


# ----------------------------------------------------------------------------- pass 2

_JUNK = {
    "", "none", "na", "n a", "not applicable", "nil", "nothing", "not specified", "none specified",
    "no", "none known", "no exclusion criteria", "no inclusion criteria", "no criteria",
    "no eligibility criteria", "see above", "tbd", "unknown", "\u65e0", "none noted", "not available",  # \u65e0 = Chinese "none"
}


def _is_junk(t: str) -> bool:
    return normalize_for_hash(t) in _JUNK


def _rows_from_events(events):
    out = []  # (polarity, heading, text, n_children)
    polarity = "unknown"
    group = section = sub = None
    last_weak, items_since_weak = None, 0
    items_since_h = 0

    def heading():
        parts = [p for p in (group, section, sub) if p]
        return " > ".join(parts) if parts else None

    def emit(item: _Item):
        nonlocal items_since_weak, items_since_h
        items_since_weak += 1
        items_since_h += 1
        own = item.own()
        rest = "".join(item.pieces[1:])
        pieces = _split_inline(own, item.number)
        if len(pieces) > 1:
            for p in pieces[:-1]:
                out.append((polarity, heading(), p, 0))
            pieces = [_squash(pieces[-1] + rest)]
        else:
            pieces = [item.full()]
        out.append((polarity, heading(), pieces[0], item.n_children))

    def absorb(lead_text: str, j: int, lead_children: int = 0):
        """Merge the bullet items after a disjunctive lead-in into one row; returns new index."""
        merged = _Item(lead_text, 0, "sym", None)
        merged.n_children = lead_children
        while j < len(events) and events[j][0] == "I" and events[j][1].is_bullet:
            it = events[j][1]
            merged.add_child(it.full())
            merged.n_children += it.n_children
            j += 1
        emit(merged)
        return j

    i = 0
    while i < len(events):
        ev = events[i]
        if ev[0] == "H":
            if last_weak is not None and items_since_weak == 0:
                group = last_weak
            polarity, section, sub = ev[1], ev[2], None
            items_since_h = 0
            last_weak = None
            i += 1
            continue
        if ev[0] == "W":
            text = ev[1]
            nxt = events[i + 1] if i + 1 < len(events) else None
            if _DISJ.search(text) and polarity != "exclusion" and nxt is not None and nxt[0] == "I" and nxt[1].is_bullet:
                i = absorb(text + ":", i + 1)
                continue
            sub, last_weak, items_since_weak = text, text, 0
            i += 1
            continue
        item: _Item = ev[1]
        nxt = events[i + 1] if i + 1 < len(events) else None
        full = item.full()
        if (
            item.is_bullet
            and item.n_children == 0
            and full.endswith((":", "\uff1a"))  # \uff1a = fullwidth colon
            and nxt is not None
            and nxt[0] == "I"
        ):
            if _DISJ.search(full) and polarity != "exclusion" and nxt[1].is_bullet:
                i = absorb(full, i + 1)
                continue
            sub = full.rstrip(":\uff1a ").strip()
            last_weak, items_since_weak = sub, 0
            i += 1
            continue
        if (
            not item.is_bullet
            and not item.from_heading
            and item.n_children == 0
            and nxt is not None
            and nxt[0] == "H"
            and len(full) <= 80
            and not full.endswith((".", ";", "\u3002"))  # \u3002 = ideographic full stop
            and (section is None or items_since_h > 0)
            and (_COHORT.search(full) or nxt[1] == "inclusion")
        ):
            # a short label right before a polarity heading: a cohort / part name
            sub = full.rstrip(":\uff1a ").strip()
            last_weak, items_since_weak = sub, 0
            i += 1
            continue
        emit(item)
        i += 1
    return out


# ----------------------------------------------------------------------------- public API

_PUNCT = re.compile(r"[^\w\s<>=%+]")
_OPS = re.compile(r"\s*([<>=]+|%|\+)\s*")


def normalize_for_hash(text: str) -> str:
    """Lower-case, NFKC, comparison signs kept (≥ -> >=), other punctuation -> space, single spaces."""
    t = unicodedata.normalize("NFKC", text or "").lower()
    t = t.replace("≥", ">=").replace("≤", "<=").replace("⩾", ">=").replace("⩽", "<=").replace("≧", ">=").replace("≦", "<=")
    t = _PUNCT.sub(" ", t).replace("_", " ")
    t = _OPS.sub(r" \1 ", t)
    return _WS.sub(" ", t).strip()


def text_hash(text: str) -> str:
    return hashlib.sha1(normalize_for_hash(text).encode("utf-8")).hexdigest()


def split_criteria(text: str | None) -> list[dict]:
    """Split one eligibility text. Returns rows in document order with 1-based seq per polarity."""
    if not text or not text.strip():
        return []
    rows = []
    counters = {"inclusion": 0, "exclusion": 0, "unknown": 0}
    for polarity, heading, t, n_children in _rows_from_events(_pass1(text)):
        t = _tidy(_squash(t)).strip(" ;")
        if _is_junk(t):
            continue
        counters[polarity] += 1
        rows.append({
            "polarity": polarity,
            "seq": counters[polarity],
            "text": t,
            "heading": heading,
            "n_children": n_children,
            "n_chars": len(t),
            "text_hash": text_hash(t),
        })
    return rows


def split_study(nct_id: str, text: str | None) -> list[dict]:
    rows = split_criteria(text)
    for r in rows:
        r["criterion_id"] = f"{nct_id}:{POLARITY_ABBR[r['polarity']]}:{r['seq']}"
        r["nct_id"] = nct_id
    return rows
