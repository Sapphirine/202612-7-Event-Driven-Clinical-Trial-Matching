"""Plain-English rendering of a rule-format-v1 expression (for the second look and the report).

Codes are not shown, only the concept names, so a reviewer judges meaning.
"""
from __future__ import annotations


def _days(n: int) -> str:
    if n % 365 == 0:
        y = n // 365
        return f"{y} year{'s' if y > 1 else ''}"
    if n % 30 == 0:
        m = n // 30
        return f"{m} month{'s' if m > 1 else ''}"
    if n % 7 == 0:
        w = n // 7
        return f"{w} week{'s' if w > 1 else ''}"
    return f"{n} days"


def _num(x) -> str:
    return f"{x:g}" if isinstance(x, float) else str(x)


def render(e: dict) -> str:
    t = e.get("type")
    if t in ("and", "or"):
        parts = [render(c) for c in e["items"]]
        if len(parts) == 1:
            return parts[0]
        return "(" + f" {t.upper()} ".join(parts) + ")"
    if t == "not":
        return f"NOT [{render(e['item'])}]"
    if t == "age":
        lo, hi = e.get("min"), e.get("max")
        if lo is not None and hi is not None:
            return f"age {lo} to {hi} years (inclusive)"
        if lo is not None:
            return f"age {lo} years or older"
        return f"age {hi} years or younger"
    if t == "sex":
        return "sex is female" if e["value"] == "F" else "sex is male"
    c = e.get("concept", "?")
    if t == "condition":
        st = e.get("state", "active")
        if st == "active":
            s = f"currently has {c}"
            if e.get("min_duration_days"):
                s += f" for at least {_days(e['min_duration_days'])}"
            return s
        if st == "ever":
            return f"has had {c} " + (f"at some time in the last {_days(e['lookback_days'])}"
                                      if e.get("lookback_days") else "at any time")
        return f"newly diagnosed with {c} in the last {_days(e['lookback_days'])}"
    if t == "medication":
        st = e.get("state", "current")
        if st == "current":
            s = f"currently takes {c}"
            if e.get("min_duration_days"):
                s += f" for at least {_days(e['min_duration_days'])}"
            return s
        if st == "ever":
            return f"has taken {c} " + (f"at some time in the last {_days(e['lookback_days'])}"
                                        if e.get("lookback_days") else "at any time")
        return f"started {c} in the last {_days(e['lookback_days'])}"
    if t == "procedure":
        return f"had procedure {c} " + (f"in the last {_days(e['lookback_days'])}" if e.get("lookback_days")
                                        else "at any time")
    if t == "lab":
        sel = e.get("select", "latest")
        win = f" in the last {_days(e['lookback_days'])}" if e.get("lookback_days") else ""
        which = {"latest": "the most recent", "any": "any", "min": "the lowest", "max": "the highest"}[sel]
        unit = (e.get("unit") or [""])[0]
        if e.get("text_in"):
            vals = " or ".join(f'"{v}"' for v in e["text_in"])
            return f"{which} {c} result{win} is {vals}"
        lo, hi = e.get("min"), e.get("max")
        if lo is None and hi is None:
            return f"has a {c} result{win}"
        if lo is not None and hi is not None:
            test = f"between {_num(lo)} and {_num(hi)} {unit} (inclusive)"
        elif lo is not None:
            test = f">= {_num(lo)} {unit}"
        else:
            test = f"<= {_num(hi)} {unit}"
        return f"{which} {c} value{win} is {test}"
    return str(e)
