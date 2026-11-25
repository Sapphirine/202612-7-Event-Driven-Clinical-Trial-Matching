"""'At most N times' = not(atom with min_count N+1): three-valued results (no format change)."""
from __future__ import annotations

from ctm.match.evaluation import evaluate
from ctm.rules import parse_expr

T = "2026-01-01T00:00:00Z"


def at_most_two_bronchitis():
    return parse_expr({"type": "not", "item": {"type": "condition", "concept": "Acute bronchitis",
                                               "codes": ["SNOMED:10509002"], "state": "onset",
                                               "lookback_days": 365, "min_count": 3}})


def at_most_two_high_a1c():
    return parse_expr({"type": "not", "item": {"type": "lab", "concept": "HbA1c", "codes": ["LOINC:4548-4"],
                                               "select": "any", "min": 7, "unit": "%", "lookback_days": 365,
                                               "min_count": 3}})


def _episodes(f, n):
    ev = []
    for i in range(n):
        ev.append(f.onset(f"2025-0{i + 2}-01T00:00:00Z", code="10509002"))
        ev.append(f.resolved(f"2025-0{i + 2}-15T00:00:00Z", code="10509002"))
    return ev


def test_condition_count_closed_world(f):
    e = at_most_two_bronchitis()
    assert evaluate(e, f.state(), T).status == "met"                      # no episode: at most two holds
    assert evaluate(e, f.state(*_episodes(f, 2)), T).status == "met"
    assert evaluate(e, f.state(*_episodes(f, 3)), T).status == "not_met"


def test_lab_count_unknown_stays_unknown(f):
    e = at_most_two_high_a1c()
    assert evaluate(e, f.state(), T).status == "unknown"                  # no result: count unknown
    two = [f.obs("2025-03-01T00:00:00Z", 7.5), f.obs("2025-06-01T00:00:00Z", 8.0)]
    assert evaluate(e, f.state(*two), T).status == "met"
    three = two + [f.obs("2025-09-01T00:00:00Z", 7.2)]
    assert evaluate(e, f.state(*three), T).status == "not_met"
    # a result in another unit could be the third high value: the count is unknown, so is "at most two"
    odd = two + [f.obs("2025-09-01T00:00:00Z", 60, unit="mmol/mol")]
    assert evaluate(e, f.state(*odd), T).status == "unknown"
