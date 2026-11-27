"""Monthly counts of scripts/stream_compare_aggregate.py: pairs dropped at death leave in the month of the death."""

from __future__ import annotations

import importlib.util
from pathlib import Path

_P = Path(__file__).resolve().parents[2] / "scripts" / "stream_compare_aggregate.py"
spec = importlib.util.spec_from_file_location("stream_compare_aggregate", _P)
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

# two pairs become possible in January; one is ruled out in February; the patient of the other dies in March
# (its pair is dropped, no status-change row), but the row was last written with an April clock
CHANGES = [("2020-01", "possible", 2), ("2020-02", "possible", -1), ("2020-02", "ineligible", 1),
           ("2020-04", "ineligible", 0)]
REF = [{"cohort": "all", "month": mon, "eligible": "0", "possible": p, "ineligible": i}
       for mon, p, i in (("2020-01", "2", "0"), ("2020-02", "1", "1"), ("2020-03", "0", "1"),
                         ("2020-04", "0", "1"))]


def test_drop_in_death_month_matches():
    mine = m.monthly_counts(CHANGES + [("2020-03", "possible", 0)], [("2020-03", "possible", 1)])
    assert mine["2020-03"] == {"possible": 0, "ineligible": 1}
    out = m.month_compare(REF, mine)
    assert out["different"] == 0 and out["cells_compared"] == 12


def test_drop_at_row_clock_is_one_month_late():
    mine = m.monthly_counts(CHANGES + [("2020-03", "possible", 0)], [("2020-04", "possible", 1)])
    out = m.month_compare(REF, mine)
    assert out["cells"] == [["2020-03", "possible", 0, 1]]


def test_months_missing_in_stream_are_skipped():
    out = m.month_compare(REF, {"2020-01": {"possible": 2}})
    assert out["cells_compared"] == 3 and out["different"] == 0
