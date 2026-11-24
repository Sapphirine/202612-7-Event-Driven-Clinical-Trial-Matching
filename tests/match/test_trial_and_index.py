"""Trial-level status table and the dependency index."""

from __future__ import annotations

import pytest

from ctm.match import ELIGIBLE, INELIGIBLE, MET, NOT_MET, POSSIBLE, UNKNOWN, DependencyIndex, trial_status
from ctm.rules import parse_criterion


def crit(cid, status="rule", expr=None, **kw):
    rec = {"criterion_id": cid, "text": "t", "status": status, **kw}
    if status == "rule":
        rec["expr"] = expr or {"type": "sex", "value": "F"}
    return parse_criterion(rec)


INC = crit("NCT00000001:inc:1")
EXC = crit("NCT00000001:exc:1")
UNK = crit("NCT00000001:unk:1")
NP = crit("NCT00000001:inc:2", status="not_patient")
TXT = crit("NCT00000001:inc:3", status="text")
UNOBS = crit("NCT00000001:exc:2", status="unobservable")


@pytest.mark.parametrize("pairs,status,failed,pending", [
    ([(INC, MET), (EXC, NOT_MET)], ELIGIBLE, 0, 0),
    ([(INC, NOT_MET), (EXC, NOT_MET)], INELIGIBLE, 1, 0),
    ([(INC, MET), (EXC, MET)], INELIGIBLE, 1, 0),
    ([(INC, UNKNOWN), (EXC, NOT_MET)], POSSIBLE, 0, 1),
    ([(INC, MET), (EXC, UNKNOWN)], POSSIBLE, 0, 1),
    ([(INC, NOT_MET), (EXC, UNKNOWN)], INELIGIBLE, 1, 1),
    ([(INC, MET), (UNK, MET)], POSSIBLE, 0, 1),  # unknown polarity always pending
    ([(INC, MET), (UNK, NOT_MET)], POSSIBLE, 0, 1),
    ([(INC, MET), (NP, UNKNOWN)], ELIGIBLE, 0, 0),  # not_patient ignored
    ([(INC, MET), (TXT, UNKNOWN)], POSSIBLE, 0, 1),  # unjudged text pending
    ([(INC, MET), (TXT, MET)], ELIGIBLE, 0, 0),  # judged text counts
    ([(INC, MET), (UNOBS, UNKNOWN)], POSSIBLE, 0, 1),
    ([], ELIGIBLE, 0, 0),
])
def test_trial_status_table(pairs, status, failed, pending):
    ts = trial_status(pairs)
    assert (ts.status, ts.failed, ts.pending, ts.blocking) == (status, failed, pending, failed + pending)


def test_deceased_is_ineligible():
    ts = trial_status([(INC, MET), (EXC, NOT_MET)], deceased=True)
    assert ts.status == INELIGIBLE and ts.deceased and ts.blocking == 0
    assert ts.to_dict()["status"] == INELIGIBLE


def test_index_exact_prefix_wildcard():
    a = crit("NCT00000001:inc:1", expr={"type": "lab", "concept": "a", "codes": ["LOINC:4548-4"]})
    b = crit("NCT00000002:exc:1", expr={"type": "and", "items": [
        {"type": "age", "min": 18}, {"type": "medication", "concept": "m", "codes": ["RXNORM:1", "RXNORM:2"]}]})
    c = crit("NCT00000002:inc:1", status="text", text_depends_on=["cond:*", "lab:LOINC:*"])
    d = crit("NCT00000003:inc:1", status="text")  # default "*"
    e = crit("NCT00000003:inc:2", status="unobservable")
    idx = DependencyIndex([a, b, c, d, e])
    assert idx.lookup("lab:LOINC:4548-4") == {a.criterion_id, c.criterion_id, d.criterion_id}
    assert idx.lookup("lab:SNOMED:1") == {d.criterion_id}
    assert idx.lookup("med:RXNORM:2") == {b.criterion_id, d.criterion_id}
    assert idx.lookup("cond:SNOMED:44054006") == {c.criterion_id, d.criterion_id}
    assert idx.lookup("demo:age") == {b.criterion_id, d.criterion_id}
    assert idx.lookup("demo:death") == {d.criterion_id}
    assert idx.trials_for_key("med:RXNORM:1") == {"NCT00000002", "NCT00000003"}
    assert idx.trials == ["NCT00000001", "NCT00000002", "NCT00000003"]
    assert idx.criteria_of("NCT00000003") == [d.criterion_id, e.criterion_id]
    assert idx.keys_of(b.criterion_id) == ("demo:age", "med:RXNORM:1", "med:RXNORM:2")
    s = idx.stats()
    assert s["criteria"] == 5 and s["trials"] == 3 and s["wildcard_criteria"] == 1 and s["prefix_patterns"] == 2

    idx.remove_trial("NCT00000003")
    assert idx.lookup("lab:SNOMED:1") == set()
    assert "NCT00000003" not in idx.by_trial
    # re-adding a criterion with the same id replaces it
    a2 = crit("NCT00000001:inc:1", expr={"type": "lab", "concept": "a", "codes": ["LOINC:2"]})
    idx.add(a2)
    assert idx.lookup("lab:LOINC:4548-4") == {c.criterion_id}
    assert idx.lookup("lab:LOINC:2") == {a2.criterion_id, c.criterion_id}
    assert idx.criteria_of("NCT00000001") == [a2.criterion_id]
