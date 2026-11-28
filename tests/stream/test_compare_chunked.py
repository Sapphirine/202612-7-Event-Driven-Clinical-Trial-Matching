"""The bounded (chunked) path of scripts/stream_compare.py against the old in-memory path.

Nothing here needs PostgreSQL: the stream side of the script is replaced by rows held in the test.
"""

from __future__ import annotations

import copy
import importlib.util
import json
import random
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ctm.stream import compare

_P = Path(__file__).resolve().parents[2] / "scripts" / "stream_compare.py"
spec = importlib.util.spec_from_file_location("stream_compare_under_test", _P)
sc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sc)

STATUSES = ("possible", "ineligible", "eligible")


def _rows(n_patients=12, seed=3):
    """Status-change chains of several pairs per patient, with same-second loops and same-day to_confirm changes."""
    rnd = random.Random(seed)
    out = []
    for p in range(n_patients):
        pid = f"p{p:03d}"
        for t in range(rnd.randint(1, 4)):
            nct = f"NCT{t:08d}"
            st, bl, ts = None, None, 1_000_000 + rnd.randint(0, 50) * 86400
            for k in range(rnd.randint(1, 6)):
                to, tb = rnd.choice(STATUSES), rnd.randint(0, 4)
                out.append({"patient_id": pid, "nct_id": nct, "ts": ts, "from_status": st, "to_status": to,
                            "from_blocking": bl, "to_blocking": tb, "trigger": rnd.choice(("event", "timer", "answer")),
                            "criteria": rnd.choice(("c1", "c1|c2", "c2|c2", None)), "event_id": f"e{p}-{t}-{k}",
                            "event_kind": "observation", "event_code": "x", "to_confirm": rnd.randint(0, 3)})
                st, bl = to, tb
                ts += rnd.choice((0, 0, 3600, 86400 * 3))
    return out


def _chunked(off, st, max_rows):
    w = Counter(r["patient_id"] for r in off) + Counter(r["patient_id"] for r in st)
    acc = compare.ChunkedCompare()
    for ch in sc.plan_chunks(w, max_rows):
        keep = set(ch)
        acc.add([r for r in off if r["patient_id"] in keep], [r for r in st if r["patient_id"] in keep])
    return acc


@pytest.mark.parametrize("max_rows", [1, 7, 40, 10_000])
def test_chunks_add_up_to_one_comparison(max_rows):
    off = _rows()
    st = copy.deepcopy(off)
    random.Random(1).shuffle(st)
    for r in st[::5]:  # stream records to_confirm right after each change: other values, explained or not
        r["to_confirm"] += 1
    whole = compare.compare_all(off, st, None, None)
    rep = _chunked(off, st, max_rows).report(None, None)
    for k in ("status_changes", "final_pairs"):
        a = {kk: v for kk, v in whole[k].items() if not kk.startswith("example")}
        b = {kk: v for kk, v in rep[k].items() if not kk.startswith("example")}
        assert a == b
    tc_w, tc_c = whole["to_confirm"], rep["to_confirm"]
    assert tc_w["rows_with_other_to_confirm"] == tc_c["rows_with_other_to_confirm"] > 0
    assert tc_w["explained_by_same_day_changes"] == tc_c["explained_by_same_day_changes"]
    assert rep["identical"] and whole["identical"]


def test_perturbed_row_is_found():
    off = _rows()
    st = copy.deepcopy(off)
    victim = st[17]
    victim["to_status"] = "eligible" if victim["to_status"] != "eligible" else "possible"
    st.append({**st[3], "event_id": "extra"})  # one extra change on the stream side
    rep = _chunked(off, st, 25).report(None, None)
    s = rep["status_changes"]
    assert (s["only_offline"], s["only_stream"]) == (1, 2)
    assert not s["identical"] and not rep["identical"]
    assert any(e[0] == victim["patient_id"] and e[4] == victim["to_status"] for e in s["examples_only_stream"])
    whole = compare.compare_all(off, st, None, None)
    assert rep["final_pairs"]["different"] == whole["final_pairs"]["different"]


def test_plan_chunks_bounds_rows_and_keeps_every_patient():
    w = {f"p{i}": n for i, n in enumerate([5, 1, 30, 2, 2, 9, 0, 4])}
    ch = sc.plan_chunks(w, 10)
    assert sorted(p for c in ch for p in c) == sorted(w)
    for c in ch:
        assert sum(w[p] for p in c) <= 10 or len(c) == 1  # a patient above the limit is a chunk alone
    assert ["p2"] in ch


def test_add_picture_and_pair_table():
    a = {"candidates": 2, "final_status": {"possible": 2}}
    sc.add_picture(a, {"candidates": 3, "final_status": {"possible": 1, "eligible": 2}})
    assert a == {"candidates": 5, "final_status": {"possible": 3, "eligible": 2}}
    pt = sc.PairTable()
    pt.add({("p", "N1"): ("possible", 2), ("p", "N2"): ("eligible", 0)},
           [{"patient_id": "p", "nct_id": "N1", "status": "possible", "blocking": 2}])
    r = pt.report()
    assert (r["missing"], r["status_differs"], r["identical"]) == (1, 0, False)


# ---------------------------------------------------------------------------- the script, both paths
class _FakeCur:
    def __init__(self, n):
        self.n = n

    def fetchone(self):
        return {"n": self.n}


class _FakeConn:
    def __init__(self, n):
        self.n = n

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def cursor(self):
        return self

    def execute(self, *a, **k):
        return _FakeCur(self.n)


def _pairs_from(rows):
    fin = compare.final_pairs(rows)
    return [{"patient_id": p, "nct_id": n, "status": s, "blocking": b, "to_confirm": 1, "tracked": True,
             "breakdown": ({"text": b} if b else {})} for (p, n), (s, b) in fin.items()]


def _picture_offline(pairs):
    return sc.candidate_picture(pairs)


@pytest.fixture
def run_script(tmp_path, monkeypatch):
    def run(off, st, *extra):
        ref = tmp_path / "ref"
        ref.mkdir(exist_ok=True)
        t = pa.Table.from_pylist([{k: r[k] for k in sc.OFFLINE_COLS} for r in off])
        pq.write_table(t, str(ref / "status_changes.parquet"), row_group_size=17)  # many row groups
        pairs = _pairs_from(st)
        (ref / "metrics.json").write_text(json.dumps({"eligibility": {"all": _picture_offline(_pairs_from(off))}}))
        ids = sorted({r["patient_id"] for r in off} | {r["patient_id"] for r in st})
        (tmp_path / "ids.txt").write_text("\n".join(ids) + "\n")

        def rows(cur, schema, init_schema, pids):
            keep = None if pids is None else set(pids)
            return ([dict(r) for r in st if keep is None or r["patient_id"] in keep],
                    [dict(p) for p in pairs if keep is None or p["patient_id"] in keep])

        monkeypatch.setattr(sc, "_connect", lambda: _FakeConn(len(st)))
        monkeypatch.setattr(sc, "read_stream_rows", rows)
        monkeypatch.setattr(sc, "read_counters_extra", lambda cur, s, i: (Counter(), {"batches": 1}))
        monkeypatch.setattr(sc, "read_stream", lambda s, i=None: (rows(None, s, i, None)[0], Counter(),
                                                                  rows(None, s, i, None)[1], {"batches": 1}))
        monkeypatch.setattr(sc, "stream_patient_rows",
                            lambda cur, s, i: Counter(r["patient_id"] for r in st) + Counter(p["patient_id"] for p in pairs))
        out = tmp_path / f"rep{len(list(tmp_path.glob('rep*')))}.json"
        rc = sc.main(["--schema", "x", "--reference", str(ref), "--out", str(out), "--patients-file",
                      str(tmp_path / "ids.txt"), "--max-gb", "0", *extra])
        return rc, json.loads(out.read_text())
    return run


def test_script_chunked_equals_in_memory(run_script):
    off = _rows(20, seed=5)
    st = copy.deepcopy(off)
    random.Random(2).shuffle(st)
    rc1, a = run_script(off, st, "--in-memory")
    rc2, b = run_script(off, st, "--chunk-rows", "30")
    assert rc1 == rc2 == 0 and a["identical"] and b["identical"]
    assert b["run"]["chunks"] > 3
    for k in ("status_changes", "final_pairs", "to_confirm", "candidate_picture", "pair_status_table"):
        assert a[k] == b[k], k
    assert "counters" not in b and "not compared" in b["counters_not_compared"]


def test_script_detects_a_perturbed_row(run_script):
    off = _rows(20, seed=5)
    st = copy.deepcopy(off)
    st[11]["to_blocking"] = (st[11]["to_blocking"] or 0) + 7
    rc, rep = run_script(off, st, "--chunk-rows", "30")
    assert rc == 1 and not rep["identical"]
    assert rep["status_changes"]["only_offline"] == 1 and rep["status_changes"]["only_stream"] == 1
    assert rep["status_changes"]["examples_only_stream"][0][6] == st[11]["to_blocking"]


def test_in_memory_path_refuses_large_inputs(run_script):
    off = _rows(5)
    with pytest.raises(SystemExit, match="refused"):
        run_script(off, copy.deepcopy(off), "--in-memory", "--in-memory-max-rows", "10")
