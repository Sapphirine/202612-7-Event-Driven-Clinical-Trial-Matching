"""The "How it works" helpers (no database) and, when PostgreSQL is reachable, /api/explain, /api/batch_flow
and /api/patients/{pid}/timeline against the real schema (read-only)."""

from __future__ import annotations

import os
import re
from pathlib import Path

import pytest

from ctm.api import explain as E

LAB = {"type": "lab", "system": "LOINC", "code": "4548-4", "min": 7}
AGE = {"type": "age", "max": 49}
RULES = {"T:inc:1": {"expr": LAB}, "T:inc:2": {"expr": AGE}, "T:inc:3": {"expr": {"type": "cond", "code": "x"}}}


def test_key_label():
    assert E.key_label("lab:LOINC:4548-4") == "lab or observation, LOINC 4548-4"
    assert E.key_label("demo:age") == "age (changes with time)"
    assert E.key_label("cond:*") == "any diagnosis"
    assert E.key_label("cond:SNOMED:*") == "any diagnosis coded in SNOMED"


def test_event_score_prefers_one_lab_threshold():
    lab = {"criteria": "T:inc:1", "value_num": 8.1, "event_code": "LOINC:4548-4", "died": False}
    other = {"criteria": "T:inc:3", "value_num": None, "event_code": "SNOMED:1", "died": False}
    two = {"criteria": "T:inc:1|T:inc:3"}
    assert E.score_event_row(lab, RULES) > E.score_event_row(other, RULES)
    assert E.score_event_row(two, RULES) == (0,)
    assert E._pick([other, lab, two], lambda r: E.score_event_row(r, RULES)) is lab


def test_timer_score_prefers_age():
    age = {"criteria": "T:inc:2", "died": False}
    lab = {"criteria": "T:inc:1", "died": False}
    assert E.score_timer_row(age, RULES) > E.score_timer_row(lab, RULES)
    assert E._pick([], lambda r: E.score_timer_row(r, RULES)) is None
    assert E._pick([{"criteria": ""}], lambda r: E.score_timer_row(r, RULES)) is None


def test_measured_quotes_have_limits():
    assert len(E.MEASURED) >= 5
    for m in E.MEASURED:
        assert m["claim"] and m["figure"] and m["detail"] and m["limit"] and m["source"]
        assert "eligible" not in (m["claim"] + m["detail"]).lower()


WEB = Path(__file__).resolve().parents[2] / "web"


def test_web_files_are_plain_english():
    """Tracked pages: no CJK or fullwidth characters, and no network dependency at runtime."""
    ranges = ((0x3000, 0x30FF), (0x3400, 0x9FFF), (0xFF00, 0xFFEF))   # CJK and fullwidth forms
    bad = re.compile("[" + "".join(f"{chr(a)}-{chr(b)}" for a, b in ranges) + "]")
    for p in list(WEB.glob("*.html")) + list((WEB / "static").glob("*.*")):
        if p.suffix not in (".html", ".js", ".css"):
            continue
        text = p.read_text(encoding="utf-8")
        assert not bad.search(text), p.name
        assert not re.search(r"""(src|href)=["']https?://(?!clinicaltrials\.gov)""", text), p.name
        assert "@import url(http" not in text, p.name


# ---------------------------------------------------------------------- against the database

psycopg = pytest.importorskip("psycopg")
from ctm.api.settings import Settings, load_env, pg_dsn  # noqa: E402

SCHEMA = os.getenv("CTM_WEB_TEST_SCHEMA", "web_dev")


def _reachable() -> str | None:
    load_env()
    try:
        with psycopg.connect(pg_dsn(), connect_timeout=2) as c:
            n = c.execute("SELECT count(*) FROM information_schema.tables WHERE table_schema = %s "
                          "AND table_name IN ('pair_status','status_changes','batch_metrics','patients','trials',"
                          "'criteria')", (SCHEMA,)).fetchone()[0]
            return None if n == 6 else f"schema {SCHEMA} has no stream tables"
    except Exception as e:  # noqa: BLE001
        return f"PostgreSQL not reachable ({type(e).__name__})"


_why = _reachable()
db = pytest.mark.skipif(_why is not None, reason=_why or "")


@pytest.fixture(scope="module")
def client():
    from fastapi.testclient import TestClient

    from ctm.api.app import create_app

    app = create_app(Settings(schema=SCHEMA, events_schema=os.getenv("CTM_WEB_TEST_EVENTS_SCHEMA", "web_dev")))
    with TestClient(app) as c:
        yield c


def _sql(q, *args):
    with psycopg.connect(pg_dsn()) as c:
        return c.execute(q, args).fetchone()


@db
def test_explain_matches_the_tables(client):
    r = client.get("/api/explain")
    assert r.status_code == 200
    x = r.json()
    assert x["rule_set"]["criteria"] == _sql(f"SELECT count(*) FROM {SCHEMA}.criteria")[0]
    assert sum(c["n"] for c in x["rule_set"]["by_category"]) == x["rule_set"]["criteria"]
    assert x["run"]["batches"] == client.get("/api/dashboard").json()["run"]["batches"]
    ev = x["event_example"]
    if ev:
        cid = ev["criterion"]["criterion_id"]
        assert cid in ev["change"]["criteria"]
        assert ev["criteria_touched"] <= ev["patient_criteria"] <= ev["criteria_total"]
    has_answers = _sql("SELECT count(*) FROM information_schema.tables WHERE table_schema = %s "
                       "AND table_name = 'judge_answers'", SCHEMA)[0]
    if has_answers and x["answers"]:
        assert sum(x["answers"]["by_source"].values()) == _sql(f"SELECT count(*) FROM {SCHEMA}.judge_answers")[0]
    assert client.get("/api/explain").json() == x          # cached and stable


@db
def test_batch_flow_running_totals_equal_current_pairs(client):
    flow = client.get("/api/batch_flow").json()["batches"]
    cand = sum(b["new_cand"] + b["out_to_cand"] - b["cand_to_out"] for b in flow)
    out = sum(b["new_out"] + b["cand_to_out"] - b["out_to_cand"] for b in flow)
    p = client.get("/api/dashboard").json()["pairs"]
    assert (cand, out) == (p["candidates"], p["ruled_out"])


@db
def test_patient_timeline(client):
    pid = client.get("/api/patients").json()["patients"][0]["patient_id"]
    t = client.get(f"/api/patients/{pid}/timeline").json()
    flips = _sql(f"SELECT count(*) FROM {SCHEMA}.status_changes WHERE patient_id = %s AND trigger <> 'initial_load' "
                 f"AND ((to_status IN ('possible','eligible') AND (from_status IS NULL OR from_status = 'ineligible')) "
                 f"OR (from_status IN ('possible','eligible') AND to_status = 'ineligible'))", pid)[0]
    assert sum(m["ruled_out"] + m["to_candidate"] for m in t["months"]) == flips
    per = {}
    for m in t["moments"]:
        per[m["ts"][:7]] = per.get(m["ts"][:7], 0) + 1
        assert m["to_state"] in ("candidate", "ruled_out") and m["from_state"] != m["to_state"]
    assert all(v <= t["per_month"] for v in per.values())
    for m in t["months"]:   # who decided is a split of each total
        assert m["out_model"] + m["out_time"] <= m["ruled_out"] and m["cand_model"] + m["cand_time"] <= m["to_candidate"]
    assert client.get("/api/patients/not-a-patient/timeline").json()["moments"] == []


def test_capabilities_lists_optional_routes():
    from fastapi.testclient import TestClient

    from ctm.api.app import create_app

    c = TestClient(create_app(Settings()))
    caps = c.get("/api/capabilities").json()
    for r in ("/api/explain", "/api/batch_flow", "/api/patients/{pid}/timeline", "/api/dashboard"):
        assert r in caps["routes"]
    # the pages map raw statuses through this list and never spell them
    assert set(caps["states"].values()) == {"candidate", "ruled_out"}


def test_fonts_are_local_and_preloaded():
    css = (WEB / "static" / "app.css").read_text(encoding="utf-8")
    for f in ("Geist-Variable.woff2", "GeistMono-Variable.woff2"):
        assert (WEB / "static" / "fonts" / f).is_file()
        assert f'url("/static/fonts/{f}")' in css
    assert (WEB / "static" / "fonts" / "OFL.txt").is_file()
    for p in WEB.glob("*.html"):
        assert 'rel="preload" href="/static/fonts/Geist-Variable.woff2"' in p.read_text(encoding="utf-8"), p.name


def test_every_hue_has_a_dark_step():
    """Each semantic colour is set again for the dark theme (its own step, not an inversion)."""
    css = (WEB / "static" / "app.css").read_text(encoding="utf-8")
    light = css[css.index(":root {"):css.index("}", css.index(":root {"))]
    dark = css[css.index(':root[data-theme="dark"] {'):]
    dark = dark[:dark.index("}")]
    for v in ("--accent", "--model", "--time", "--live", "--red", "--bg", "--fg", "--line"):
        assert f"{v}:" in light and f"{v}:" in dark, v


def test_send_list_waits_while_prepared():
    """202 and 503 from the scenario list both mean "still computing": wait and ask again."""
    js = (WEB / "static" / "tryit.js").read_text(encoding="utf-8")
    assert "r.status === 202" in js and "r.status === 503" in js


def test_how_diagram_routes_updates_through_kafka():
    """Trial updates enter through Kafka, as in docs/architecture.md; nothing labelled "matches" feeds PostgreSQL."""
    js = (WEB / "static" / "how.js").read_text(encoding="utf-8")
    assert '["l7", "M180,26 L268,26", "updates"' in js
    assert '"matches", 209' not in js


def test_trace_keeps_stale_answers_apart_and_money_true():
    """Stale answers are counted as superseded, never shown as a change; spend under $1 keeps four decimals."""
    js = (WEB / "static" / "tryit.js").read_text(encoding="utf-8")
    assert "superseded" in js and 'q.outcome !== "applied"' in js
    assert "sessionStorage" in js and "data-trace-clear" in js
    dash = (WEB / "static" / "dashboard.js").read_text(encoding="utf-8")
    assert "toFixed(4)" in dash and '"open questions"' in dash


def test_trace_counts_the_other_questions_as_queued_background_work():
    """A record that opens many questions: the promised answer first; the rest read as queued, not as stuck."""
    js = (WEB / "static" / "tryit.js").read_text(encoding="utf-8")
    assert 'queued for the model (background)' in js and '${T ? "more " : ""}' in js
    assert 'chip("model", queued || `${n(F.answered)} of ${n(F.questions)} answered`)' in js   # count kept, secondary
    assert '<span class="tiny faint">${queued ? `${n(F.answered)} of ${n(F.questions)} answered` : ""}' in js
    # a record with no promised question: the last stage is background work, not a step about to complete
    assert ('if (k === "applied" && !T && F.questions && at.committed)\n'
            '          return { label: "Model answers", cls: "na", ms: "background"') in js


def test_model_node_shows_the_reserve_and_failed_calls():
    """Background allowance used: a plain sub-line, no new colour; failed calls: the one red row."""
    dash = (WEB / "static" / "dashboard.js").read_text(encoding="utf-8")
    assert 'j.phase === "demo_only"' in dash and '"sent records only (reserve)"' in dash
    assert '["failed calls", j.errors, "err"]' in dash
    css = (WEB / "static" / "app.css").read_text(encoding="utf-8")
    assert ".dia .node .v.err { fill: var(--red); }" in css
