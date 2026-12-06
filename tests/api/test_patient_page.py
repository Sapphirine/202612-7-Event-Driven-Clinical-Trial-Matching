"""Patient page: a #NCT link opens that match and keeps it just below the sticky header, also while the blocks
above it load and when the page refreshes. Static checks of web/static/patient.js (no database, no browser),
plus, when Node is installed, the scroll helpers run against a small fake page."""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

JS_PATH = Path(__file__).resolve().parents[2] / "web" / "static" / "patient.js"
JS = JS_PATH.read_text(encoding="utf-8")


def _func(name: str) -> str:
    """Source of a top-level function (it ends at the first closing brace in column 0)."""
    m = re.search(rf"^(?:async )?function {name}\(.*?^\}}", JS, re.M | re.S)
    assert m, name
    return m.group(0)


def test_hash_jump_is_instant():
    """A smooth scroll over ~13,000 px is cut short by the blocks loading above and does not run in a
    background tab: every programmatic scroll on the page is instant."""
    assert 'behavior: "smooth"' not in JS and "scrollIntoView(" not in JS
    assert 'behavior: "instant"' in _func("scrollRowTo")
    jump = _func("togglePair")
    assert "holdRow(el.id, null)" in jump and 'classList.add("flash")' in jump


def test_held_row_is_put_back_after_layout_changes():
    """The row is aligned again when the page height changes (resize observer), on a timer that also runs in a
    background tab, when the tab is shown, and after the timeline, a match body or the prepared records load."""
    assert "new ResizeObserver(() => alignHeld())" in JS
    assert "setTimeout(tick, HOLD_TICK_MS)" in _func("holdRow")
    assert '"visibilitychange"' in JS
    for f in ("renderTimeline", "fillPair"):
        assert "alignHeld()" in _func(f), f
    assert ".then(alignHeld)" in _func("openPatient")


def test_refresh_keeps_the_row_not_a_stale_y():
    """A refresh holds the row that was held (or in view) and only falls back to the old scroll position when
    no row was in view; it moves nothing if the reader scrolled or clicked while it loaded."""
    reload = _func("reloadPatient")
    assert "scrollTo(0, y)" not in JS
    assert "keepView()" in reload and "restoreView(v)" in reload
    assert "keepView()" in _func("refreshAfterSend") and "restoreView(v)" in _func("refreshAfterSend")
    keep = _func("keepView")
    assert keep.index("if (hold)") < keep.index("stickyBottom()")       # a held row wins over the row in view
    restore = _func("restoreView")
    assert restore.index("v.mark !== userMark") < restore.index("holdRow(") < restore.index("scrollTo(")
    # a refresh does not jump to the #NCT again; only a first open or a hash change does
    assert 'const target0 = keep ? "" : hashTarget(location.hash)' in _func("openPatient")


def test_reader_input_releases_the_hold():
    for ev in ('"wheel", releaseRow', '"touchmove", releaseRow', '"pointerdown", releaseRow'):
        assert f"window.addEventListener({ev}" in JS, ev
    assert "releaseRow()" in JS[JS.index('window.addEventListener("keydown"'):]


def test_header_offset_is_measured():
    """The top bar and the title row stick; their height differs in presenter mode and on narrow screens, so the
    offset is measured from them rather than fixed."""
    sb = _func("stickyBottom")
    assert '"body > .top, main > .head"' in sb and "getBoundingClientRect().bottom" in sb
    assert "stickyBottom() + HOLD_GAP" in _func("scrollRowTo")


def test_trial_not_among_matches_is_said():
    miss = _func("showMiss")
    assert 'class="empty"' in miss and "is not among this patient's matches" in miss
    assert 'holdRow("pairMiss", null)' in _func("openPatient")
    assert 'id="pairMiss"' in JS
    hc = JS[JS.index('window.addEventListener("hashchange"'):]
    assert "showMiss()" in hc.split("});")[0]


# ---------------------------------------------------------------------- the helpers in Node, on a fake page

NODE = shutil.which("node")

FAKE_PAGE = r"""
const S = { y: 0, docH: 27700, rowDoc: 13560, stuck: false, calls: [], present: false };
const head = { pos: "sticky", classList: { toggle(c, on) { if (c === "stuck") S.stuck = on; } },
  getBoundingClientRect: () => ({ bottom: (S.present ? 56 : 48) + (S.stuck ? 38 : 50) + (S.stuck ? 0 : Math.max(0, 24 - S.y)) }) };
const topBar = { pos: "sticky", getBoundingClientRect: () => ({ bottom: S.present ? 56 : 48 }) };
const row = { offsetParent: {}, dataset: { nct: "NCT00932139" }, getBoundingClientRect: () => ({ top: S.rowDoc - S.y }) };
globalThis.window = { get scrollY() { return S.y; }, scrollX: 0, innerHeight: 768, addEventListener() {},
  scrollTo(o) { S.calls.push(o); S.y = o.top; } };
globalThis.document = { documentElement: { get scrollHeight() { return S.docH; } }, addEventListener() {},
  querySelector: (s) => (s === "main > .head" ? head : null), querySelectorAll: () => [topBar, head],
  getElementById: (id) => (id === "pair-NCT00932139" ? row : null) };
globalThis.getComputedStyle = (el) => ({ position: el.pos });
globalThis.setTimeout = () => 0; globalThis.clearTimeout = () => {};
"""

CHECKS = r"""
const out = {};
out.hash = ["#NCT00932139", "#main", "#%E0%A4%A", "", "#NCT00932139%20x"].map(hashTarget);
holdRow("pair-NCT00932139", null);
out.first = { top: row.getBoundingClientRect().top, want: stickyBottom() + HOLD_GAP };
S.rowDoc += 1176;                          // timeline and the restored trace fill in above the row
alignHeld();
out.shifted = row.getBoundingClientRect().top;
const before = S.y;
releaseRow(); S.rowDoc += 300; alignHeld();
out.afterRelease = S.y === before;
restoreView({ mark: userMark - 1, id: "pair-NCT00932139", top: 300, y: 5 });     // stale: the reader moved
out.staleRestore = S.y === before;
restoreView({ mark: userMark, id: "pair-NCT00932139", top: 300, y: 5 });
out.restoredTop = row.getBoundingClientRect().top;
S.present = true; holdRow("pair-NCT00932139", null);
out.present = { top: row.getBoundingClientRect().top, want: stickyBottom() + HOLD_GAP };
S.docH = S.rowDoc + 200; holdRow("pair-NCT00932139", null);
out.clamped = S.y === S.docH - window.innerHeight;
out.instant = S.calls.every((c) => c.behavior === "instant");
console.log(JSON.stringify(out));
"""


@pytest.mark.skipif(NODE is None, reason="node not installed")
def test_scroll_helpers_on_a_fake_page():
    block = JS[JS.index("const HOLD_GAP"):JS.index("/* a linked trial that is not among")]
    r = subprocess.run([NODE, "-"], input=FAKE_PAGE + block + CHECKS, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    out = json.loads(r.stdout.strip().splitlines()[-1])
    assert out["hash"] == ["NCT00932139", "", "", "", ""]
    assert out["first"]["top"] == out["first"]["want"] == 48 + 38 + 4
    assert out["shifted"] == out["first"]["want"]
    assert out["afterRelease"] and out["staleRestore"]
    assert out["restoredTop"] == 300
    assert out["present"]["top"] == out["present"]["want"] == 56 + 38 + 4
    assert out["clamped"] and out["instant"]
