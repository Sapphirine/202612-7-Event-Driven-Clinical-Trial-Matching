/* Patients: suggestions and search, then one patient: figures, the timeline of records and match changes,
   every match (details fetched when one is opened), and the record list. */
"use strict";
header("/patient");
document.getElementById("legend").innerHTML = chip("cand", "Candidate") + chip("out", "Ruled out") + `<span class="faint">decided by</span>` + byChip("rule") + byChip("time") + byChip("model");
watchRun();

let current = null;       // patient payload
let suggestions = [];
let evState = { before: null, kind: "", phase: "replay", only: false, rows: [] };

/* ------------------------------------------------------------------ patient list */

function listRows(ps) {
  if (!ps.length) return `<tr><td class="empty">No match</td></tr>`;
  return ps.map((p) => {
    const m = p.moments ? `<div class="tiny faint">${n(p.moments.ruled_out_by_record)} ruled out by a record</div>` : "";
    return `<tr class="click${current && current.patient.patient_id === p.patient_id ? " sel" : ""}" data-id="${esc(p.patient_id)}" tabindex="0">` +
      `<td><span class="id">${esc(shortId(p.patient_id))}</span> <span class="muted">${esc(p.sex === "F" ? "female" : p.sex === "M" ? "male" : p.sex || "")}` +
      `${p.age != null ? ", " + p.age : ""}${p.deceased ? ", died" : ""}</span>` +
      `<div class="tiny">${n(p.candidates)} candidate${p.candidates === 1 ? "" : "s"} · ${n(p.ruled_out)} ruled out</div>${m}</td></tr>`;
  }).join("");
}

async function loadList(q) {
  const el = document.getElementById("plist");
  try {
    const d = await api("/api/patients" + (q ? "?q=" + encodeURIComponent(q) : ""));
    document.getElementById("listTitle").textContent = q ? `Matching “${q}”`
      : "Suggested";
    el.innerHTML = listRows(d.patients);
    if (!q) suggestions = d.patients;
    if (!q && !current && !qs("id")) showStart();
  } catch (e) { el.innerHTML = `<tr><td class="err">${esc(e.message)}</td></tr>`; }
}
const plist = document.getElementById("plist");
plist.addEventListener("click", (e) => { const tr = e.target.closest("tr[data-id]"); if (tr) openPatient(tr.dataset.id); });
plist.addEventListener("keydown", (e) => { const tr = e.target.closest("tr[data-id]"); if (tr && e.key === "Enter") openPatient(tr.dataset.id); });
let qTimer = null;
document.getElementById("q").addEventListener("input", (e) => {
  clearTimeout(qTimer);
  const v = e.target.value.trim().toLowerCase();
  qTimer = setTimeout(() => loadList(v), 200);
});
document.getElementById("q").addEventListener("keydown", (e) => {
  if (e.key === "Enter") { const first = document.querySelector("#plist tr[data-id]"); if (first) openPatient(first.dataset.id); }
});

function showStart() {
  const p = suggestions[0];
  document.getElementById("content").innerHTML =
    (p ? `<div class="start"><button type="button" class="primary" id="startBtn">Open ${esc(shortId(p.patient_id))}</button>` +
      `<span class="muted small">or pick a patient</span></div>` : "");
  const b = document.getElementById("startBtn");
  if (b) b.addEventListener("click", () => openPatient(p.patient_id));
}

/* ------------------------------------------------------------------ pair cards */

function evidenceTable(evs) {
  if (!evs || !evs.length) return "";
  return `<div class="evwrap"><table class="ev"><thead><tr><th>Fact</th><th>Value</th><th>Recorded</th><th>Compared against</th></tr></thead><tbody>` +
    evs.map((e) => `<tr><td>${esc(e.fact)}${e.code ? ` <span class="muted mono tiny">${esc(e.code)}</span>` : ""}</td>` +
      `<td><b>${esc(e.value || (e.note ? "" : "–"))}</b>${e.note ? ` <span class="muted">${esc(e.note)}</span>` : ""}${stubTag(e.stub)}</td>` +
      `<td class="nowrap">${e.when ? day(e.when) : ""}</td><td class="small">${esc(e.threshold || "")}</td></tr>`).join("") +
    `</tbody></table></div>`;
}

const OUTCOME_NOTE = {
  stale: "not used: the facts changed before it arrived",
  untracked: "not used: the pair was no longer tracked",
  duplicate: "ignored: a copy of an answer already applied",
};

function answerLine(a) {
  if (!a) return "";
  const conf = typeof a.confidence === "number" ? a.confidence.toFixed(2) : a.confidence;
  const noModel = a.source === "no_facts";
  return `<div class="rule">${noModel ? "Answer without a model call" : "Model answer"}: <b>${esc(a.verdict_label || verdictLabel(a.verdict))}</b>${stubTag(a.stub)}` +
    (a.evidence ? ` — “${esc(a.evidence)}”` : "") +
    `<span class="muted">` + (conf != null && !noModel ? ` · confidence ${esc(conf)}` : "") +
    (noModel ? " · no recorded facts, so decided by rule" : a.model ? ` · ${esc(a.model)}${a.tier ? " (" + esc(a.tier) + ")" : ""}` : "") + `</span>` +
    (a.outcome && a.outcome !== "applied" ? ` · <span class="muted">${esc(OUTCOME_NOTE[a.outcome] || a.outcome)}</span>` : "") + `</div>`;
}

function failedBlock(p) {
  if (p.deceased && !p.failed.length) return `<div class="crit fail"><div class="txt">Deceased: all matches closed</div></div>`;
  return p.failed.map((c) =>
    `<div class="crit fail"><div class="txt"><b>${esc(c.why)}</b> <span class="muted">(${esc(critName(c.criterion_id))})</span> — ${esc(c.text)}</div>` +
    (c.rule_text ? `<div class="rule"><span class="lbl">Rule:</span> ${esc(c.rule_text)}</div>` : "") +
    evidenceTable(c.evidence) +
    (c.evidence_total > c.evidence.length ? `<div class="tiny faint">${c.evidence.length} of ${c.evidence_total} rows</div>` : "") +
    `</div>`).join("") || `<div class="muted small">&ndash;</div>`;
}

function pendingBlock(p) {
  if (!p.pending_groups.length) return `<div class="muted small">Nothing to confirm</div>`;
  return p.pending_groups.map((g) =>
    `<h3>${esc(g.label)} <span class="muted">(${g.items.length})</span></h3>` +
    g.items.map((c) => `<div class="crit"><div class="txt"><span class="muted">${esc(critName(c.criterion_id))}</span> — ${esc(c.text)}</div>` +
      (c.rule_text ? `<div class="rule"><span class="lbl">Rule:</span> ${esc(c.rule_text)}</div>` : "") +
      (c.reason ? `<div class="rule muted"><span class="lbl">Not a rule:</span> ${esc(c.reason)}</div>` : "") +
      (c.evidence && c.evidence.length ? `<div class="rule"><span class="lbl">Undecided on</span></div>${evidenceTable(c.evidence)}` : "") +
      answerLine(c.answer) + `</div>`).join("")).join("");
}

function historyBlock(h) {
  if (!h.length) return `<div class="muted small">No changes</div>`;
  return h.slice().reverse().map((c) => {
    const quiet = c.change === "reasons_changed" || c.change === "items_changed";
    return `<div class="hist${quiet ? " quiet" : ""}"><span class="when">${dtm(c.ts)}</span><span>` +
      `${c.from ? stateBadge(c.from_state, c.from) + '<span class="arrow">\u2192</span>' : '<span class="faint">new \u2192 </span>'}${stateBadge(c.to_state, c.to)}</span>` +
      `<span class="why">${causeText(c)}</span></div>`;
  }).join("");
}

function pairCard(p) {
  const ids = p.failed_ids || (p.failed || []).map((c) => c.criterion_id);
  const reason = p.state === "ruled_out"
    ? (p.deceased ? "Closed at death" : ids.slice(0, 3).map(critName).map(esc).join(", ") + (ids.length > 3 ? ` +${ids.length - 3}` : ""))
    : (kindChips(p.breakdown) || "");
  return `<div class="pair" id="pair-${esc(p.nct_id)}" data-nct="${esc(p.nct_id)}">` +
    `<div class="hd" tabindex="0" role="button" aria-expanded="false">${stateBadge(p.state, p.state === "ruled_out" ? "Ruled out" : p.label)}` +
    `<span class="mono">${esc(p.nct_id)}</span><span class="t" title="${esc(p.title)}">${esc(p.title || "")}</span><span class="r">${reason}</span></div>` +
    `<div class="bd" data-body="1"></div></div>`;
}

function pairBody(p) {
  const left = p.state === "ruled_out"
    ? `<h3>Failed criteria</h3>${failedBlock(p)}` +
      (p.pending ? `<p class="small muted">Also open: ${p.pending} ${kindChips(p.breakdown)}</p>` : "")
    : `<h3>To confirm (${p.pending})</h3>${pendingBlock(p)}`;
  return left +
    `<h3>History (${p.history.length})</h3>${historyBlock(p.history)}` +
    `<p class="tiny muted mt">${p.judge.latest_only ? "Sent to model" : "Model requests"}: ` +
    `<b>${n(p.judge.requests)}</b>${p.judge.last ? ` (last ${day(p.judge.last)})` : ""} · ` +
    `<a href="/query?trial=${encodeURIComponent(p.nct_id)}">Open trial</a></p>`;
}

/* a patient can have ~1,400 pairs: show the first PAIRS_SHOWN of each list (all of them when a linked or kept
   pair, one id or a list of them, is further down), and a button for the rest */
const PAIRS_SHOWN = 40;
function pairList(id, list, targets, empty) {
  const el = document.getElementById(id);
  if (!list.length) { el.innerHTML = empty; return; }
  const want = [].concat(targets || []).filter(Boolean);
  const far = want.length > 0 && list.some((p, i) => i >= PAIRS_SHOWN && want.includes(p.nct_id));
  const shown = far ? list.length : Math.min(PAIRS_SHOWN, list.length);
  el.innerHTML = list.slice(0, shown).map(pairCard).join("") +
    (shown < list.length ? `<button type="button" class="more mt">Show all ${n(list.length)}</button>` : "");
  const btn = el.querySelector("button.more");
  if (btn) btn.addEventListener("click", (e) => {
    e.stopPropagation();
    btn.insertAdjacentHTML("beforebegin", list.slice(shown).map(pairCard).join(""));
    btn.remove();
  });
}

async function fillPair(nct, body) {
  const pid = current.patient.patient_id;
  body.innerHTML = skelRows(3);
  body.dataset.filled = "1";
  try {
    const p = await api(`/api/patients/${encodeURIComponent(pid)}/pairs/${encodeURIComponent(nct)}`);
    if (!current || current.patient.patient_id !== pid) return;
    body.innerHTML = pairBody(p);
    alignHeld();
  } catch (e) {
    body.innerHTML = `<div class="err">${esc(e.message)}</div>`;
    delete body.dataset.filled;
  }
}

/* ------------------------------------------------------------------ keeping a row in view */
/* A linked match (#NCT in the URL, "Open match") is opened and put just below the sticky top bar and title
   row. The blocks above the match lists fill in on their own after that (timeline, the selected month's
   changes, the prepared records with a restored trace), so one scroll at open time ends far short of the row:
   the row is held at its place and the page is scrolled again whenever the layout changes, until the reader
   scrolls, presses a key or clicks. Refreshes hold the row the reader was looking at in the same way. Jumps
   are instant: a smooth scroll over thousands of pixels is cut short by those layout changes, and a page in
   a background tab does not animate it at all. */
const HOLD_GAP = 4;          // px between the sticky header and the held row
const HOLD_TICK_MS = 200;    // also re-checked on a timer for a while: a background tab gets no resize callbacks
const HOLD_TICK_FOR_MS = 10000;
let hold = null;             // {id: element id, top: viewport y for its top, or null for "just below the header"}
let holdTimer = null;
let userMark = 0;            // counts reader input (scroll wheel, touch, keys, clicks)

/* the trial id in "#NCT01234567", or "" (other hashes, such as the skip link's #main, are not match links) */
function hashTarget(hash) {
  let t = "";
  try { t = decodeURIComponent(String(hash || "").replace(/^#/, "")); } catch (e) { return ""; }
  return /^NCT\d+$/.test(t) ? t : "";
}

/* the scroll position that moves an element whose top is at rowTop (viewport px) to want, kept on the page */
function scrollTargetY(scrollY, rowTop, want, maxY) {
  return Math.max(0, Math.min(Math.max(0, maxY), Math.round(scrollY + rowTop - want)));
}

/* bottom edge of what sticks at the top of the window: the top bar and the title row (both taller in presenter
   mode, and the bar stops sticking on narrow screens), measured rather than assumed */
function stickyBottom() {
  let b = 0;
  document.querySelectorAll("body > .top, main > .head").forEach((el) => {
    const pos = getComputedStyle(el).position;
    if (pos === "sticky" || pos === "fixed") b = Math.max(b, el.getBoundingClientRect().bottom);
  });
  return b;
}

function scrollRowTo(el, top) {
  const head = document.querySelector("main > .head");
  for (let i = 0; i < 3; i++) {
    const want = top == null ? stickyBottom() + HOLD_GAP : top;
    const maxY = document.documentElement.scrollHeight - window.innerHeight;
    const y = scrollTargetY(window.scrollY, el.getBoundingClientRect().top, want, maxY);
    if (Math.abs(y - window.scrollY) < 1) return;
    // the title row is shorter once stuck (common.js stickyHead); set it now so the next measure is final
    if (head) head.classList.toggle("stuck", y > 24);
    window.scrollTo({ top: y, left: window.scrollX, behavior: "instant" });
  }
}

function alignHeld() {
  if (!hold) return;
  const el = document.getElementById(hold.id);
  if (!el || !el.offsetParent) return;      // not drawn yet, or inside the tab that is not shown
  scrollRowTo(el, hold.top);
}

function holdRow(id, top) {
  hold = { id, top: top == null ? null : top };
  alignHeld();
  clearTimeout(holdTimer);
  const until = Date.now() + HOLD_TICK_FOR_MS;
  const tick = () => { alignHeld(); if (hold && Date.now() < until) holdTimer = setTimeout(tick, HOLD_TICK_MS); };
  holdTimer = setTimeout(tick, HOLD_TICK_MS);
}

function releaseRow() { userMark += 1; hold = null; clearTimeout(holdTimer); }

window.addEventListener("wheel", releaseRow, { passive: true });
window.addEventListener("touchmove", releaseRow, { passive: true });
window.addEventListener("pointerdown", releaseRow);
window.addEventListener("keydown", (e) => { if (!["Shift", "Control", "Alt", "Meta"].includes(e.key)) releaseRow(); });
document.addEventListener("visibilitychange", () => { if (!document.hidden) alignHeld(); });

/* what a refresh must keep: open rows, the tab, and the row in view (held, or the first one below the header) */
function keepView() {
  const tab = document.querySelector("#content button[data-tab].on");
  const v = { open: [...document.querySelectorAll(".pair.open")].map((el) => el.dataset.nct), tab: tab ? tab.dataset.tab : null,
    y: window.scrollY, id: null, nct: null, top: null, mark: userMark };
  if (hold) { v.id = hold.id; v.top = hold.top; }
  else {
    const line = stickyBottom();
    const row = [...document.querySelectorAll("#content .pair")].find((el) => el.offsetParent && el.getBoundingClientRect().bottom > line);
    if (row && row.getBoundingClientRect().top < window.innerHeight) { v.id = row.id; v.top = row.getBoundingClientRect().top; }
  }
  const el = v.id && document.getElementById(v.id);
  if (el && el.dataset.nct) v.nct = el.dataset.nct;
  return v;
}

/* after the redraw: hold the same row at the same place; without one, the old scroll position. Nothing is
   moved if the reader scrolled or clicked while the refresh was loading. */
function restoreView(v) {
  if (v.mark !== userMark) return;
  if (v.id && document.getElementById(v.id)) { holdRow(v.id, v.top); return; }
  window.scrollTo({ top: v.y, left: window.scrollX, behavior: "instant" });
}

/* a linked trial that is not among this patient's matches: say so where the matches start */
function showMiss() {
  const box = document.getElementById("pairMiss");
  if (!box || !current) return false;
  const t = hashTarget(location.hash);
  const miss = !!t && !current._pairs[t];
  box.innerHTML = miss ? `<div class="empty" role="status">${esc(t)} is not among this patient's matches · ` +
    `<a href="/query?trial=${encodeURIComponent(t)}">Open trial</a></div>` : "";
  return miss;
}

function togglePair(nct, open, scroll) {
  let el = document.getElementById("pair-" + nct);
  if (!el && current && current._pairs[nct]) {
    document.querySelectorAll("#content button.more").forEach((b) => b.click());
    el = document.getElementById("pair-" + nct);
  }
  if (!el || !current) return Promise.resolve();
  const pane = el.closest("[data-pane]");
  if (pane && pane.hidden) showPairTab(pane.dataset.pane);
  const body = el.querySelector("[data-body]");
  const willOpen = open === undefined ? !el.classList.contains("open") : open;
  const done = willOpen && !body.dataset.filled ? fillPair(nct, body) : Promise.resolve();
  el.classList.toggle("open", willOpen);
  el.querySelector(".hd").setAttribute("aria-expanded", String(willOpen));
  if (willOpen && scroll) {
    history.replaceState(null, "", location.pathname + location.search + "#" + nct);
    showMiss();
    holdRow(el.id, null);
    el.classList.remove("flash"); void el.offsetWidth; el.classList.add("flash");
  }
  return done;
}

/* ------------------------------------------------------------------ timeline */

function months(from, to) {
  const out = [];
  let y = +from.slice(0, 4), m = +from.slice(5, 7);
  const end = to.slice(0, 7);
  while (true) {
    const s = `${y}-${String(m).padStart(2, "0")}`;
    out.push(s);
    if (s >= end || out.length > 400) break;
    m++; if (m > 12) { m = 1; y++; }
  }
  return out;
}

let TL = null;   // {months, rec, recBy, flips, byMonth, sel: month, pick: index}

/* record kinds folded into five groups, each with its own hue (greys for the two most common, quiet kinds) */
const KGROUP = { observation: "lab", condition_onset: "diag", condition_resolved: "diag", medication_start: "med", medication_stop: "med",
  procedure: "proc", encounter: "visit" };
const KG = [["lab", "Lab"], ["diag", "Diagnosis"], ["med", "Medication"], ["proc", "Procedure"], ["visit", "Visit"]];
const BYS = [["rule", "Rule"], ["time", "Time"], ["model", "Model"]];

/* three lanes over simulated months: records stacked by kind; matches ruled out and matches that became
   candidates, each stacked by who decided (rule, time, model). Bar height follows the square root of the
   count so a quiet month still shows; the selected month is marked by a line. */
function timelineSvg(width) {
  const ms_ = TL.months;
  const W = Math.max(300, width), L = 78, R = 6;
  const recT = 6, recH = 46, outT = 64, outH = 26, candT = 98, candH = 26, axisY = 132, H = 150;
  const bw = (W - L - R) / ms_.length;
  const recMax = Math.max(1, ...ms_.map((m) => TL.rec[m] || 0));
  const flipMax = Math.max(1, ...ms_.map((m) => Math.max((TL.flips[m] || {}).ruled_out || 0, (TL.flips[m] || {}).to_candidate || 0)));
  const sq = (v, mx, h) => (v ? Math.max(2, h * Math.sqrt(v / mx)) : 0);
  /* parts [[cls, count]] stacked from the baseline up, total height th */
  const stack = (x, w, base, th, parts) => {
    const tot = parts.reduce((a, p) => a + p[1], 0);
    if (!tot) return "";
    let y = base, out = "";
    parts.forEach(([cls, v]) => {
      if (!v) return;
      const h = Math.max(1, (th * v) / tot);
      out += `<rect class="${cls}" x="${x.toFixed(1)}" y="${(y - h).toFixed(1)}" width="${w.toFixed(1)}" height="${h.toFixed(1)}"/>`;
      y -= h;
    });
    return out;
  };
  let s = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Timeline of records and match changes">` +
    `<text class="lab" x="0" y="${recT + 28}">Records</text><text class="lab" x="0" y="${outT + 18}">Ruled out</text>` +
    `<text class="lab" x="0" y="${candT + 18}">Candidate</text>` +
    `<line class="gl" x1="${L}" x2="${W - R}" y1="${recT}" y2="${recT}"/>` +
    `<line class="axis" x1="${L}" x2="${W - R}" y1="${recT + recH}" y2="${recT + recH}"/>` +
    `<line class="axis" x1="${L}" x2="${W - R}" y1="${outT + outH}" y2="${outT + outH}"/>` +
    `<line class="axis" x1="${L}" x2="${W - R}" y1="${candT + candH}" y2="${candT + candH}"/>`;
  ms_.forEach((m, i) => {
    const x = L + i * bw, w = Math.max(1, bw - (bw > 4 ? 1 : 0));
    const r = TL.rec[m] || 0, f = TL.flips[m] || {}, rb = TL.recBy[m] || {};
    const ro = f.ruled_out || 0, tc = f.to_candidate || 0;
    const sel = TL.sel === m;
    s += `<g class="mk${sel ? " sel" : ""}" data-m="${m}"><rect class="hit" x="${x.toFixed(1)}" y="0" width="${bw.toFixed(1)}" height="${axisY}"/>` +
      `<line class="sel-line" x1="${(x + bw / 2).toFixed(1)}" x2="${(x + bw / 2).toFixed(1)}" y1="${recT}" y2="${axisY}"/>`;
    if (r) s += stack(x, w, recT + recH, sq(r, recMax, recH), KG.map(([k]) => ["f-" + k, rb[k] || 0]));
    if (ro) s += stack(x, w, outT + outH, sq(ro, flipMax, outH), [["f-rule", ro - (f.out_time || 0) - (f.out_model || 0)], ["f-time", f.out_time || 0], ["f-model", f.out_model || 0]]);
    if (tc) s += stack(x, w, candT + candH, sq(tc, flipMax, candH), [["f-rule", tc - (f.cand_time || 0) - (f.cand_model || 0)], ["f-time", f.cand_time || 0], ["f-model", f.cand_model || 0]]);
    s += `</g>`;
    if (m.endsWith("-01") && (i === 0 || W > 520 || +m.slice(0, 4) % 2 === 0))
      s += `<text x="${x.toFixed(1)}" y="${H - 2}">${m.slice(0, 4)}</text><line class="axis" x1="${x.toFixed(1)}" x2="${x.toFixed(1)}" y1="${axisY}" y2="${axisY + 4}"/>`;
  });
  return s + `</svg><div class="tip" hidden></div>`;
}
function timelineKey() {
  return `<div class="keyrow"><span class="g">Records</span>${KG.map(([k, l]) => `<span><i class="sq" style="background:var(--k-${k})"></i>${l}</span>`).join("")}` +
    `<span class="g" style="margin-left:10px">Decided by</span>${BYS.map(([k, l]) => `<span><i style="background:var(${k === "rule" ? "--fg-2" : "--" + k})"></i>${l}</span>`).join("")}` +
    `<span class="faint">\u00b7 height \u221a count</span></div>`;
}
function timelineTip(m) {
  const f = TL.flips[m] || {}, rb = TL.recBy[m] || {};
  const parts = KG.filter(([k]) => rb[k]).map(([k, l]) => `${n(rb[k])} ${l.toLowerCase()}`).join(", ");
  const by = (pre) => BYS.map(([k, l]) => [l, k === "rule" ? (f[pre === "out" ? "ruled_out" : "to_candidate"] || 0) - (f[pre + "_time"] || 0) - (f[pre + "_model"] || 0) : f[pre + "_" + k] || 0])
    .filter((x) => x[1]).map((x) => `${x[1]} ${x[0].toLowerCase()}`).join(", ");
  return `<div class="h">${esc(m)}</div><div><b>${n(TL.rec[m] || 0)}</b> records${parts ? ` <span style="opacity:.7">${parts}</span>` : ""}</div>` +
    `<div><b>${n(f.ruled_out || 0)}</b> ruled out${f.ruled_out ? ` <span style="opacity:.7">${by("out")}</span>` : ""}</div>` +
    `<div><b>${n(f.to_candidate || 0)}</b> candidate${f.to_candidate ? ` <span style="opacity:.7">${by("cand")}</span>` : ""}</div>`;
}

function decidedBy(m) { return byChip(decidedKind(m)); }

function momentCard(m) {
  const crit = (m.criteria || []).map(critName);
  return `<div class="moment-card" id="mcard">` +
    `<span class="k">Time</span><span class="mono">${esc(dtm(m.ts))}</span>` +
    `<span class="k">Match</span><span>${trialLink(m.nct_id)} <span class="muted">${esc((m.title || "").slice(0, 90))}</span></span>` +
    `<span class="k">Change</span><span>${m.from ? stateBadge(m.from_state, m.from) + '<span class="arrow">\u2192</span>' : '<span class="faint">new \u2192 </span>'}${stateBadge(m.to_state, m.to)}</span>` +
    `<span class="k">Decided by</span><span>${decidedBy(m)}${m.trigger === "admission" ? ' <span class="faint small">screen</span>' : ""}</span>` +
    `<span class="k">${m.event && m.event.kind === "answer" ? "Answer" : m.event ? "Record" : "Cause"}</span><span>${causeText(m)}</span>` +
    (crit.length ? `<span class="k">Criteria</span><span class="mono small">${esc(crit.slice(0, 8).join(", "))}${crit.length > 8 ? ` +${crit.length - 8}` : ""}</span>` : "") +
    `<span></span><span><button type="button" data-open="${esc(m.nct_id)}">Open match</button></span></div>`;
}

function momentRow(m, i, selected) {
  return `<div class="moment${selected ? " sel" : ""}" data-i="${i}" tabindex="0"><span class="when">${esc(dtm(m.ts))}</span>` +
    `<span class="mono">${esc(m.nct_id)}</span><span>${shortResult(m)}</span><span class="by">${decidedBy(m)}</span><span class="cause">${shortCause(m)}</span></div>`;
}

function renderTimeline() {
  const box = document.getElementById("tl");
  if (!box || !TL) return;
  box.innerHTML = timelineSvg(box.clientWidth) + timelineKey();
  const svg = box.querySelector("svg"), tip = box.querySelector(".tip");
  svg.addEventListener("mousemove", (e) => {
    const g = e.target.closest && e.target.closest(".mk[data-m]");
    if (!g) { tip.hidden = true; return; }
    tip.innerHTML = timelineTip(g.dataset.m);
    tip.hidden = false;
    const r = box.getBoundingClientRect();
    tip.style.left = Math.max(110, Math.min(r.width - 110, e.clientX - r.left)) + "px";
    tip.style.top = "0px";
  });
  svg.addEventListener("mouseleave", () => { tip.hidden = true; });
  const list = TL.byMonth[TL.sel] || [];
  const f = TL.flips[TL.sel] || {};
  const total = (f.ruled_out || 0) + (f.to_candidate || 0);
  document.getElementById("tlSel").innerHTML = TL.sel
    ? `<div class="row between small mt"><b class="mono">${esc(TL.sel)}</b><span class="faint">${n(TL.rec[TL.sel] || 0)} records \u00b7 ${n(total)} changes` +
      `${total > list.length ? ` \u00b7 ${list.length} shown` : ""}</span></div>` +
      (list.length ? momentCard(list[TL.pick] || list[0]) + `<div class="moment-list">${list.map((m, i) => momentRow(m, i, i === TL.pick)).join("")}</div>`
        : `<div class="empty">No changes</div>`)
    : `<div class="empty">No changes</div>`;
  alignHeld();
}

function selectMonth(m, pick) {
  TL.sel = m; TL.pick = pick || 0;
  renderTimeline();
}

async function loadTimeline(pid, sum, clock) {
  const box = document.getElementById("tl");
  let t;
  try { t = await api(`/api/patients/${encodeURIComponent(pid)}/timeline`); } catch (e) { box.innerHTML = `<div class="err">${esc(e.message)}</div>`; return; }
  if (!current || current.patient.patient_id !== pid) return;
  const first = ((sum.phases || {}).replay || {}).first || (t.months[0] || {}).month || "2016-11";
  const ms_ = months(first.slice(0, 7), (clock || "2026-11").slice(0, 7));
  const rec = Object.fromEntries((sum.months || []).map((r) => [r.month, Object.values(r.by_kind).reduce((a, b) => a + b, 0)]));
  const recBy = {};
  (sum.months || []).forEach((r) => {
    const o = (recBy[r.month] = {});
    Object.entries(r.by_kind).forEach(([k, v]) => { const g = KGROUP[k] || "visit"; o[g] = (o[g] || 0) + v; });
  });
  const flips = Object.fromEntries(t.months.map((r) => [r.month, r]));
  const byMonth = {};
  t.moments.forEach((m) => { const k = m.ts.slice(0, 7); (byMonth[k] = byMonth[k] || []).push(m); });
  // start on the latest month with a change caused by a new record, else the latest month with any change
  const withEvent = Object.keys(byMonth).filter((k) => byMonth[k].some((m) => m.trigger === "event")).sort();
  const any = Object.keys(byMonth).sort();
  TL = { months: ms_, rec, recBy, flips, byMonth, sel: withEvent.pop() || any.pop() || null, pick: 0 };
  if (TL.sel) TL.pick = Math.max(0, byMonth[TL.sel].findIndex((m) => m.trigger === "event"));
  renderTimeline();
}

async function loadEvents(reset) {
  if (!current) return;
  const pid = current.patient.patient_id;
  if (reset) { evState.before = null; evState.rows = []; }
  const p = new URLSearchParams({ phase: evState.phase, limit: "150" });
  if (evState.kind) p.set("kind", evState.kind);
  if (evState.before) p.set("before", evState.before);
  if (evState.only) p.set("only_changes", "true");
  const box = document.getElementById("evRows");
  try {
    const d = await api(`/api/patients/${encodeURIComponent(pid)}/events?` + p.toString());
    if (!current || current.patient.patient_id !== pid) return;
    if (!d.available) { box.innerHTML = `<tr><td colspan="4" class="empty">No records</td></tr>`; return; }
    evState.rows = evState.rows.concat(d.events);
    evState.before = d.next_before;
    box.innerHTML = evState.rows.length ? evState.rows.map((e) =>
      `<tr class="${e.changes ? "sel" : ""}"><td class="nowrap mono tiny">${dtm(e.ts)}</td><td class="nowrap">${esc(e.kind_label)}</td>` +
      `<td>${esc(e.text)} <span class="muted mono tiny">${esc(e.code || "")}</span></td>` +
      `<td class="num">${e.changes ? `<b>${e.changes}</b>` : ""}</td></tr>`).join("")
      : `<tr><td colspan="4" class="empty">No records</td></tr>`;
    document.getElementById("evMore").style.display = d.next_before ? "" : "none";
  } catch (e) { box.innerHTML = `<tr><td colspan="4" class="err">${esc(e.message)}</td></tr>`; }
}

/* ------------------------------------------------------------------ one patient */

/* keep: the view to restore on a refresh (keepView); without it the #NCT in the URL is opened and shown */
async function openPatient(pid, keep) {
  // a #NCT link belongs to the patient it was made for, not to one picked from the list afterwards
  if (qs("id") && qs("id") !== pid && location.hash) history.replaceState(null, "", location.pathname + location.search);
  setQs("id", pid);
  const content = document.getElementById("content");
  content.innerHTML = skelBlock(140) + skelRows(6);
  let d, sum;
  try {
    [d, sum] = await Promise.all([api("/api/patients/" + encodeURIComponent(pid)),
                                  api("/api/patients/" + encodeURIComponent(pid) + "/event_summary")]);
  } catch (e) { content.innerHTML = `<div class="err">${esc(e.message)}</div>`; return; }
  current = d;
  setContext("Patient " + shortId(pid));
  const noEvents = sum.available && !Object.keys(sum.phases || {}).length;
  current._noEvents = noEvents;
  current._pairs = Object.fromEntries(d.candidates.concat(d.ruled_out).map((p) => [p.nct_id, p]));
  document.querySelectorAll("#plist tr[data-id]").forEach((tr) => tr.classList.toggle("sel", tr.dataset.id === pid));
  const pt = d.patient, c = d.counts;
  const b = c.candidates_by_items_left || {};
  const kindOpts = Object.entries(sum.kinds || {}).map(([k, v]) => `<option value="${esc(k)}">${esc(v.label)}</option>`).join("");
  const ph = sum.phases || {};
  content.innerHTML =
    `<div class="row between"><h2>Patient ${idCopy(pt.patient_id, shortId(pt.patient_id))}` +
    `<span class="faint tiny mono secondary"> ${esc(pt.patient_id.slice(8))}</span></h2>` +
    `<button type="button" id="reload" title="Fetch again">Reload</button></div>` +
    `<div class="facts mt"><span><b>${esc(pt.sex === "F" ? "Female" : pt.sex === "M" ? "Male" : pt.sex || "?")}</b>, ` +
    `${pt.age_at_clock != null ? pt.age_at_clock + " years" : "age unknown"}${pt.deceased_by_clock ? " at death" : ""}</span>` +
    `<span>Born <span class="mono">${esc(pt.birth_date || "?")}</span></span>` + (pt.death_date ? `<span><b>Died <span class="mono">${esc(pt.death_date)}</span></b></span>` : "") +
    `<span class="secondary">${esc(pt.race || "?")}, ${esc(pt.ethnicity || "?")}</span><span class="secondary">Cohort ${esc(pt.cohort || "?")}</span></div>` +
    `<div class="ledger mt" style="--n:5"><div><div class="k">Trials</div><div class="v">${n(c.candidates + c.ruled_out)}</div></div>` +
    `<div><div class="k">Candidates</div><div class="v">${n(c.candidates)}</div><div class="s">${n(b["0"] || 0)} with 0 to confirm</div></div>` +
    `<div><div class="k">Ruled out</div><div class="v">${n(c.ruled_out)}</div></div>` +
    `<div><div class="k">Records</div><div class="v">${n((ph.replay || {}).events)}</div><div class="s">+${n((ph.history || {}).events)} history</div></div>` +
    `<div><div class="k">Model answers</div><div class="v">${n(c.answers != null ? c.answers : c.judge_requests)}</div></div></div>` +

    `<section class="sec"><div class="hd"><h2>Timeline</h2><span class="aside">Select a month</span></div>` +
    `<div class="tl" id="tl" tabindex="0" aria-label="Timeline; arrow keys change the month">${skelBlock(150)}</div><div id="tlSel"></div>` +
    `<div id="prepared" hidden></div></section>` +

    `<section class="sec"><div class="hd"><h2>Matches</h2></div><div id="pairMiss"></div>` +
    `<div class="tabs" role="tablist"><button type="button" role="tab" data-tab="cands">Candidates <span class="c">${n(d.candidates.length)}</span></button>` +
    `<button type="button" role="tab" data-tab="outs">Ruled out <span class="c">${n(d.ruled_out.length)}</span></button></div>` +
    `<div id="cands" data-pane="cands"></div><div id="outs" data-pane="outs"></div></section>` +

    `<section class="sec secondary"><div class="hd"><h2>Records</h2>` +
    `<div class="row small"><select id="evPhase" aria-label="Which records"><option value="replay">Replay</option><option value="history">History</option><option value="all">All</option></select>` +
    `<select id="evKind" aria-label="Kind of record"><option value="">All kinds</option>${kindOpts}</select>` +
    `<label><input type="checkbox" id="evOnly"> Changed a match</label></div></div>` +
    `<div class="tbl-wrap scroll" style="max-height:440px"><table><thead><tr><th>Time</th><th>Kind</th><th>Record</th><th class="num">Changed</th></tr></thead><tbody id="evRows"></tbody></table></div>` +
    `<button type="button" id="evMore" class="mt">Load older</button></section>`;

  if (sum.available && !noEvents) loadTimeline(pid, sum, d.clock);
  else document.getElementById("tl").innerHTML = `<div class="empty">No records</div>`;
  const target0 = keep ? "" : hashTarget(location.hash);
  const shown = target0 || (keep && keep.nct) || "";
  pairList("cands", d.candidates, shown, `<div class="empty">None</div>`);
  pairList("outs", d.ruled_out, shown, `<div class="empty">None</div>`);
  showPairTab(keep && keep.tab ? keep.tab : target0 && d.ruled_out.some((p) => p.nct_id === target0) ? "outs" : "cands");
  content.querySelectorAll("button[data-tab]").forEach((b) => b.addEventListener("click", () => showPairTab(b.dataset.tab)));

  document.getElementById("evPhase").addEventListener("change", (e) => { evState.phase = e.target.value; loadEvents(true); });
  document.getElementById("evKind").addEventListener("change", (e) => { evState.kind = e.target.value; loadEvents(true); });
  document.getElementById("evOnly").addEventListener("change", (e) => { evState.only = e.target.checked; loadEvents(true); });
  document.getElementById("evMore").addEventListener("click", () => loadEvents(false));
  document.getElementById("reload").addEventListener("click", () => reloadPatient());
  evState = { before: null, kind: "", phase: "replay", only: false, rows: [] };
  loadEvents(true);

  const miss = showMiss();
  if (target0 && current._pairs[target0]) togglePair(target0, true, true);
  else if (target0 && miss) holdRow("pairMiss", null);
  // records prepared for this patient (live stack with demo controls only)
  Promise.resolve(TryIt.mount(document.getElementById("prepared"), { only: pid, compact: true, onDone: (tr, s) => refreshAfterSend(pid, s && s.nct_id) }))
    .then(alignHeld);
}

/* after a sent record lands: the timeline, the match lists and the sent record's match, without a full redraw */
async function refreshAfterSend(pid, nct) {
  if (!current || current.patient.patient_id !== pid) return;
  let d, sum;
  try {
    [d, sum] = await Promise.all([api("/api/patients/" + encodeURIComponent(pid)), api("/api/patients/" + encodeURIComponent(pid) + "/event_summary")]);
  } catch (e) { return; }
  if (!current || current.patient.patient_id !== pid) return;
  const v = keepView();
  d._noEvents = current._noEvents;
  d._pairs = Object.fromEntries(d.candidates.concat(d.ruled_out).map((p) => [p.nct_id, p]));
  current = d;
  if (sum.available) loadTimeline(pid, sum, d.clock);
  pairList("cands", d.candidates, [nct, v.nct], `<div class="empty">None</div>`);
  pairList("outs", d.ruled_out, [nct, v.nct], `<div class="empty">None</div>`);
  showMiss();
  const cnt = { cands: d.candidates.length, outs: d.ruled_out.length };
  document.querySelectorAll("#content button[data-tab]").forEach((b) => { const c = b.querySelector(".c"); if (c) c.textContent = n(cnt[b.dataset.tab]); });
  showPairTab(nct && d.ruled_out.some((p) => p.nct_id === nct) ? "outs" : nct ? "cands" : v.tab || "cands");
  const reopened = v.open.filter((x) => x !== nct && d._pairs[x]).map((x) => togglePair(x, true, false));
  restoreView(v);
  await Promise.all(reopened);
  if (nct && d._pairs[nct]) togglePair(nct, true, false).then(() => {
    const el = document.getElementById("pair-" + nct);
    if (el) { el.classList.remove("flash"); void el.offsetWidth; el.classList.add("flash"); }
  });
}

function showPairTab(which) {
  document.querySelectorAll("#content [data-pane]").forEach((el) => { el.hidden = el.dataset.pane !== which; });
  document.querySelectorAll("#content button[data-tab]").forEach((b) => {
    b.classList.toggle("on", b.dataset.tab === which);
    b.setAttribute("aria-selected", String(b.dataset.tab === which));
  });
}

function reloadPatient() {
  if (!current) return Promise.resolve();
  const v = keepView();
  return openPatient(current.patient.patient_id, v).then(() => {
    const reopened = v.open.map((nct) => togglePair(nct, true, false));
    restoreView(v);
    return Promise.all(reopened);
  });
}

function onContentClick(e) {
  const hd = e.target.closest(".pair > .hd");
  if (hd && !e.target.closest("a")) { togglePair(hd.parentElement.dataset.nct); return; }
  const mk = e.target.closest(".tl .mk[data-m]");
  if (mk) { selectMonth(mk.dataset.m, 0); return; }
  const mo = e.target.closest(".moment[data-i]");
  if (mo && !e.target.closest("a")) { TL.pick = +mo.dataset.i; renderTimeline(); return; }
  const op = e.target.closest("button[data-open]");
  if (op) togglePair(op.dataset.open, true, true);
}
const contentEl = document.getElementById("content");
contentEl.addEventListener("click", onContentClick);
// any change of height in the page or the title row moves a held row: put it back
if (typeof ResizeObserver === "function") {
  const ro = new ResizeObserver(() => alignHeld());
  ro.observe(contentEl);
  const headEl = document.querySelector("main > .head");
  if (headEl) ro.observe(headEl);
}
contentEl.addEventListener("keydown", (e) => {
  if ((e.key === "Enter" || e.key === " ") && e.target.closest(".pair > .hd, .moment")) { e.preventDefault(); onContentClick(e); return; }
  if (TL && (e.key === "ArrowLeft" || e.key === "ArrowRight") && e.target.closest(".tl")) {
    e.preventDefault();
    const i = TL.months.indexOf(TL.sel) + (e.key === "ArrowLeft" ? -1 : 1);
    if (i >= 0 && i < TL.months.length) { selectMonth(TL.months[i], 0); document.getElementById("tl").focus(); }
  }
});

let tlResize = null;
window.addEventListener("resize", () => { clearTimeout(tlResize); tlResize = setTimeout(renderTimeline, 150); });
window.addEventListener("hashchange", () => {
  const t = hashTarget(location.hash);
  if (!t || !current) return;
  if (current._pairs[t]) togglePair(t, true, true);
  else if (showMiss()) holdRow("pairMiss", null);
});
if (hashTarget(location.hash) && "scrollRestoration" in history) history.scrollRestoration = "manual";   // the linked row decides

loadList("");
const pid0 = qs("id");
if (pid0) metaReady.then(() => openPatient(pid0));
