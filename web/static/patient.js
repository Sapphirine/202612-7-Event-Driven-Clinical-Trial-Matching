/* Patient page: demographics, key moments, event timeline, and every trial pair with its
   reasons (ruled out: criteria + evidence; candidate: items left grouped by kind) and history. */
"use strict";
header("/patient");

let current = null;       // patient payload
let evState = { before: null, kind: "", phase: "replay", only: false, rows: [] };

/* ------------------------------------------------------------------ patient list */

function listRows(ps) {
  if (!ps.length) return `<tr><td class="empty">No patient found.</td></tr>`;
  return ps.map((p) => {
    const m = p.moments ? `<span class="muted"> · ${p.moments.ruled_out_by_record} ruled out by a record (${p.moments.by_lab} lab)</span>` : "";
    return `<tr class="click${current && current.patient.patient_id === p.patient_id ? " sel" : ""}" data-id="${esc(p.patient_id)}">` +
      `<td><span class="mono">${esc(shortId(p.patient_id))}</span> <span class="muted">${esc(p.sex || "")} ${p.age != null ? p.age : ""}${p.deceased ? " †" : ""}</span>${m}<br>` +
      `<span class="badge b-cand">${p.candidates} candidate${p.candidates === 1 ? "" : "s"}</span> ` +
      `<span class="badge b-out">${p.ruled_out} ruled out</span>` +
      (p.fewest_left != null ? ` <span class="muted">fewest left: ${p.fewest_left}</span>` : "") + `</td></tr>`;
  }).join("");
}

async function loadList(q) {
  const el = document.getElementById("plist");
  try {
    const d = await api("/api/patients" + (q ? "?q=" + encodeURIComponent(q) : ""));
    document.getElementById("listTitle").textContent = q ? `Ids starting with “${q}”` : "Suggested: candidates that were ruled out by a new record";
    el.innerHTML = listRows(d.patients);
  } catch (e) { el.innerHTML = `<tr><td class="err">${esc(e.message)}</td></tr>`; }
}
document.getElementById("plist").addEventListener("click", (e) => {
  const tr = e.target.closest("tr[data-id]");
  if (tr) openPatient(tr.dataset.id);
});
let qTimer = null;
document.getElementById("q").addEventListener("input", (e) => {
  clearTimeout(qTimer);
  const v = e.target.value.trim().toLowerCase();
  qTimer = setTimeout(() => loadList(v), 200);
});
document.getElementById("q").addEventListener("keydown", (e) => {
  if (e.key === "Enter") { const first = document.querySelector("#plist tr[data-id]"); if (first) openPatient(first.dataset.id); }
});

/* ------------------------------------------------------------------ pair cards */

function evidenceTable(evs) {
  if (!evs || !evs.length) return "";
  return `<div class="evwrap"><table class="ev"><thead><tr><th>Fact</th><th>Value</th><th>When</th><th>Checked against</th></tr></thead><tbody>` +
    evs.map((e) => `<tr><td>${esc(e.fact)}${e.code ? ` <span class="muted mono small">${esc(e.code)}</span>` : ""}</td>` +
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
  return `<div class="small" style="margin-top:2px">${noModel ? "Answer without model" : "Model answer"}: <b>${esc(a.verdict_label || verdictLabel(a.verdict))}</b>${stubTag(a.stub)}` +
    (a.evidence ? ` — “${esc(a.evidence)}”` : "") +
    `<span class="muted">` + (conf != null && !noModel ? ` · confidence ${esc(conf)}` : "") +
    (noModel ? " · decided by rule, no model call" : a.model ? ` · ${esc(a.model)}${a.tier ? " (" + esc(a.tier) + ")" : ""}` : "") + `</span>` +
    (a.outcome && a.outcome !== "applied" ? ` · <span class="muted">${esc(OUTCOME_NOTE[a.outcome] || a.outcome)}</span>` : "") + `</div>`;
}

function failedBlock(p) {
  if (p.deceased && !p.failed.length) return `<div class="crit fail"><div class="txt">The patient died; every pair is closed at the time of death.</div></div>`;
  return p.failed.map((c) =>
    `<div class="crit fail"><div class="txt"><span class="badge b-out">${esc(c.why)}</span> <span class="mono small muted">${esc(critShort(c.criterion_id))}</span> ${esc(c.text)}</div>` +
    (c.rule_text ? `<div class="rule">Rule: ${esc(c.rule_text)}</div>` : "") +
    evidenceTable(c.evidence) +
    (c.evidence_total > c.evidence.length ? `<div class="small muted">showing ${c.evidence.length} of ${c.evidence_total} evidence rows</div>` : "") +
    `</div>`).join("") || `<div class="muted small">No stored reason.</div>`;
}

function pendingBlock(p) {
  if (!p.pending_groups.length) return `<div class="muted small">Nothing left to confirm.</div>`;
  return p.pending_groups.map((g) =>
    `<h3><span class="kind k-${esc(g.kind)}">${esc(g.label)}</span> ${g.items.length}</h3>` +
    g.items.map((c) => `<div class="crit"><div class="txt"><span class="mono small muted">${esc(critShort(c.criterion_id))}</span> ${esc(c.text)}</div>` +
      (c.rule_text ? `<div class="rule">Rule: ${esc(c.rule_text)}</div>` : "") +
      (c.reason ? `<div class="rule muted">Why not a full rule: ${esc(c.reason)}</div>` : "") +
      (c.evidence && c.evidence.length ? `<div class="small" style="margin-top:3px">Why the rule could not decide:</div>${evidenceTable(c.evidence)}` : "") +
      answerLine(c.answer) + `</div>`).join("")).join("");
}

function historyBlock(h) {
  if (!h.length) return `<div class="muted small">No changes recorded.</div>`;
  return h.slice().reverse().map((c) => {
    const quiet = c.change === "reasons_changed" || c.change === "items_changed";
    return `<div class="hist${quiet ? " quiet" : ""}"><div><span class="nowrap num">${dtm(c.ts)}</span> ` +
      `${c.from ? stateBadge(c.from_state, c.from) + '<span class="arrow">→</span>' : '<span class="muted">start </span>'}${stateBadge(c.to_state, c.to)} ` +
      `<span class="mono small muted">${c.criteria.map(critShort).map(esc).join(", ")}</span></div>` +
      `<div class="small">${c.event ? "caused by " + esc(c.event.text) + stubTag(c.event.stub) + ` <span class="muted mono">${esc(c.event.code || "")}</span>` : `<span class="muted">${esc(c.trigger_label)}</span>`}</div></div>`;
  }).join("");
}

function pairCard(p) {
  const ids = p.failed_ids || (p.failed || []).map((c) => c.criterion_id);
  const reason = p.state === "ruled_out"
    ? `<span class="small muted">${p.deceased ? "patient died" : ids.slice(0, 6).map(critShort).map(esc).join(", ") + (ids.length > 6 ? ` +${ids.length - 6}` : "")}</span>`
    : kindChips(p.breakdown);
  return `<div class="pair" id="pair-${esc(p.nct_id)}" data-nct="${esc(p.nct_id)}">` +
    `<div class="hd">${stateBadge(p.state, p.label)} <span class="mono">${esc(p.nct_id)}</span>` +
    `<span class="t" title="${esc(p.title)}">${esc(p.title || "")}</span>${reason}</div>` +
    `<div class="bd" data-body="1"></div></div>`;
}

function pairBody(p) {
  const left = p.state === "ruled_out"
    ? `<h3>Why ruled out (${p.failed.length} criteri${p.failed.length === 1 ? "on" : "a"} fail${p.failed.length === 1 ? "s" : ""})</h3>${failedBlock(p)}` +
      (p.pending ? `<h3 class="muted">Also still open: ${p.pending}</h3>${kindChips(p.breakdown)}` : "")
    : `<h3>Items left to confirm: ${p.pending}</h3>${pendingBlock(p)}`;
  return left +
    `<h3>History of this pair (${p.history.length})</h3>${historyBlock(p.history)}` +
    `<div class="small muted mt">${p.judge.latest_only ? "Criteria of this pair sent to the model (latest request each)" : "Model requests issued for this pair"}: ` +
    `<b>${n(p.judge.requests)}</b>${p.judge.last ? ` (last ${day(p.judge.last)})` : ""} · ` +
    `<a href="/query?trial=${encodeURIComponent(p.nct_id)}">trial criteria and candidates</a></div>`;
}

/* a patient can have ~1,400 pairs: show the first PAIRS_SHOWN of each column (all of them when a linked
   pair is further down), and a button for the rest */
const PAIRS_SHOWN = 50;
function pairList(id, list, target, empty) {
  const el = document.getElementById(id);
  if (!list.length) { el.innerHTML = empty; return; }
  const k = target ? list.findIndex((p) => p.nct_id === target) : -1;
  const shown = k >= PAIRS_SHOWN ? list.length : Math.min(PAIRS_SHOWN, list.length);
  el.innerHTML = list.slice(0, shown).map(pairCard).join("") +
    (shown < list.length ? `<button class="more mt">Show all ${n(list.length)} (${n(list.length - shown)} more)</button>` : "");
  const btn = el.querySelector("button.more");
  if (btn) btn.addEventListener("click", (e) => {
    e.stopPropagation();
    btn.insertAdjacentHTML("beforebegin", list.slice(shown).map(pairCard).join(""));
    btn.remove();
  });
}

/* the details of a pair are fetched when it is opened (a patient can have ~1,400 pairs) */
async function fillPair(nct, body) {
  const pid = current.patient.patient_id;
  body.innerHTML = `<div class="empty">loading…</div>`;
  body.dataset.filled = "1";
  try {
    const p = await api(`/api/patients/${encodeURIComponent(pid)}/pairs/${encodeURIComponent(nct)}`);
    if (!current || current.patient.patient_id !== pid) return;
    body.innerHTML = pairBody(p);
  } catch (e) {
    body.innerHTML = `<div class="err">${esc(e.message)}</div>`;
    delete body.dataset.filled;   // try again on the next open
  }
}

function togglePair(nct, open, scroll) {
  let el = document.getElementById("pair-" + nct);
  if (!el && current && current._pairs[nct]) {   // a pair behind "Show all": render the rest first
    document.querySelectorAll("#content button.more").forEach((b) => b.click());
    el = document.getElementById("pair-" + nct);
  }
  if (!el || !current) return Promise.resolve();
  const body = el.querySelector("[data-body]");
  const willOpen = open === undefined ? !el.classList.contains("open") : open;
  const done = willOpen && !body.dataset.filled ? fillPair(nct, body) : Promise.resolve();
  el.classList.toggle("open", willOpen);
  if (willOpen && scroll) {
    el.scrollIntoView({ behavior: "smooth", block: "start" });
    el.classList.remove("flash"); void el.offsetWidth; el.classList.add("flash");
    history.replaceState(null, "", location.pathname + location.search + "#" + nct);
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

function timelineSvg(sum, clock) {
  const ms = months("2016-11", (clock || "2026-10").slice(0, 7));
  const byM = Object.fromEntries((sum.months || []).map((r) => [r.month, r.by_kind]));
  const chM = Object.fromEntries((sum.change_months || []).map((r) => [r.month, r]));
  const kinds = Object.keys(sum.kinds || {});
  const tot = ms.map((m) => Object.values(byM[m] || {}).reduce((a, b) => a + b, 0));
  const W = 900, H = 190, L = 40, R = 6, T = 6, B = 40;
  const yMax = niceMax(Math.max(...tot, 1));
  const bw = (W - L - R) / ms.length;
  let s = `<svg class="chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="events per month"><g class="grid">`;
  for (let k = 0; k <= 2; k++) { const v = (yMax * k) / 2; const yy = T + (H - T - B) * (1 - v / yMax); s += `<line x1="${L}" x2="${W - R}" y1="${yy}" y2="${yy}"/><text x="${L - 4}" y="${yy + 4}" text-anchor="end">${fmtTick(v)}</text>`; }
  s += `</g>`;
  ms.forEach((m, i) => {
    let y0 = H - B;
    for (const k of kinds) {
      const v = (byM[m] || {})[k] || 0;
      if (!v) continue;
      const h = (H - T - B) * (v / yMax);
      s += `<rect x="${(L + i * bw).toFixed(1)}" y="${(y0 - h).toFixed(1)}" width="${Math.max(1, bw - 0.6).toFixed(1)}" height="${h.toFixed(1)}" fill="${EVENT_COLOR[k] || "#999"}"><title>${m} ${esc(sum.kinds[k].label)}: ${v}</title></rect>`;
      y0 -= h;
    }
    const c = chM[m];
    if (c) {
      const out = c.ruled_out || 0, back = (c.back_to_candidate || 0) + (c.admitted_candidate || 0);
      if (out) s += `<rect x="${(L + i * bw).toFixed(1)}" y="${H - B + 4}" width="${Math.max(2, bw - 0.6).toFixed(1)}" height="8" fill="#a63d32"><title>${m}: ${out} pair(s) candidate → ruled out</title></rect>`;
      if (back) s += `<rect x="${(L + i * bw).toFixed(1)}" y="${H - B + 13}" width="${Math.max(2, bw - 0.6).toFixed(1)}" height="8" fill="#1f6fb8"><title>${m}: ${back} pair(s) became candidates</title></rect>`;
    }
    if (m.endsWith("-01")) s += `<text x="${L + i * bw}" y="${H - 4}">${m.slice(0, 4)}</text>`;
  });
  s += `<text x="2" y="${H - B + 11}" style="fill:#a63d32">out</text><text x="2" y="${H - B + 20}" style="fill:#1f6fb8">cand</text></svg>`;
  s += `<div class="legend">${kinds.map((k) => `<span><i style="background:${EVENT_COLOR[k] || "#999"}"></i>${esc(sum.kinds[k].label)} ${n(sum.kinds[k].events)}</span>`).join("")}</div>`;
  return s;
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
    if (!d.available) { box.innerHTML = `<tr><td colspan="4" class="empty">The events table is not loaded (scripts/web_load_events.py).</td></tr>`; return; }
    evState.rows = evState.rows.concat(d.events);
    evState.before = d.next_before;
    box.innerHTML = evState.rows.length ? evState.rows.map((e) =>
      `<tr class="${e.changes ? "sel" : ""}"><td class="nowrap num">${dtm(e.ts)}</td><td class="nowrap"><i style="display:inline-block;width:9px;height:9px;border-radius:2px;background:${EVENT_COLOR[e.kind] || "#999"}"></i> ${esc(e.kind_label)}</td>` +
      `<td>${esc(e.text)} <span class="muted mono small">${esc(e.code || "")}</span></td>` +
      `<td class="right">${e.changes ? `<b>${e.changes} pair change${e.changes > 1 ? "s" : ""}</b>` : ""}</td></tr>`).join("")
      : `<tr><td colspan="4" class="empty">${current._noEvents ? "Records of this patient are not loaded." : "No events."}</td></tr>`;
    document.getElementById("evMore").style.display = d.next_before ? "" : "none";
  } catch (e) { box.innerHTML = `<tr><td colspan="4" class="err">${esc(e.message)}</td></tr>`; }
}

/* ------------------------------------------------------------------ page */

async function openPatient(pid, nctFromHash) {
  setQs("id", pid);
  const content = document.getElementById("content");
  content.innerHTML = `<div class="panel"><div class="empty">loading ${esc(shortId(pid))}…</div></div>`;
  let d, sum;
  try {
    [d, sum] = await Promise.all([api("/api/patients/" + encodeURIComponent(pid)),
                                  api("/api/patients/" + encodeURIComponent(pid) + "/event_summary")]);
  } catch (e) { content.innerHTML = `<div class="panel err">${esc(e.message)}</div>`; return; }
  current = d;
  const noEvents = sum.available && !Object.keys(sum.phases || {}).length;
  current._noEvents = noEvents;
  current._pairs = Object.fromEntries(d.candidates.concat(d.ruled_out).map((p) => [p.nct_id, p]));
  document.querySelectorAll("#plist tr[data-id]").forEach((tr) => tr.classList.toggle("sel", tr.dataset.id === pid));
  const pt = d.patient, c = d.counts;
  const b = c.candidates_by_items_left || {};
  const kindOpts = Object.entries(sum.kinds || {}).map(([k, v]) => `<option value="${esc(k)}">${esc(v.label)}</option>`).join("");
  content.innerHTML =
    `<div class="panel"><div class="row" style="justify-content:space-between">` +
    `<h1 style="margin:0">Patient <span class="mono">${esc(pt.patient_id)}</span></h1>` +
    `<span class="row small"><span class="muted">simulated clock ${day(d.clock)} · loaded ${new Date().toTimeString().slice(0, 8)}</span>` +
    `<button id="reload" title="fetch this patient again (during a live replay the pairs change)">Reload</button></span></div>` +
    `<div class="row small" style="gap:16px;margin-top:6px">` +
    `<span><b>${esc(pt.sex === "F" ? "Female" : pt.sex === "M" ? "Male" : pt.sex || "?")}</b>, ${pt.age_at_clock != null ? pt.age_at_clock + " years" : "age ?"}${pt.deceased_by_clock ? " at death" : ""}</span>` +
    `<span>born ${esc(pt.birth_date || "?")}</span>` + (pt.death_date ? `<span style="color:var(--out)">died ${esc(pt.death_date)}</span>` : "") +
    `<span>race ${esc(pt.race || "?")}, ${esc(pt.ethnicity || "?")}</span><span>cohort ${esc(pt.cohort || "?")}</span>` +
    `<span>${n((sum.phases && sum.phases.history || {}).events)} history + ${n((sum.phases && sum.phases.replay || {}).events)} replayed records</span></div>` +
    `<div class="row" style="gap:8px;margin-top:8px"><span class="badge b-cand">${c.candidates} candidates</span>` +
    ["0", "1", "2", "3+"].map((k) => `<span class="muted small">${k} left: <b>${b[k] || 0}</b></span>`).join("") +
    `<span class="badge b-out">${c.ruled_out} ruled out</span><span class="muted small">${n(c.status_changes)} status changes · ` +
    `${n(c.judge_requests)} ${c.judge_latest_only ? "criteria sent to the model" : "model requests"}` +
    (c.answers != null ? ` · ${n(c.answers)} model answers applied` : "") + `</span></div></div>` +

    `<div class="panel mt"><h2>Records per month in the replay window, and pair changes <span class="muted small">(hover for numbers)</span></h2>${!sum.available ? '<div class="empty">Events table not loaded.</div>' : noEvents ? `<div class="empty">This patient's records are not in ${esc((META && META.events_schema) || "the")}.events (only the patients loaded by scripts/web_load_events.py are). Status changes, reasons and history below come from the stream and are complete.</div>` : timelineSvg(sum, d.clock)}</div>` +
    `<div class="panel mt"><h2>Key moments: a new record or the passing of time changed a pair <span class="muted small">(newest first; click to open the pair)</span></h2><div id="moments" class="scroll" style="max-height:240px"></div></div>` +

    `<div class="grid g2w mt"><div class="panel"><h2>Candidates (${d.candidates.length}) <span class="muted small">fewest items left first</span></h2><div id="cands"></div></div>` +
    `<div class="panel"><h2>Ruled out (${d.ruled_out.length}) <span class="muted small">most recent first</span></h2><div id="outs"></div></div></div>` +

    `<div class="panel mt"><div class="row" style="justify-content:space-between"><h2 style="margin:0">Records (newest first)</h2>` +
    `<div class="row small"><select id="evPhase"><option value="replay">replay window</option><option value="history">history (before 2016-11)</option><option value="all">all</option></select>` +
    `<select id="evKind"><option value="">all kinds</option>${kindOpts}</select>` +
    `<label><input type="checkbox" id="evOnly"> only records that changed a pair</label></div></div>` +
    `<div class="tbl-wrap scroll" style="max-height:420px"><table class="mt small"><thead><tr><th>Sim. time</th><th>Kind</th><th>Record</th><th></th></tr></thead><tbody id="evRows"></tbody></table></div>` +
    `<button id="evMore" class="mt">Load older</button></div>`;

  const mom = d.moments.slice().reverse();
  document.getElementById("moments").innerHTML = mom.length ? mom.map((m) =>
    `<div class="moment" data-nct="${esc(m.nct_id)}"><div><span class="nowrap num">${day(m.ts)}</span> <span class="mono">${esc(m.nct_id)}</span> ` +
    `${m.from ? stateBadge(m.from_state, m.from) + '<span class="arrow">→</span>' : ""}${stateBadge(m.to_state, m.to)} ` +
    `<span class="mono small muted">${m.criteria.map(critShort).map(esc).join(", ")}</span></div>` +
    `<div class="small">${m.event ? "caused by " + esc(m.event.text) + stubTag(m.event.stub) : `<span class="muted">${esc(m.trigger_label)}</span>`}</div></div>`).join("")
    : `<div class="empty">No status flips after the initial load.</div>`;
  const target0 = nctFromHash || decodeURIComponent((location.hash || "").slice(1));
  pairList("cands", d.candidates, target0, `<div class="empty">No candidate trials.</div>`);
  pairList("outs", d.ruled_out, target0, `<div class="empty">None.</div>`);

  document.getElementById("evPhase").addEventListener("change", (e) => { evState.phase = e.target.value; loadEvents(true); });
  document.getElementById("evKind").addEventListener("change", (e) => { evState.kind = e.target.value; loadEvents(true); });
  document.getElementById("evOnly").addEventListener("change", (e) => { evState.only = e.target.checked; loadEvents(true); });
  document.getElementById("evMore").addEventListener("click", () => loadEvents(false));
  document.getElementById("reload").addEventListener("click", () => {
    const open = [...document.querySelectorAll(".pair.open")].map((el) => el.dataset.nct);
    const y = window.scrollY;
    openPatient(pid).then(() => Promise.all(open.map((nct) => togglePair(nct, true, false))))
      .then(() => window.scrollTo(0, y));
  });
  evState = { before: null, kind: "", phase: "replay", only: false, rows: [] };
  loadEvents(true);

  const target = nctFromHash || decodeURIComponent((location.hash || "").slice(1));
  if (target && current._pairs[target]) togglePair(target, true, true);
}

function onContentClick(e) {
  const hd = e.target.closest(".pair > .hd");
  if (hd) { togglePair(hd.parentElement.dataset.nct); return; }
  const mo = e.target.closest(".moment[data-nct]");
  if (mo) togglePair(mo.dataset.nct, true, true);
}

document.getElementById("content").addEventListener("click", onContentClick);

window.addEventListener("hashchange", () => {
  const t = decodeURIComponent((location.hash || "").slice(1));
  if (t && current && current._pairs[t]) togglePair(t, true, true);
});

loadList("");
const pid0 = qs("id");
if (pid0) metaReady.then(() => openPatient(pid0));
