/* Shared helpers for the three pages: header, fetch, formatting, labels and small SVG charts. */
"use strict";

const NOTICE = "Synthetic patients (Synthea) · research prototype · not medical advice. " +
  "The system narrows and explains: a pair is either ruled out or a candidate with items left to confirm.";

/* pair_status.breakdown counts a free-text item as "text" whether or not the model has answered it
   ("unknown" answers leave it open), so the chip says "Free text (model)"; the opened pair splits it into
   "Awaiting model answer" and "Model answer: cannot tell" (groups from the API). */
const KIND_LABEL = {
  text: "Free text (model)", text_unknown: "Answered: cannot tell", human: "Needs a person",
  data_missing: "Not in the data", partial_rule: "Opaque part of a rule", rule_unknown: "Rule result unknown",
  unclear_polarity: "Unclear inc/exc",
};
const KIND_COLOR = {
  text: "#7a4fb5", text_unknown: "#9b7fc8", human: "#b26b00", data_missing: "#6d7883", partial_rule: "#2a8a8a",
  rule_unknown: "#c0507a", unclear_polarity: "#8a8a2a",
};
const VERDICT_LABEL = { met: "met", not_met: "not met", unknown: "cannot tell" };
function verdictLabel(v) { return VERDICT_LABEL[v] || (v == null ? "?" : String(v)); }
const EVENT_COLOR = {
  observation: "#5b8fd0", procedure: "#2a8a8a", encounter: "#b8c2cc", medication_start: "#b26b00",
  medication_stop: "#e0b878", condition_onset: "#a63d32", condition_resolved: "#e3a39a", death: "#000",
};
const BUCKET_COLOR = { "0": "#0f4c8a", "1": "#2f72bd", "2": "#6a9fd6", "3+": "#b3cdea" };

/* Marker shown on every answer, answer-caused change or answer-dependent count that comes from the
   deterministic test stub (model "stub-v1"), so no screenshot can pass stub output off as model output. */
const STUB_TAG = `<span class="stub" title="Produced by the deterministic test stub (stub-v1), not by a language model">TEST ANSWER \u00b7 not a model</span>`;
function stubTag(on) { return on ? " " + STUB_TAG : ""; }

let META = null;   // filled from /api/meta
const metaReady = fetch("/api/meta").then((r) => (r.ok ? r.json() : null)).catch(() => null).then((m) => {
  META = m;
  if (!m) return m;
  const a = m.answers || {};
  const chip = document.getElementById("schemaChip");
  if (chip) {
    chip.textContent = "schema " + m.schema + (m.rules && m.rules.name ? " \u00b7 rules " + m.rules.name : "");
    const real = (a.models || []).filter((x) => !/^stub/i.test(x));
    chip.title = (a.models || []).length ? "model answers in this schema: " + a.models.join(", ") : "no model answers in this schema";
    if (real.length) chip.textContent += " \u00b7 answers: " + real.join(", ");
  }
  const notice = document.querySelector(".notice");
  if (a.any_stub) {
    const txt = a.all_stub
      ? `All model answers in schema \u201c${esc(m.schema)}\u201d are TEST ANSWERS from the deterministic stub (${esc(a.models.join(", "))}), not a language model. Changes they caused are not real judgements.`
      : `Some model answers in schema \u201c${esc(m.schema)}\u201d come from the test stub; they are marked TEST ANSWER.`;
    if (notice) notice.insertAdjacentHTML("afterend", `<div class="stubbanner" role="alert">${txt}</div>`);
  }
  const ru = m.rules || {};
  if (ru.ok === false && notice) {
    notice.insertAdjacentHTML("afterend", `<div class="stubbanner" role="alert">Only ${pct(ru.share, 0)} of the ` +
      `${n(ru.criteria)} criteria of schema \u201c${esc(m.schema)}\u201d are in the loaded rule set \u201c${esc(ru.name)}\u201d: ` +
      `rule text and thresholds will be missing. Restart the service with the stream's rule set (jobs/12_serve.py --rules \u2026).</div>`);
  }
  return m;
});

function header(active) {
  const nav = [["/", "Dashboard"], ["/patient", "Patient"], ["/query", "Query"]]
    .map(([h, t]) => `<a href="${h}" class="${active === h ? "on" : ""}">${t}</a>`).join("");
  document.body.insertAdjacentHTML("afterbegin",
    `<div class="top"><span class="brand">Event-Driven Clinical Trial Matching</span><nav>${nav}</nav>` +
    `<span class="sp"></span><span class="chip" id="schemaChip">EECS E6893 \u00b7 demo</span></div>` +
    `<div class="notice" role="note">${NOTICE}</div>`);
}

async function api(path) {
  const r = await fetch(path, { headers: { Accept: "application/json" } });
  if (!r.ok) {
    let msg = r.status + " " + r.statusText;
    try { const j = await r.json(); if (j.detail) msg = j.detail; } catch (e) { /* not JSON */ }
    throw new Error(msg);
  }
  return r.json();
}

function esc(s) {
  if (s === null || s === undefined) return "";
  return String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}
const nf = new Intl.NumberFormat("en-US");
function n(x) { return x === null || x === undefined ? "–" : nf.format(x); }
function n1(x) { return x === null || x === undefined ? "–" : nf.format(Math.round(x * 10) / 10); }
function pct(x, d = 0) { return x === null || x === undefined ? "–" : (100 * x).toFixed(d) + "%"; }
function day(iso) { return iso ? iso.slice(0, 10) : "–"; }
function dtm(iso) { return iso ? iso.slice(0, 10) + " " + iso.slice(11, 16) : "–"; }
function shortId(pid) { return pid ? pid.slice(0, 8) : ""; }
function ago(iso, nowIso) {
  if (!iso) return "–";
  const s = ((nowIso ? Date.parse(nowIso) : Date.now()) - Date.parse(iso)) / 1000;
  if (s < 90) return Math.max(0, Math.round(s)) + " s ago";
  if (s < 5400) return Math.round(s / 60) + " min ago";
  if (s < 172800) return Math.round(s / 3600) + " h ago";
  return Math.round(s / 86400) + " days ago";
}
function stateBadge(state, label) {
  const cls = state === "candidate" ? "b-cand" : state === "ruled_out" ? "b-out" : "b-none";
  return `<span class="badge ${cls}">${esc(label)}</span>`;
}
function kindChips(breakdown) {
  return Object.entries(breakdown || {}).sort((a, b) => b[1] - a[1])
    .map(([k, v]) => `<span class="kind k-${esc(k)}" title="${esc(KIND_LABEL[k] || k)}">${esc(KIND_LABEL[k] || k)} ${v}</span>`).join("");
}
function patientLink(pid, extra) {
  return `<a href="/patient?id=${encodeURIComponent(pid)}${extra || ""}" class="mono" title="${esc(pid)}">${esc(shortId(pid))}</a>`;
}
function trialLink(nct) { return `<a href="/query?trial=${encodeURIComponent(nct)}" class="mono">${esc(nct)}</a>`; }
function critShort(cid) { const p = String(cid).split(":"); return p.length >= 3 ? p[1] + ":" + p[2] : cid; }

/* ------------------------------------------------------------------ SVG charts */

function niceMax(v) {
  if (!(v > 0)) return 1;
  const p = Math.pow(10, Math.floor(Math.log10(v)));
  for (const m of [1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10]) if (m * p >= v) return m * p;
  return 10 * p;
}
function fmtTick(v) {
  if (Math.abs(v) >= 1e6) return (v / 1e6).toFixed(v % 1e6 ? 1 : 0) + "M";
  if (Math.abs(v) >= 1e3) return (v / 1e3).toFixed(v % 1e3 ? 1 : 0) + "k";
  return String(Math.round(v * 100) / 100);
}

/* lineChart(el, {labels:[...], series:[{name,color,values:[...],dash}], height, yMax, yFmt, xEvery}) */
function lineChart(el, o) {
  const W = 640, H = o.height || 200, L = 44, R = 10, T = 10, B = 24;
  const labels = o.labels || [];
  const nPts = labels.length;
  const all = o.series.flatMap((s) => s.values.filter((v) => v !== null && v !== undefined));
  const yMax = o.yMax || niceMax(Math.max(...all, 0));
  const x = (i) => L + (nPts <= 1 ? 0 : (i * (W - L - R)) / (nPts - 1));
  const y = (v) => T + (H - T - B) * (1 - v / yMax);
  const yf = o.yFmt || fmtTick;
  let s = `<svg class="chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(o.title || "chart")}"><g class="grid">`;
  for (let k = 0; k <= 4; k++) {
    const v = (yMax * k) / 4;
    s += `<line x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}"/><text x="${L - 5}" y="${y(v) + 4}" text-anchor="end">${esc(yf(v))}</text>`;
  }
  s += `</g>`;
  const every = o.xEvery || Math.max(1, Math.ceil(nPts / 8));
  labels.forEach((lb, i) => {
    if (i % every === 0 || i === nPts - 1 && nPts < 30)
      s += `<text x="${x(i)}" y="${H - 6}" text-anchor="middle">${esc(lb)}</text>`;
  });
  for (const se of o.series) {
    let d = "";
    se.values.forEach((v, i) => {
      if (v === null || v === undefined) return;
      d += (d ? "L" : "M") + x(i).toFixed(1) + "," + y(v).toFixed(1);
    });
    s += `<path d="${d}" fill="none" stroke="${se.color}" stroke-width="${se.width || 2}" ${se.dash ? `stroke-dasharray="${se.dash}"` : ""}/>`;
    if (nPts <= 40) se.values.forEach((v, i) => { if (v !== null && v !== undefined) s += `<circle cx="${x(i)}" cy="${y(v)}" r="2.4" fill="${se.color}"/>`; });
  }
  s += `</svg>`;
  s += `<div class="legend">${o.series.map((se) => `<span><i style="background:${se.color}"></i>${esc(se.name)}</span>`).join("")}</div>`;
  el.innerHTML = s;
}

/* barChart(el, {labels, values, color, height, yFmt, title, colors}) */
function barChart(el, o) {
  const W = 640, H = o.height || 150, L = 44, R = 6, T = 8, B = 20;
  const vals = o.values;
  const yMax = o.yMax || niceMax(Math.max(...vals.map((v) => v || 0), 0));
  const bw = (W - L - R) / Math.max(vals.length, 1);
  const y = (v) => T + (H - T - B) * (1 - v / yMax);
  const yf = o.yFmt || fmtTick;
  let s = `<svg class="chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(o.title || "chart")}"><g class="grid">`;
  for (let k = 0; k <= 2; k++) {
    const v = (yMax * k) / 2;
    s += `<line x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}"/><text x="${L - 5}" y="${y(v) + 4}" text-anchor="end">${esc(yf(v))}</text>`;
  }
  s += `</g>`;
  vals.forEach((v, i) => {
    const h = Math.max(0, (H - T - B) * ((v || 0) / yMax));
    const c = o.colors ? o.colors[i] : o.color || "#1f6fb8";
    s += `<rect x="${(L + i * bw + 0.5).toFixed(1)}" y="${(H - B - h).toFixed(1)}" width="${Math.max(1, bw - 1).toFixed(1)}" height="${h.toFixed(1)}" fill="${c}"><title>${esc((o.labels || [])[i])}: ${esc(n1(v))}</title></rect>`;
  });
  const lb = o.labels || [];
  const every = Math.max(1, Math.ceil(lb.length / 8));
  lb.forEach((t, i) => { if (i % every === 0) s += `<text x="${L + i * bw + bw / 2}" y="${H - 5}" text-anchor="middle">${esc(t)}</text>`; });
  el.innerHTML = s + `</svg>`;
}

/* stacked horizontal bar: parts [{label, value, color}] */
function stackBar(parts) {
  const tot = parts.reduce((a, p) => a + (p.value || 0), 0) || 1;
  return `<div class="bar">${parts.map((p) => `<span style="width:${(100 * (p.value || 0)) / tot}%;background:${p.color}" title="${esc(p.label)}: ${n(p.value)}"></span>`).join("")}</div>` +
    `<div class="legend">${parts.map((p) => `<span><i style="background:${p.color}"></i>${esc(p.label)} <b class="num">${n(p.value)}</b></span>`).join("")}</div>`;
}

function qs(name) { return new URLSearchParams(location.search).get(name); }
function setQs(name, value) {
  const u = new URL(location.href);
  if (value) u.searchParams.set(name, value); else u.searchParams.delete(name);
  history.replaceState(null, "", u);
}
