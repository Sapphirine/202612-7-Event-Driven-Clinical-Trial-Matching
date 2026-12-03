/* Shared helpers for the pages: top bar, theme, keyboard, run status and heartbeat, fetch, formatting, state chips,
   charts. */
"use strict";

const NOTICE = "Synthetic patients · research prototype · not medical advice";

/* the items left to confirm on a candidate pair, by kind (pair_status.breakdown). A free-text item stays
   "text" whether or not the model answered it ("cannot tell" leaves it open); an opened pair splits it. */
const KIND_LABEL = {
  text: "model question", text_unknown: "model: cannot tell", human: "needs a person",
  data_missing: "not in the data", partial_rule: "unreadable part of a rule", rule_unknown: "rule: no value yet",
  unclear_polarity: "inclusion or exclusion unclear",
};
const VERDICT_LABEL = { met: "met", not_met: "not met", unknown: "cannot tell" };
function verdictLabel(v) { return VERDICT_LABEL[v] || (v == null ? "?" : String(v)); }

/* Marker on every answer, answer-caused change or answer-dependent count that comes from the
   deterministic test stub (model "stub-v1"), so no screenshot can pass stub output off as model output. */
const STUB_TAG = `<span class="stub" title="Deterministic test stub (stub-v1), not a language model">stub</span>`;
function stubTag(on) { return on ? " " + STUB_TAG : ""; }

/* ------------------------------------------------------------------ preferences: presenter view, theme */
function pref(key, val) {
  try {
    if (val === undefined) return localStorage.getItem(key);
    if (val === null) localStorage.removeItem(key); else localStorage.setItem(key, val);
  } catch (e) { /* storage blocked: the choice lasts for this page only */ }
  return null;
}
const PRESENT = (() => {
  const q = new URLSearchParams(location.search).get("present");
  if (q === "1") pref("ctmPresent", "1");
  if (q === "0") pref("ctmPresent", null);
  return q === "1" || (q !== "0" && pref("ctmPresent") === "1");
})();
if (PRESENT) document.documentElement.classList.add("present");

/* no stored choice: follow the system (the CSS media query); a stored choice wins both ways */
const Theme = {
  get() {
    const t = document.documentElement.dataset.theme;
    if (t) return t;
    return window.matchMedia && matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";
  },
  set(t) {
    document.documentElement.dataset.theme = t;
    pref("ctmTheme", t);
    const b = document.getElementById("themeBtn");
    if (b) { b.innerHTML = Theme.icon(); b.setAttribute("aria-label", t === "dark" ? "Light theme" : "Dark theme"); b.title = b.getAttribute("aria-label"); }
    document.dispatchEvent(new CustomEvent("themechange"));
  },
  icon() {
    return Theme.get() === "dark"
      ? `<svg width="16" height="16" viewBox="0 0 16 16" aria-hidden="true"><circle cx="8" cy="8" r="3" fill="none" stroke="currentColor" stroke-width="1.4"/><path d="M8 1.5v1.6M8 12.9v1.6M1.5 8h1.6M12.9 8h1.6M3.4 3.4l1.1 1.1M11.5 11.5l1.1 1.1M3.4 12.6l1.1-1.1M11.5 4.5l1.1-1.1" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"/></svg>`
      : `<svg width="16" height="16" viewBox="0 0 16 16" aria-hidden="true"><path d="M13.2 9.6A5.6 5.6 0 0 1 6.4 2.8a5.6 5.6 0 1 0 6.8 6.8z" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linejoin="round"/></svg>`;
  },
};
(() => { const q = new URLSearchParams(location.search).get("theme"); if (q === "dark" || q === "light") pref("ctmTheme", q); })();
(() => { const t = pref("ctmTheme"); if (t === "dark" || t === "light") document.documentElement.dataset.theme = t; })();
if (window.matchMedia) {
  const mq = matchMedia("(prefers-color-scheme: dark)");
  const onSys = () => { if (!pref("ctmTheme")) document.dispatchEvent(new CustomEvent("themechange")); };
  if (mq.addEventListener) mq.addEventListener("change", onSys); else if (mq.addListener) mq.addListener(onSys);
}

/* ------------------------------------------------------------------ top bar, sub-header and footer */
const NAV = [["/", "Live", "l"], ["/patient", "Patients", "p"], ["/query", "Trials", "t"], ["/how", "How it works", "h"]];
const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

function header(active) {
  const nav = NAV.map(([h, t]) => `<a href="${h}" class="${active === h ? "on" : ""}"${active === h ? ' aria-current="page"' : ""}>${t}</a>`).join("");
  document.body.insertAdjacentHTML("afterbegin",
    `<a class="skip" href="#main">Skip to content</a>` +
    `<header class="top"><div class="top-in">` +
    `<a class="brand" href="/"><svg width="14" height="14" viewBox="0 0 14 14" aria-hidden="true"><circle cx="4" cy="7" r="3" fill="none" stroke="currentColor" stroke-width="1.5"/>` +
    `<circle cx="10" cy="7" r="3" fill="currentColor"/></svg>Trial matching</a>` +
    `<nav class="nav" aria-label="Pages">${nav}</nav>` +
    `<div id="runstate" class="status" role="status" aria-live="polite"><span class="dot"></span><span class="faint">&hellip;</span></div>` +
    `<button type="button" class="iconbtn" id="themeBtn"></button>` +
    `</div></header>`);
  document.body.insertAdjacentHTML("beforeend",
    `<footer class="foot"><span>${NOTICE}</span><span class="ds" id="schemaChip"></span>` +
    `<span class="keys"><button type="button" class="link" id="keysBtn"><kbd>?</kbd> Shortcuts</button></span>` +
    `<button type="button" id="presentBtn" class="link">${PRESENT ? "Exit presenter" : "Presenter"}</button></footer>`);
  const tb = document.getElementById("themeBtn");
  tb.innerHTML = Theme.icon();
  tb.setAttribute("aria-label", Theme.get() === "dark" ? "Light theme" : "Dark theme");
  tb.title = tb.getAttribute("aria-label");
  tb.addEventListener("click", () => Theme.set(Theme.get() === "dark" ? "light" : "dark"));
  document.getElementById("presentBtn").addEventListener("click", () => {
    const u = new URL(location.href);
    u.searchParams.set("present", PRESENT ? "0" : "1");
    location.href = u.toString();
  });
  document.getElementById("keysBtn").addEventListener("click", () => Keys.sheet(true));
  const m = document.querySelector("main");
  if (m && !m.id) m.id = "main";
  stickyHead();
}

/* the page title row sticks under the top bar; once stuck it also names the patient or trial in view */
function stickyHead() {
  const h = document.querySelector("main > .head");
  if (!h) return;
  if (!h.querySelector(".ctx")) h.querySelector("h1").insertAdjacentHTML("afterend", `<span class="ctx" id="ctx"></span>`);
  const on = () => h.classList.toggle("stuck", window.scrollY > 24);
  window.addEventListener("scroll", on, { passive: true });
  on();
}
function setContext(text) { const c = document.getElementById("ctx"); if (c) c.textContent = text || ""; }

let META = null;   // filled from /api/meta
const metaReady = fetch("/api/meta").then((r) => (r.ok ? r.json() : null)).catch(() => null).then((m) => {
  META = m;
  if (!m) return m;
  const a = m.answers || {};
  const chip = document.getElementById("schemaChip");
  if (chip) {
    const real = (a.models || []).filter((x) => !/^stub/i.test(x));
    chip.textContent = [m.rules && m.rules.name, real.join(", ")].filter(Boolean).join(" · ");
  }
  Run.dataset = m.schema;
  Run.render();
  const top = document.querySelector(".top");
  const ru = m.rules || {};
  if (ru.ok === false && top) top.insertAdjacentHTML("afterend", `<div class="alert" role="alert">Rule set mismatch: ${pct(ru.share, 0)} of criteria covered</div>`);
  return m;
});

/* ------------------------------------------------------------------ fetch */
async function api(path, opts) {
  const r = await fetch(path, Object.assign({ headers: { Accept: "application/json" } }, opts || {}));
  if (!r.ok) {
    let msg = r.status + " " + r.statusText;
    try { const j = await r.json(); if (j.detail) msg = typeof j.detail === "string" ? j.detail : JSON.stringify(j.detail); } catch (e) { /* not JSON */ }
    const err = new Error(msg);
    err.status = r.status;
    throw err;
  }
  return r.json();
}
/* Endpoints that exist only in some set-ups (pipeline facts, demo controls). The service lists its routes
   once, so a page does not ask for a missing one (a 404 would also show as a console error). */
let CAPS = null;
const capsReady = fetch("/api/capabilities").then((r) => (r.ok ? r.json() : null)).catch(() => null).then((c) => { CAPS = c; return c; });
async function hasRoute(path) {
  const c = await capsReady;
  if (!c || !Array.isArray(c.routes)) return true;   // unknown: ask and treat a 404 as missing
  return c.routes.some((r) => r === path || (r.includes("{") && path.startsWith(r.slice(0, r.indexOf("{")))));
}
/* null when the endpoint is not there (not listed, 404, or 405 for a missing POST) */
async function optionalApi(path, opts) {
  if (!(await hasRoute(path.split("?")[0]))) return null;
  try { return await api(path, opts); } catch (e) { if (e.status === 404 || e.status === 405) return null; throw e; }
}

/* ------------------------------------------------------------------ formatting */
function esc(s) {
  if (s === null || s === undefined) return "";
  return String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}
const nf = new Intl.NumberFormat("en-US");
function n(x) { return x === null || x === undefined || Number.isNaN(x) ? "–" : nf.format(x); }
function n1(x) { return x === null || x === undefined ? "–" : nf.format(Math.round(x * 10) / 10); }
function pct(x, d = 0) { return x === null || x === undefined || !Number.isFinite(x) ? "–" : (100 * x).toFixed(d) + "%"; }
function day(iso) { return iso ? iso.slice(0, 10) : "–"; }
function dtm(iso) { return iso ? iso.slice(0, 10) + " " + iso.slice(11, 16) : "–"; }
function hms(d) { return d.toTimeString().slice(0, 8); }
function localDT(iso) {
  if (!iso) return "–";
  const d = new Date(Date.parse(iso)), p = (x) => String(x).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}`;
}
function shortId(pid) { return pid ? pid.slice(0, 8) : ""; }
function dur(s) {
  if (s === null || s === undefined || !Number.isFinite(s)) return "–";
  s = Math.max(0, s);
  if (s < 90) return Math.round(s) + " s";
  if (s < 5400) return Math.round(s / 60) + " min";
  if (s < 172800) return Math.round(s / 3600) + " h";
  return Math.round(s / 86400) + " days";
}
function ago(iso, nowIso) {
  if (!iso) return "–";
  return dur(((nowIso ? Date.parse(nowIso) : Date.now()) - Date.parse(iso)) / 1000) + " ago";
}
/* "7 d ago", "12 s ago": fits a narrow cell */
function agoShort(iso, nowIso) {
  if (!iso) return "–";
  return dur(((nowIso ? Date.parse(nowIso) : Date.now()) - Date.parse(iso)) / 1000).replace(" days", " d").replace(" min", " min") + " ago";
}
function ms(x) { return x === null || x === undefined ? "–" : x < 1000 ? Math.round(x) + " ms" : n1(x / 1000) + " s"; }
/* compact count: 1,234 / 12.3k / 1.2M */
function nk(v) {
  if (v === null || v === undefined || !Number.isFinite(v)) return "–";
  const a = Math.abs(v);
  if (a >= 1e6) return (v / 1e6).toFixed(a >= 1e7 ? 0 : 1).replace(/\.0$/, "") + "M";
  if (a >= 1e4) return (v / 1e3).toFixed(a >= 1e5 ? 0 : 1).replace(/\.0$/, "") + "k";
  return nf.format(Math.round(v * 10) / 10);
}

/* "NCT0123:inc:4" -> "inclusion 4" */
function critName(cid) {
  const p = String(cid).split(":");
  if (p.length < 3) return String(cid);
  return ({ inc: "inclusion", exc: "exclusion" }[p[1]] || p[1]) + " " + p[2];
}
function critShort(cid) { const p = String(cid).split(":"); return p.length >= 3 ? p[1] + ":" + p[2] : cid; }
/* criteria arrive as a list or as one "|"-joined string */
function critList(x) {
  if (Array.isArray(x)) return x.filter(Boolean).map(String);
  if (typeof x === "string") return x.split("|").filter(Boolean);
  return [];
}

/* ------------------------------------------------------------------ state chips: tint, mark, word */
const MARK = {
  cand: `<circle class="mk-c" cx="5" cy="5" r="3.4" stroke-width="1.6"/>`,
  out: `<path class="mk-o" d="M2.6 2.6l4.8 4.8M7.4 2.6l-4.8 4.8" stroke-width="1.6" stroke-linecap="round"/>`,
  model: `<path class="mk-m" d="M5 1.2L8.8 5 5 8.8 1.2 5z" stroke-width="1.5" stroke-linejoin="round"/>`,
  time: `<circle class="mk-t" cx="5" cy="5" r="3.7" stroke-width="1.3"/><path class="mk-t" d="M5 3v2.2l1.5 1" stroke-width="1.3" stroke-linecap="round"/>`,
  rule: `<rect class="mk-r" x="2.3" y="2.3" width="5.4" height="5.4" rx="1"/>`,
  live: `<circle cx="5" cy="5" r="3.2" style="fill:var(--live)"/>`,
  errt: `<circle cx="5" cy="5" r="3.2" style="fill:var(--red)"/>`,
};
function mark(k) { return MARK[k] ? `<svg width="10" height="10" viewBox="0 0 10 10" aria-hidden="true">${MARK[k]}</svg>` : ""; }
function chip(k, text, title) { return `<span class="tag ${k}"${title ? ` title="${esc(title)}"` : ""}>${mark(k)}${esc(text)}</span>`; }

/* "Candidate — 3 items left to confirm" -> "Candidate · 3 to confirm" */
function matchLabel(label) {
  const m = /(\d+) item/.exec(label || "");
  if (/^Candidate/i.test(label || "")) return m ? `Candidate · ${m[1]} to confirm` : "Candidate";
  return label || "";
}
/* raw status names never reach the page: the service says which raw status is which state */
function stateOf(status) {
  if (status === "candidate" || status === "ruled_out") return status;
  const m = (CAPS && CAPS.states) || { possible: "candidate" };
  return m[status] || null;
}
function stateBadge(state, label) {
  if (state === "candidate") return chip("cand", matchLabel(label || "Candidate"));
  if (state === "ruled_out") return chip("out", matchLabel(label || "Ruled out"));
  return `<span class="tag none">${esc(matchLabel(label))}</span>`;
}
/* who decided a change: a rule on a new record (or the screen), time passing (a timer), or the model */
function decidedKind(c) {
  if ((c.event && c.event.kind === "answer") || c.trigger === "answer" || c.trigger === "judge") {
    const as = (c.event && c.event.answers) || [];
    return as.length && as.every((x) => x.source === "no_facts") ? "rule" : "model";
  }
  if (c.trigger === "timer") return "time";
  return "rule";
}
const BY_LABEL = { rule: "Rule", time: "Time", model: "Model" };
const BY_TITLE = { rule: "Decided by a rule on a record", time: "Decided by time passing (a timer)", model: "Decided by a model answer" };
function byChip(k) { return chip(k, BY_LABEL[k], BY_TITLE[k]); }

function kindChips(breakdown) {
  const e = Object.entries(breakdown || {}).filter(([, v]) => v).sort((a, b) => b[1] - a[1]);
  if (!e.length) return "";
  return `<span class="kinds">${e.map(([k, v]) => `<span>${v} ${esc(KIND_LABEL[k] || k)}</span>`).join("")}</span>`;
}
function patientLink(pid, extra) {
  return `<a href="/patient?id=${encodeURIComponent(pid)}${extra || ""}" class="mono" title="${esc(pid)}">${esc(shortId(pid))}</a>`;
}
function trialLink(nct) { return `<a href="/query?trial=${encodeURIComponent(nct)}" class="mono">${esc(nct)}</a>`; }
/* an id shown in mono; a click copies the full value */
function idCopy(full, shown) { return `<span class="mono" data-copy="${esc(full)}" title="${esc(full)} (click to copy)">${esc(shown || full)}</span>`; }

/* ------------------------------------------------------------------ numbers that change tick briefly */
const REDUCED = window.matchMedia && matchMedia("(prefers-reduced-motion: reduce)").matches;
function parseNum(s) { const t = String(s).replace(/,/g, ""); return /^-?\d+(\.\d+)?$/.test(t) ? +t : null; }
function countTo(el, to, fmt, dur_) {
  const from = parseNum(el.textContent);
  if (from === null || REDUCED || from === to) { el.textContent = fmt(to); return; }
  const t0 = performance.now(), D = dur_ || 300;
  cancelAnimationFrame(el._raf);
  const stepF = (t) => {
    const k = Math.min(1, (t - t0) / D), e = 1 - Math.pow(1 - k, 3);
    el.textContent = fmt(Math.round(from + (to - from) * e));
    if (k < 1) el._raf = requestAnimationFrame(stepF);
  };
  el._raf = requestAnimationFrame(stepF);
}
/* set a figure; if it changed since last time, count to it and tick once */
function setFig(el, text) {
  if (!el) return;
  const s = String(text);
  if (el.dataset.v === s) return;
  const had = el.dataset.v !== undefined;
  el.dataset.v = s;
  const v = parseNum(s);
  if (had && v !== null && parseNum(el.textContent) !== null) countTo(el, v, n);
  else el.textContent = s;
  if (had) { el.classList.remove("tick"); void el.offsetWidth; el.classList.add("tick"); }
}

/* ------------------------------------------------------------------ loading placeholders */
function skelRows(k) {
  let s = `<div class="skrows" aria-busy="true" aria-label="Loading">`;
  for (let i = 0; i < (k || 5); i++) s += `<div><span class="sk"></span><span class="sk" style="width:70%"></span><span class="sk" style="width:${55 + ((i * 17) % 40)}%"></span></div>`;
  return s + `</div>`;
}
function skelBlock(h) { return `<div class="sk skblock" style="height:${h || 120}px" aria-busy="true" aria-label="Loading"></div>`; }

/* ------------------------------------------------------------------ a change as one readable sentence */
function causeText(c) {
  if (c.event && c.event.kind === "answer") {
    const a = (c.event.answers || [])[0];
    if (a && (c.event.answers || []).length === 1) {
      const who = a.source === "no_facts" ? "decided without a model call (no recorded facts)" : `${esc(a.model || "model")}`;
      return `model answer on ${esc(critName(a.criterion_id))}: <b>${esc(a.verdict_label || verdictLabel(a.verdict))}</b> (${who})` +
        (a.reason ? ` — “${esc(a.reason)}”` : "") + stubTag(a.stub);
    }
    const as = c.event.answers || [];
    if (!as.length) return esc(c.event.text || "model answers") + stubTag(c.event.stub);
    const by = {};
    as.forEach((x) => { const k = x.verdict_label || verdictLabel(x.verdict); by[k] = (by[k] || 0) + 1; });
    const models = [...new Set(as.filter((x) => x.source !== "no_facts").map((x) => x.model).filter(Boolean))];
    const noModel = as.filter((x) => x.source === "no_facts").length;
    return `${as.length} answers to free-text criteria (${Object.entries(by).map(([k, v]) => `${v} ${esc(k)}`).join(", ")})` +
      (models.length ? ` from ${esc(models.join(", "))}` : "") + (noModel ? `, ${noModel} of them decided without a model call (no recorded facts)` : "") +
      stubTag(c.event.stub);
  }
  if (c.event) {
    const t = String(c.event.text || "").replace(/^Lab \/ observation: /, "new lab: ").replace(/^Diagnosis: /, "new diagnosis: ")
      .replace(/^Medication started: /, "medication started: ").replace(/^Procedure: /, "procedure: ").replace(/^Visit: /, "visit: ");
    return esc(t) + stubTag(c.event.stub);
  }
  if (c.trigger === "timer") return "no new record: time passed and a time-dependent rule changed";
  if (c.trigger === "admission") return "the patient now passes the trial's age, sex and disease screen";
  if (c.trigger === "initial_load") return "initial evaluation of the patient's history";
  return esc(c.trigger_label || c.trigger || "");
}
/* the transition as chips: "Candidate -> Ruled out", "Candidate 6 -> 5" */
function shortResult(c) {
  const C = stateBadge("candidate", "Candidate"), O = stateBadge("ruled_out", "Ruled out"), N = `<span class="faint">new</span>`;
  const A = `<span class="arrow">→</span>`;
  if (c.change === "ruled_out" || (c.from == null && c.to_state === "ruled_out")) return `${c.from == null ? N : C}${A}${O}`;
  if (c.change === "back_to_candidate") return `${O}${A}${C}`;
  if (c.change === "admitted_candidate") return `${N}${A}${C}`;
  if (c.change === "items_changed") {
    const a = /(\d+) item/.exec(c.from || ""), b = /(\d+) item/.exec(c.to || "");
    return `${C} <span class="mono small" title="criteria left to confirm">${a ? a[1] : "?"}→${b ? b[1] : "?"}</span>`;
  }
  return stateBadge(c.to_state, c.to || "");
}
function transitionKey(c) {
  if (c.change === "ruled_out" || (c.from == null && c.to_state === "ruled_out")) return "out";
  if (c.change === "back_to_candidate" || c.change === "admitted_candidate") return "cand";
  if (c.change === "items_changed") return "items";
  return "other";
}
function shortCause(c) {
  if (c.event && c.event.kind === "answer") {
    const as = c.event.answers || [];
    if (as.length === 1) return `${esc(critName(as[0].criterion_id))} ${esc(as[0].verdict_label || verdictLabel(as[0].verdict))}` + stubTag(as[0].stub);
    const no = as.filter((x) => (x.verdict_label || verdictLabel(x.verdict)) === "not met").length;
    return `${as.length} answers${no ? `, ${no} not met` : ""}` + stubTag(c.event.stub);
  }
  if (c.event) {
    const t = String(c.event.text || "").replace(/^Lab \/ observation: /, "lab ").replace(/^Diagnosis: /, "diagnosis ")
      .replace(/^Medication started: /, "medication ").replace(/^Procedure: /, "procedure ").replace(/^Visit: /, "visit ");
    return esc(t.length > 56 ? t.slice(0, 55) + "…" : t) + stubTag(c.event.stub);
  }
  return { timer: "time passed", admission: "screen passed", initial_load: "history" }[c.trigger] || esc(c.trigger_label || c.trigger || "");
}
function changeWhy(c) {
  const crit = critList(c.criteria).map(critName);
  return causeText(c) + (crit.length ? `<br><span class="muted">re-checked: ${esc(crit.slice(0, 8).join(", "))}${crit.length > 8 ? ` +${crit.length - 8}` : ""}</span>` : "");
}
function changeItem(c, isNew) {
  return `<li class="${isNew ? "new" : ""}" tabindex="0"><span class="when">${dtm(c.ts)}</span>` +
    `<span class="pid">${c.patient_id ? patientLink(c.patient_id, "#" + encodeURIComponent(c.nct_id)) : ""}</span><span class="nct">${c.nct_id ? trialLink(c.nct_id) : ""}</span>` +
    `<span class="res">${shortResult(c)}</span><span class="cause">${shortCause(c)}</span>` +
    `<span class="why">${changeWhy(c)}</span></li>`;
}
document.addEventListener("click", (e) => {
  const li = e.target.closest && e.target.closest(".feed li");
  if (li && !e.target.closest("a")) li.classList.toggle("open");
  const cp = e.target.closest && e.target.closest("[data-copy]");
  if (cp) copyText(cp.dataset.copy);
});
document.addEventListener("keydown", (e) => {
  if (e.key === "Enter" && e.target.matches && e.target.matches(".feed li")) e.target.classList.toggle("open");
});

function toast(msg) {
  let t = document.getElementById("toast");
  if (!t) { document.body.insertAdjacentHTML("beforeend", `<div class="toast" id="toast" role="status" aria-live="polite"></div>`); t = document.getElementById("toast"); }
  t.textContent = msg;
  t.classList.add("on");
  clearTimeout(t._h);
  t._h = setTimeout(() => t.classList.remove("on"), 1200);
}
function copyText(s) {
  const done = () => toast("Copied");
  if (navigator.clipboard && window.isSecureContext) navigator.clipboard.writeText(s).then(done, () => fallbackCopy(s, done));
  else fallbackCopy(s, done);
}
function fallbackCopy(s, done) {
  const ta = document.createElement("textarea");
  ta.value = s; ta.setAttribute("readonly", ""); ta.style.position = "fixed"; ta.style.opacity = "0";
  document.body.appendChild(ta); ta.select();
  try { document.execCommand("copy"); done(); } catch (e) { toast("Copy not available"); }
  ta.remove();
}

/* ------------------------------------------------------------------ keyboard */
const Keys = {
  g: 0,
  sheet(open) {
    let s = document.getElementById("keysheet");
    if (!open) { if (s) s.remove(); return; }
    if (s) return;
    document.body.insertAdjacentHTML("beforeend",
      `<div class="sheet" id="keysheet" role="dialog" aria-modal="true" aria-label="Keyboard shortcuts"><div class="box"><h2>Keyboard</h2><table><tbody>` +
      [["<kbd>/</kbd>", "Search"], ["<kbd>g</kbd> <kbd>l</kbd>", "Live"], ["<kbd>g</kbd> <kbd>p</kbd>", "Patients"], ["<kbd>g</kbd> <kbd>t</kbd>", "Trials"],
       ["<kbd>g</kbd> <kbd>h</kbd>", "How it works"], ["<kbd>←</kbd> <kbd>→</kbd>", "Timeline month"], ["<kbd>?</kbd>", "This list"], ["<kbd>Esc</kbd>", "Close"]]
        .map(([k, v]) => `<tr><td>${k}</td><td>${v}</td></tr>`).join("") + `</tbody></table></div></div>`);
    s = document.getElementById("keysheet");
    s.addEventListener("click", (e) => { if (e.target === s) Keys.sheet(false); });
  },
};
document.addEventListener("keydown", (e) => {
  if (e.metaKey || e.ctrlKey || e.altKey) return;
  const t = e.target, typing = t && (t.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName));
  if (e.key === "Escape") { Keys.sheet(false); if (typing && t.blur) t.blur(); return; }
  if (typing) return;
  if (e.key === "/") {
    const q = document.querySelector("input[type=search]");
    if (q) { e.preventDefault(); q.focus(); q.select(); }
    return;
  }
  if (e.key === "?") { e.preventDefault(); Keys.sheet(!document.getElementById("keysheet")); return; }
  if (e.key === "g") { Keys.g = Date.now(); return; }
  if (Keys.g && Date.now() - Keys.g < 1200) {
    const to = NAV.find((x) => x[2] === e.key.toLowerCase());
    Keys.g = 0;
    if (to) { e.preventDefault(); location.href = to[0]; }
  }
});

/* ------------------------------------------------------------------ run status and heartbeat */
/* One status line in the masthead, the same on every page. "Live" means a batch was committed in the last
   15 s (or the pipeline endpoint says the stream is running); otherwise the page says it shows a stored run.
   The seconds since the last commit count up in the browser between polls, so stillness is explained. */
const Run = {
  lastCommit: null, skew: 0, mode: null, failed: 0, known: false, dataset: "",
  set(o) {
    if (o.serverTime) this.skew = Date.parse(o.serverTime) - Date.now();
    if (o.lastCommit !== undefined) this.lastCommit = o.lastCommit;
    if (o.mode !== undefined) this.mode = o.mode;
    this.failed = o.failed || 0;
    if (!o.failed) this.known = true;
    this.render();
  },
  age() { return this.lastCommit ? (Date.now() + this.skew - Date.parse(this.lastCommit)) / 1000 : null; },
  live() { const a = this.age(); return a !== null && a < 15; },
  render() {
    const el = document.getElementById("runstate");
    if (!el) return;
    const a = this.age();
    if (!this.known && !this.failed) return;
    let cls = "", html;
    if (this.failed) { cls = "err"; html = `<b>Offline</b>`; }
    else if (this.live()) { cls = "live"; html = `<b>Live</b><span class="mono">${dur(a)}</span>`; }
    else if (this.mode === "live") { cls = "live"; html = `<b>Live</b><span>idle</span>`; }
    else if (this.lastCommit) {
      const d = new Date(Date.parse(this.lastCommit));
      html = `<b>Stored run</b><span>${MONTHS[d.getMonth()]} ${d.getDate()}</span>`;
    } else html = `<b>No live run</b>`;
    el.className = "status " + cls;
    el.innerHTML = `<span class="dot"></span>${html}${this.dataset ? `<span class="ds">${esc(this.dataset)}</span>` : ""}`;
    el.title = this.lastCommit ? "Last batch committed " + new Date(Date.parse(this.lastCommit)).toLocaleString() : "";
    document.querySelectorAll("[data-since-commit]").forEach((x) => { x.textContent = a === null ? "–" : (x.dataset.short ? dur(a).replace(" days", " d") : dur(a)) + " ago"; });
  },
};
setInterval(() => Run.render(), 1000);

/* pages other than the live run check the run every 10 s (the dashboard answer is cached per batch) */
function watchRun() {
  let wait = 10000;
  const once = async () => {
    if (!document.hidden) {
      try {
        const p = await optionalApi("/api/pipeline");
        const d = await api("/api/dashboard");
        Run.set({ serverTime: d.server_time, lastCommit: d.run.last_commit, mode: p ? p.mode : null });
        wait = 10000;
      } catch (e) { Run.set({ failed: Run.failed + 1 }); wait = 20000; }
    }
    setTimeout(once, wait);
  };
  once();
}

/* ------------------------------------------------------------------ charts (hand-drawn SVG) */
/* draw at the element's real width so chart text stays at its set size */
function chartWidth(el, o) { return o.width || Math.max(260, Math.round((el && el.clientWidth) || 640)); }
/* round ticks: a step of 1, 2 or 5 times a power of ten, about four steps to the top */
function niceScale(max, steps) {
  steps = steps || 4;
  if (!(max > 0)) return { top: 1, step: 0.25, ticks: [0, 0.25, 0.5, 0.75, 1] };
  const raw = max / steps, mag = Math.pow(10, Math.floor(Math.log10(raw)));
  let step = mag;
  for (const m of [1, 2, 5, 10]) if (m * mag >= raw) { step = m * mag; break; }
  const top = Math.ceil(max / step - 1e-9) * step;
  const ticks = [];
  for (let v = 0; v <= top + step / 2; v += step) ticks.push(Math.round(v * 1e6) / 1e6);
  return { top, step, ticks };
}
function niceMax(v) { return niceScale(v).top; }
function fmtTick(v) {
  const a = Math.abs(v);
  if (a >= 1e6) return (v / 1e6).toFixed(v % 1e6 ? 1 : 0) + "M";
  if (a >= 1e3) return (v / 1e3).toFixed(v % 1e3 ? 1 : 0) + "k";
  return String(Math.round(v * 100) / 100);
}

/* tsChart(el, {labels, times, series:[{name, color, values, dash, area}], height, yMax, yFmt, vFmt, unit, yTitle, title, xEvery})
   One y axis with a unit and round ticks, light gridlines, an optional area under the first series, a dot
   and number at the last value of the series in focus, direct end labels and a legend for 2+ series, and a
   crosshair with a compact tooltip (value, point label, time) on hover. */
function tsChart(el, o) {
  const W = chartWidth(el, o), H = o.height || 160, multi = o.series.length > 1;
  const L = 44, R = multi && !o.noEndLabels ? (o.endPad || 78) : (o.lastValue === false ? 14 : 48), T = 20, B = 24;
  const labels = o.labels || [];
  const nPts = labels.length;
  const all = o.series.flatMap((s) => s.values.filter((v) => v !== null && v !== undefined));
  if (!all.length) { el.innerHTML = `<div class="empty">No data yet</div>`; return; }
  const sc = o.yMax ? { top: o.yMax, ticks: [0, 0.25, 0.5, 0.75, 1].map((k) => k * o.yMax) } : niceScale(Math.max(...all, 0));
  const yMax = sc.top;
  const x = (i) => L + (nPts <= 1 ? (W - L - R) / 2 : (i * (W - L - R)) / (nPts - 1));
  const y = (v) => T + (H - T - B) * (1 - v / yMax);
  const yf = o.yFmt || fmtTick, vf = o.vFmt || ((v) => nk(v));
  let s = `<svg class="chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(o.title || "chart")}">`;
  if (o.yTitle) s += `<text x="0" y="10" class="lab">${esc(o.yTitle)}</text>`;
  s += `<g class="grid">`;
  sc.ticks.forEach((v) => { if (v > 0) s += `<line x1="${L}" x2="${W - R}" y1="${y(v).toFixed(1)}" y2="${y(v).toFixed(1)}"/>`; });
  s += `</g>`;
  sc.ticks.forEach((v) => { s += `<text x="${L - 6}" y="${(y(v) + 4).toFixed(1)}" text-anchor="end">${esc(yf(v))}</text>`; });
  s += `<line class="axis" x1="${L}" x2="${W - R}" y1="${H - B}" y2="${H - B}"/>`;
  const every = o.xEvery || Math.max(1, Math.ceil(nPts / Math.max(2, Math.floor((W - L - R) / 70))));
  labels.forEach((lb, i) => {
    if (i % every === 0) s += `<line class="axis" x1="${x(i).toFixed(1)}" x2="${x(i).toFixed(1)}" y1="${H - B}" y2="${H - B + 4}"/><text x="${x(i).toFixed(1)}" y="${H - 7}" text-anchor="middle">${esc(lb)}</text>`;
  });
  const ends = [];
  o.series.forEach((se, si) => {
    let d = "", first = null, last = null;
    se.values.forEach((v, i) => {
      if (v === null || v === undefined) return;
      d += (d ? "L" : "M") + x(i).toFixed(1) + "," + y(v).toFixed(1);
      if (first === null) first = i;
      last = [i, v];
    });
    if (!d) return;
    if (se.area && last) s += `<path d="${d}L${x(last[0]).toFixed(1)},${H - B}L${x(first).toFixed(1)},${H - B}Z" style="fill:${se.color};opacity:0.1"/>`;
    s += `<path d="${d}" fill="none" style="stroke:${se.color}" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"${se.dash ? ` stroke-dasharray="${se.dash}"` : ""}/>`;
    if (last && si === 0 && o.lastValue !== false) {
      s += `<circle class="ring" cx="${x(last[0]).toFixed(1)}" cy="${y(last[1]).toFixed(1)}" r="4" style="fill:${se.color}"/>`;
      if (!multi) s += `<text class="val" x="${(x(last[0]) + 8).toFixed(1)}" y="${(y(last[1]) + 4).toFixed(1)}">${esc(vf(last[1]))}</text>`;
    }
    if (last && multi) ends.push({ y: y(last[1]), x: x(last[0]), name: se.name });
  });
  ends.sort((a, b) => a.y - b.y);
  for (let i = 1; i < ends.length; i++) if (ends[i].y - ends[i - 1].y < 14) ends[i].y = ends[i - 1].y + 14;
  ends.forEach((e) => { s += `<text class="lab" x="${(e.x + 8).toFixed(1)}" y="${(e.y + 4).toFixed(1)}">${esc(e.name)}</text>`; });
  s += `<g class="hover" style="display:none"><line class="xh" y1="${T}" y2="${H - B}"/>` +
    o.series.map((se) => `<circle class="ring" r="3.5" style="fill:${se.color}"/>`).join("") + `</g>`;
  s += `<rect class="hit" x="${L}" y="0" width="${W - L - R}" height="${H}"/></svg><div class="tip" hidden></div>`;
  if (multi) s += `<div class="legend">${o.series.map((se) => `<span><i style="border-color:${se.color};${se.dash ? "border-top-style:dashed" : ""}"></i>${esc(se.name)}</span>`).join("")}</div>`;
  el.classList.add("chart-box");
  el.innerHTML = s;
  // crosshair
  const svg = el.querySelector("svg"), hov = svg.querySelector(".hover"), tip = el.querySelector(".tip");
  const line = hov.querySelector("line"), dots = hov.querySelectorAll("circle");
  const show = (ev) => {
    const r = svg.getBoundingClientRect();
    const k = W / r.width, px = (ev.clientX - r.left) * k;
    const i = Math.max(0, Math.min(nPts - 1, Math.round(((px - L) / (W - L - R)) * (nPts - 1))));
    hov.style.display = "";
    line.setAttribute("x1", x(i)); line.setAttribute("x2", x(i));
    let rows = "";
    o.series.forEach((se, si) => {
      const v = se.values[i];
      const dt = dots[si];
      if (v === null || v === undefined) { dt.style.display = "none"; return; }
      dt.style.display = ""; dt.setAttribute("cx", x(i)); dt.setAttribute("cy", y(v));
      rows += `<div><i style="background:${se.color}"></i>${esc(se.name)} <b>${esc(vf(v))}</b>${o.unit ? " " + esc(o.unit) : ""}</div>`;
    });
    const tm = o.times ? o.times[i] : "";
    tip.innerHTML = `<div class="h">${esc(labels[i])}${tm ? " · " + esc(tm) : ""}</div>${rows}`;
    tip.hidden = false;
    const left = x(i) / k, wBox = el.clientWidth;
    tip.style.left = Math.max(70, Math.min(wBox - 70, left)) + "px";
    tip.style.top = T / k + "px";
  };
  const hide = () => { hov.style.display = "none"; tip.hidden = true; };
  const hit = svg.querySelector("rect.hit");
  hit.addEventListener("mousemove", show);
  hit.addEventListener("mouseleave", hide);
}
/* older name, same chart */
function lineChart(el, o) { return tsChart(el, Object.assign({ lastValue: o.series.length > 1 }, o)); }

/* barChart(el, {labels, values, color, height, yFmt, yTitle, title, unit}) */
function barChart(el, o) {
  const W = chartWidth(el, o), H = o.height || 150, L = 44, R = 14, T = 20, B = 24;
  const vals = o.values;
  if (!vals.length) { el.innerHTML = `<div class="empty">No data yet</div>`; return; }
  const sc = niceScale(Math.max(...vals.map((v) => v || 0), 0), 2);
  const yMax = o.yMax || sc.top;
  const bw = (W - L - R) / Math.max(vals.length, 1);
  const gap = bw > 6 ? 2 : bw > 3 ? 1 : 0;
  const y = (v) => T + (H - T - B) * (1 - v / yMax);
  const yf = o.yFmt || fmtTick;
  let s = `<svg class="chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(o.title || "chart")}">`;
  if (o.yTitle) s += `<text x="0" y="10" class="lab">${esc(o.yTitle)}</text>`;
  s += `<g class="grid">`;
  sc.ticks.forEach((v) => { if (v > 0) s += `<line x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}"/>`; });
  s += `</g>`;
  sc.ticks.forEach((v) => { s += `<text x="${L - 6}" y="${y(v) + 4}" text-anchor="end">${esc(yf(v))}</text>`; });
  vals.forEach((v, i) => {
    const h = Math.max(0, (H - T - B) * ((v || 0) / yMax));
    const c = o.colors ? o.colors[i] : o.color || "var(--s1)";
    s += `<rect x="${(L + i * bw).toFixed(1)}" y="${T}" width="${bw.toFixed(1)}" height="${H - T - B}" class="hit"><title>${esc((o.labels || [])[i])}: ${esc(n1(v))}${o.unit ? " " + esc(o.unit) : ""}</title></rect>`;
    s += `<rect class="mark" x="${(L + i * bw + gap / 2).toFixed(1)}" y="${(H - B - h).toFixed(1)}" width="${Math.max(1, bw - gap).toFixed(1)}" height="${h.toFixed(1)}" style="fill:${c}" pointer-events="none"/>`;
  });
  s += `<line class="axis" x1="${L}" x2="${W - R}" y1="${H - B}" y2="${H - B}"/>`;
  const lb = o.labels || [];
  const every = o.xEvery || Math.max(1, Math.ceil(lb.length / 7));
  lb.forEach((t, i) => { if (i % every === 0) s += `<text x="${L + i * bw + bw / 2}" y="${H - 7}" text-anchor="middle">${esc(t)}</text>`; });
  el.innerHTML = s + `</svg>`;
}

/* horizontal bars with direct labels: rows [{label, value, note}] */
function hbars(rows, opts) {
  const max = Math.max(1, ...rows.map((r) => r.value || 0));
  const tot = opts && opts.total;
  return `<div class="hbar${opts && opts.cls ? " " + opts.cls : ""}">${rows.map((r) => `<span class="l">${esc(r.label)}</span>` +
    `<span class="b" title="${esc(r.label)}: ${n(r.value)}"><span style="width:${(100 * (r.value || 0)) / max}%${r.color ? ";background:" + r.color : ""}"></span></span>` +
    `<span class="v">${n(r.value)}${tot ? ` <span class="faint">${pct((r.value || 0) / tot, 0)}</span>` : ""}</span>`).join("")}</div>`;
}
/* one stacked bar with a legend that names every part and its count: parts [{label, value, color}] */
function stackBar(parts, title) {
  const tot = parts.reduce((a, p) => a + (p.value || 0), 0) || 1;
  return `<div class="stack" role="img" aria-label="${esc(title || "")}">` +
    parts.filter((p) => p.value).map((p) => `<i style="flex:${p.value} 1 0;background:${p.color}" title="${esc(p.label)}: ${n(p.value)} (${pct(p.value / tot, 0)})"></i>`).join("") + `</div>` +
    `<div class="stack-legend">${parts.map((p) => `<span><i style="background:${p.color}"></i>${esc(p.label)}<b>${n(p.value)}</b> <span class="faint">${pct((p.value || 0) / tot, 0)}</span></span>`).join("")}</div>`;
}
/* a count with a micro-bar scaled to the column maximum */
function microBar(v, max, cls) {
  const w = max > 0 ? Math.max(v ? 2 : 0, Math.round((cls === "narrow" ? 32 : 44) * (v || 0) / max)) : 0;
  return `<span class="mb${cls ? " " + cls : ""}"><i style="width:${w}px"></i><span>${n(v)}</span></span>`;
}

function qs(name) { return new URLSearchParams(location.search).get(name); }
function setQs(name, value) {
  const u = new URL(location.href);
  if (value) u.searchParams.set(name, value); else u.searchParams.delete(name);
  history.replaceState(null, "", u);
}
