/* Live: polls /api/dashboard every 2 s (cached per micro-batch on the server, so an idle poll is one tiny
   query) and /api/pipeline when the service has it. The pipeline diagram is drawn once per layout and then
   updated in place: counters count, the 60-second sparklines grow, records travel along the edges at a speed
   tied to the rate. Figures and charts redraw when a new batch lands. */
"use strict";
header("/");

const POLL_MS = 2000;
let lastVersion = null;
let firstChanges = null;
let lastDash = null;
let flow = null;                 // running totals per batch from /api/batch_flow
let pipe = undefined;            // undefined = not asked yet, null = endpoint missing
let pipeAskedAt = 0;
let trialsTop = null, trialsAt = 0;

/* ------------------------------------------------------------------ pipeline diagram (SVG) */
/* one small drawn glyph per subsystem: a source, a log, a state store, a table, a loop */
const GLYPH = {
  producer: `<circle cx="4" cy="8" r="2.5"/><path d="M8 8h7M12 5l3 3-3 3"/>`,
  kafka: `<path d="M1 4h14M1 8h14M1 12h14"/><path d="M5 4v0M9 8v0M12 12v0" stroke-width="2.4"/>`,
  spark: `<ellipse cx="8" cy="4" rx="6" ry="2.2"/><path d="M2 4v8c0 1.2 2.7 2.2 6 2.2s6-1 6-2.2V4M2 8c0 1.2 2.7 2.2 6 2.2s6-1 6-2.2"/>`,
  pg: `<rect x="1.5" y="2" width="13" height="12" rx="1.5"/><path d="M1.5 6h13M1.5 10h13M6 6v8"/>`,
  model: `<path d="M13.5 8a5.5 5.5 0 1 1-1.6-3.9"/><path d="M12.4 1.6l-.3 2.8-2.8-.3"/>`,
};
const NODE_INFO = {
  producer: ["Producer", "patient records"], kafka: ["Kafka", "record log"], spark: ["Spark", "streaming · state"],
  pg: ["PostgreSQL", "results"], model: ["Model", "free-text criteria"],
};
const SPARK_LABEL = { producer: "records/s", kafka: "lag", spark: "batch ms", pg: "changes/batch", model: "answers/min" };

/* 60 s of readings per node while live */
const HIST = { producer: [], kafka: [], spark: [], pg: [], model: [] };
let prevChanges = null;
function remember(f) {
  const t = Date.now();
  const push = (k, v) => { if (v === null || v === undefined || !Number.isFinite(v)) return; HIST[k].push([t, v]); while (HIST[k].length && t - HIST[k][0][0] > 60000) HIST[k].shift(); };
  push("producer", f.rate);
  push("kafka", f.lag);
  push("spark", f.batchMs);
  push("pg", f.batchChanges);
  push("model", f.answersMin);
}

/* rows: [key, value, cls, unit]; a number counts when it changes, text is set as is */
function pipeFacts(d) {
  const p = pipe || {};
  const lb = d.last_batch || {};
  const k = p.kafka, s = p.stream, st = p.store, j = p.judge;
  const ans = (META && META.answers) || {};
  const real = (ans.models || []).filter((x) => !/^stub/i.test(x));
  const rate = s ? s.events_per_s : d.events_per_s_recent;
  const bs = d.batches || [];
  const f = { live: Run.live() || p.mode === "live", rate: rate || 0 };
  f.producer = k ? { rows: [["sent", k.end_offset], ["rate", Math.round(rate || 0), "", "/s"], ["clock", day(d.clock)]] }
    : { rows: [["committed", d.events_processed], ["rate", Math.round(rate || 0), "", "/s"], ["clock", day(d.clock)]] };
  f.kafka = k ? { sub: k.topic || "record log", rows: [["lag", k.lag, k.lag > 0 ? "acc" : ""], ["end offset", k.end_offset], ["read offset", k.read_offset]] }
    : { state: "No offsets" };
  f.spark = s ? { rows: [["batch", "#" + n(s.batch_id)], ["records", s.batch_events], ["duration", ms(s.batch_ms)], ["committed", `<tspan data-since-commit data-short="1"></tspan>`]] }
    : { rows: [["batch", "#" + n(lb.batch_id)], ["records", lb.events], ["duration", ms(lb.batch_ms)], ["committed", `<tspan data-since-commit data-short="1"></tspan>`]] };
  f.pg = st ? { rows: [["matches", st.pairs], ["candidates", d.pairs.candidates, "acc"], ["changes", d.status_changes], ["last write", st.last_write_at ? agoShort(st.last_write_at, d.server_time) : "–"]] }
    : { rows: [["matches", d.pairs.pairs], ["candidates", d.pairs.candidates, "acc"], ["changes", d.status_changes], ["last write", `<tspan data-since-commit data-short="1"></tspan>`]] };
  if (j) {
    const mode = j.mode || "off";
    // "open questions": asked but not answered; only a share of pairs is ever judged, so this stays large
    const stub = mode === "stub" || /^stub/i.test(j.model || "");
    const spent = j.spent_usd != null ? usd(j.spent_usd) + (mode === "live" && j.max_usd != null ? " of $" + Number(j.max_usd).toString() : "") : "–";
    // demo_only: the background allowance is used up and the worker answers sent records from its reserve
    const reserveOnly = j.running !== false && j.phase === "demo_only";
    f.model = mode === "off" ? { state: "Model off", off: true }
      : { sub: stub ? "stub, no model call" : reserveOnly ? "sent records only (reserve)" : "free-text criteria",
        rows: [["model", stub ? "stub" : j.model || mode, stub ? "" : "mod"], ["open questions", j.pending],
          ["answers / min", j.running === false ? "stopped" : j.answered_last_min, j.running === false ? "" : "mod"], ["spent", spent]] };
    if (mode !== "off" && j.errors > 0) f.model.rows.push(["failed calls", j.errors, "err"]);
    f.modelLive = mode !== "off" && !!j.running;
    f.answersMin = j.answered_last_min;
  } else {
    const jj = d.judge || {};
    f.model = (ans.models || []).length
      ? { sub: real.length ? real[0] : "stub, no model call", rows: [["answers", jj.answered, "mod"], ["applied", jj.applied], ["stale", jj.stale]] }
      : { state: "Model off", off: true };
    f.modelLive = false;
  }
  f.lag = k ? k.lag : null;
  f.batchMs = s ? s.batch_ms : null;
  const lastB = bs.length ? bs[bs.length - 1] : null;
  f.batchChanges = lastB ? lastB.changes : null;
  // stored run: the node lines show the last batches instead of the last minute
  f.stored = {
    producer: bs.slice(-30).map((b) => b.events_per_s), spark: bs.slice(-30).map((b) => b.batch_ms), pg: bs.slice(-30).map((b) => b.changes),
  };
  return f;
}

/* money with enough digits to be true: $0.0044, $1.27 */
function usd(x) { const v = Number(x); return Number.isFinite(v) ? "$" + (Math.abs(v) < 1 ? v.toFixed(4) : v.toFixed(2)) : "–"; }

function sparkPath(vals, x0, y0, w, h) {
  const v = vals.filter((x) => x !== null && x !== undefined && Number.isFinite(x));
  if (v.length < 5) return null;    // too few readings to say anything yet
  // scaled to its own min-max with a little room; a flat series sits mid-height
  let mx = Math.max(...v), mn = Math.min(...v);
  if (mx - mn < Math.abs(mx) * 0.02 || mx === mn) { const c = (mx + mn) / 2, d = Math.max(1, Math.abs(c) * 0.5); mn = c - d; mx = c + d; }
  const pad = (mx - mn) * 0.12;
  mn -= pad; mx += pad;
  const span = mx - mn;
  const X = (i) => x0 + (i * w) / (v.length - 1), Y = (a) => y0 + h - ((a - mn) / span) * h;
  const d = v.map((a, i) => (i ? "L" : "M") + X(i).toFixed(1) + "," + Y(a).toFixed(1)).join("");
  return { d, area: d + `L${X(v.length - 1).toFixed(1)},${y0 + h}L${x0},${y0 + h}Z`, lx: X(v.length - 1), ly: Y(v[v.length - 1]), last: v[v.length - 1] };
}

const ROW0 = 62, ROWH = 18, SPH = 44;
function nodeH(f) { return ROW0 + Math.max(1, (f.rows || []).length) * ROWH + SPH - 10; }
function nodeSvg(id, x, y, w, h, f, opt) {
  const [title, sub] = NODE_INFO[id];
  let s = `<g class="node ${id}${f.off ? " off" : ""}" id="nd-${id}" transform="translate(${x},${y})"><rect class="box" width="${w}" height="${h}" rx="6"/>` +
    `<rect class="rule" x="6" y="0" width="${w - 12}" height="2" rx="1"/>` +
    `<g class="glyph" transform="translate(14,12)">${GLYPH[id]}</g>` +
    `<text class="t" x="38" y="25">${esc(title)}</text><text class="st" x="14" y="44">${esc(f.sub || sub)}</text>`;
  let yy = ROW0;
  if (f.state) s += `<text class="k" x="14" y="${yy}">${esc(f.state)}</text>`;
  (f.rows || []).forEach(([k, v, cls], i) => {
    s += `<text class="k" x="14" y="${yy}">${esc(k)}</text><text class="v${cls ? " " + cls : ""}" id="pv-${id}-${i}" x="${w - 14}" y="${yy}"></text>`;
    yy += ROWH;
  });
  if (opt.spark) s += `<g id="sp-${id}" data-w="${w}" data-y="${h - 30}"></g>`;
  return s + `</g>`;
}
function edge(id, d, label, lx, ly, cls, anchor) {
  return `<path class="edge ${cls || ""}" id="${id}" d="${d}" marker-end="url(#ah)"/>` +
    (label ? `<text class="elab" x="${lx}" y="${ly}" text-anchor="${anchor || "middle"}">${esc(label)}</text>` : "");
}
/* small records riding along an edge; the faster the stream, the faster they go */
function particles(d, durS, model) {
  if (REDUCED) return "";
  let s = "";
  for (let i = 0; i < 3; i++)
    s += `<circle class="pt${model ? " m" : ""}" r="2.2"><animateMotion dur="${durS.toFixed(2)}s" begin="${(-i * durS / 3).toFixed(2)}s" repeatCount="indefinite" path="${d}"/></circle>`;
  return s;
}

let PIPE = { key: null, lit: new Set(), grow: 0 };
function renderPipe(d) {
  const el = document.getElementById("pipe");
  const f = pipeFacts(d);
  if (f.live) remember(f);
  const k = PRESENT && el.clientWidth / 1.25 >= 880 ? 1.25 : 1;
  const W = Math.max(300, el.clientWidth) / k;
  const wide = W >= 880;
  const on = f.live;
  const speed = Math.max(0.6, Math.min(4, 30 / Math.sqrt(f.rate + 1)));
  const rows = (x) => (x.rows || []).length;
  const key = [wide, Math.round(W), on, f.modelLive, rows(f.kafka), rows(f.model), f.model.state, f.model.sub, f.kafka.state, f.kafka.sub, Math.round(speed * 4)].join("|");
  let slots = null;
  if (key !== PIPE.key) {
    PIPE.key = key;
    const defs = `<defs><marker id="ah" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">` +
      `<path class="ah" d="M0,0.5 L7.5,4 L0,7.5"/></marker></defs>`;
    const nodes = ["producer", "kafka", "spark", "pg"];
    const h = Math.max(...nodes.map((id) => nodeH(f[id])));
    let svg;
    if (wide) {
      const w = Math.min(204, (W - 240) / 4), gap = (W - 4 * w) / 3;
      const X = [0, w + gap, 2 * (w + gap), 3 * (w + gap)];
      // the lower row: trace stages | model node | trace result; one fixed height so nothing jumps
      const mY = h + 64, mH = nodeH(f.model) - (f.modelLive ? 0 : 30), rowH = Math.max(TRACE_H + PIPE.grow, mH), mx = X[2], H = mY + rowH + 2, cy = 70;
      slots = { k, l: [0, mY, mx - 40, rowH], r: [mx + w + 40, mY, W - (mx + w + 40), rowH] };
      const e1 = `M${X[0] + w},${cy} L${X[1] - 2},${cy}`, e2 = `M${X[1] + w},${cy} L${X[2] - 2},${cy}`, e3 = `M${X[2] + w},${cy} L${X[3] - 2},${cy}`;
      const q = `M${mx + 56},${h} L${mx + 56},${mY - 2}`, a = `M${mx + w - 56},${mY} L${mx + w - 56},${h + 2}`;
      svg = `<svg viewBox="0 0 ${W.toFixed(0)} ${H}" role="img" aria-label="Pipeline: producer, Kafka, Spark, PostgreSQL, model">${defs}` +
        edge("e-records", e1, "records", (X[0] + w + X[1]) / 2, cy - 9, "run") +
        edge("e-batch", e2, "micro-batch", (X[1] + w + X[2]) / 2, cy - 9, "run") +
        edge("e-commit", e3, "commit", (X[2] + w + X[3]) / 2, cy - 9, "run") +
        edge("e-q", q, "questions", mx + 48, (h + mY) / 2 + 4, "q", "end") +
        edge("e-a", a, "answers", mx + w - 48, (h + mY) / 2 + 4, "q", "start") +
        (on ? particles(e1, speed) + particles(e2, speed) + particles(e3, speed) : "") +
        (f.modelLive ? particles(q, 2.4, true) + particles(a, 2.4, true) : "") +
        nodeSvg("producer", X[0], 0, w, h, f.producer, { spark: true }) +
        nodeSvg("kafka", X[1], 0, w, h, f.kafka, { spark: !f.kafka.state }) +
        nodeSvg("spark", X[2], 0, w, h, f.spark, { spark: true }) +
        nodeSvg("pg", X[3], 0, w, h, f.pg, { spark: true }) +
        nodeSvg("model", mx, mY, w, mH, f.model, { spark: !f.model.state && f.modelLive }) +
        (on ? "" : `<text class="badge" x="${W.toFixed(0)}" y="${H - 6}" text-anchor="end">Stored run</text>`) + `</svg>` +
        `<div class="pslot l" id="psl"></div><div class="pslot r" id="psr"></div>`;
    } else {
      // one column; the model sits indented between Spark and PostgreSQL
      const w = W - 44, g = 34, ind = 28;
      const order = [["producer", 0], ["kafka", 0], ["spark", 0], ["model", ind], ["pg", 0]];
      const Y = [], Hs = [];
      let yy = 0;
      const hasSpark = (id) => !f[id].state && (id !== "model" || f.modelLive);
      const hN = (id) => nodeH(f[id]) - (hasSpark(id) ? 0 : 30);
      for (const [id] of order) { Y.push(yy); Hs.push(hN(id)); yy += hN(id) + g; }
      const H = yy - g + 2;
      const e1 = `M40,${Y[0] + Hs[0]} L40,${Y[1] - 2}`, e2 = `M40,${Y[1] + Hs[1]} L40,${Y[2] - 2}`;
      const q = `M${w * 0.55},${Y[2] + Hs[2]} L${w * 0.55},${Y[3] - 2}`, a = `M${w * 0.8},${Y[3]} L${w * 0.8},${Y[2] + Hs[2] + 2}`;
      const e3 = `M12,${Y[2] + Hs[2]} L12,${Y[4] - 2}`;
      svg = `<svg viewBox="0 0 ${W.toFixed(0)} ${H}" role="img" aria-label="Pipeline: producer, Kafka, Spark, model, PostgreSQL">${defs}` +
        edge("e-records", e1, "records", 50, Y[0] + Hs[0] + 21, "run", "start") +
        edge("e-batch", e2, "micro-batch", 50, Y[1] + Hs[1] + 21, "run", "start") +
        edge("e-q", q, "questions", w * 0.55 - 8, Y[2] + Hs[2] + 21, "q", "end") +
        edge("e-a", a, "answers", w * 0.8 + 8, Y[2] + Hs[2] + 21, "q", "start") +
        edge("e-commit", e3, "", 0, 0, "run") +
        (on ? particles(e1, speed) + particles(e2, speed) + particles(e3, speed * 2) : "") +
        (f.modelLive ? particles(q, 2.4, true) + particles(a, 2.4, true) : "") +
        order.map(([id, x], i) => nodeSvg(id, x, Y[i], w - x, Hs[i], f[id], { spark: hasSpark(id) })).join("") +
        `<text class="elab" x="22" y="${(Y[4] - g / 2 + 4).toFixed(0)}">commit</text>` + `</svg>`;
    }
    el.innerHTML = svg;
    PIPE.slots = slots;
    placeSlots();
  }
  if (!TRACE.parts) paintTrace(d);
  el.className = "dia" + (on ? " live" : " stored");
  // values in place
  for (const id of ["producer", "kafka", "spark", "pg", "model"]) {
    (f[id].rows || []).forEach(([, v, , unit], i) => {
      const t = document.getElementById(`pv-${id}-${i}`);
      if (!t) return;
      if (typeof v === "number") {
        const fmt = (x) => n(x) + (unit ? " " + unit : "");
        if (t.dataset.n === undefined) t.textContent = fmt(v); else if (+t.dataset.n !== v) countTo(t, v, fmt, 600);
        t.dataset.n = v;
      } else if (v === null || v === undefined) { t.textContent = "–"; delete t.dataset.n; }
      else if (t._h !== v) { t.innerHTML = v.startsWith("<tspan") ? v : esc(v); t._h = v; }
    });
    const g = document.getElementById("sp-" + id);
    if (g) {
      const w = +g.dataset.w, y0 = +g.dataset.y;
      const vals = on ? HIST[id].map((x) => x[1]) : (f.stored[id] || []);
      const p = sparkPath(vals, 14, y0 + 6, w - 28, 16);
      g.innerHTML = p ? `<text class="spk" x="14" y="${y0}">${esc(SPARK_LABEL[id])}</text>` +
        `<text class="spk" x="${w - 14}" y="${y0}" text-anchor="end">${on ? "last 60 s" : "by batch"}</text>` +
        `<path class="spa" d="${p.area}"/><path class="sp" d="${p.d}"/><circle class="spd" cx="${p.lx.toFixed(1)}" cy="${p.ly.toFixed(1)}" r="2"/>` : "";
    }
  }
  PIPE.lit.forEach((id) => { const nd = document.getElementById("nd-" + id); if (nd) nd.classList.add("lit"); });
  Run.render();
}
/* The trace of the last sent record lives in the diagram's lower row: stages left of the model node, the result
   right of it. Narrow screens get it as a card under the diagram. Before a Send the row holds a quiet stand-in;
   without demo controls it shows the last committed batch. */
const TRACE_H = 178;
const TRACE = { parts: null, demo: false };
function placeSlots() {
  const s = PIPE.slots;
  for (const [id, r] of [["psl", s && s.l], ["psr", s && s.r]]) {
    const e = document.getElementById(id);
    if (!e || !r) continue;
    e.style.left = r[0] * s.k + "px"; e.style.top = r[1] * s.k + "px"; e.style.width = r[2] * s.k + "px"; e.style.height = r[3] * s.k + "px";
  }
  paintTrace(lastDash);
}
function batchParts(d) {
  const lb = (d && d.last_batch) || {};
  if (lb.batch_id === undefined || lb.batch_id === null) return null;
  return { head: `<span class="faint">Last batch with records</span> <span class="mono">#${n(lb.batch_id)}</span>`, total: "",
    stages: [{ label: "Read by Spark", cls: "done", fact: `<b>${n(lb.events)}</b> records` },
      { label: "Evaluated", cls: "done", fact: `<b>${ms(lb.batch_ms)}</b> batch` },
      { label: "Committed", cls: "done", fact: `<b>${esc(localDT(lb.committed_at))}</b>` },
      { label: "Latency", cls: "done", fact: lb.latency_p50_ms != null ? `p50 <b>${ms(lb.latency_p50_ms)}</b>` : "–" }] };
}
function paintTrace(d) {
  const p = TRACE.parts || (TRACE.demo ? TryIt.placeholderParts() : batchParts(d));
  const card = document.getElementById("traceCard");
  const l = document.getElementById("psl"), r = document.getElementById("psr");
  if (PIPE.slots && l && r) {
    const h = p ? TryIt.slotHtml(p) : { l: "", r: "" };
    if (l._h !== h.l) { l.innerHTML = h.l; l._h = h.l; }
    if (r._h !== h.r) { r.innerHTML = h.r; r._h = h.r; }
    // the result (with the model's reasoning) may need more room: the row grows once, it never shrinks
    const need = Math.max(r.scrollHeight, l.scrollHeight) / PIPE.slots.k - PIPE.slots.r[3];
    if (need > 1 && PIPE.grow < 400 && lastDash) { PIPE.grow += Math.ceil(need) + 6; PIPE.key = null; renderPipe(lastDash); return; }
    l.classList.toggle("idle", !TRACE.parts);
    if (card) card.hidden = true;
  } else if (card) {
    card.hidden = !TRACE.parts;
    if (TRACE.parts) card.innerHTML = TryIt.cardHtml(TRACE.parts);
  }
}
window.PipeTrace = (parts, demo) => {
  if (demo) TRACE.demo = true;
  if (parts === "clear") {
    TRACE.parts = null; TRACE.demo = true;
    if (PIPE.grow) { PIPE.grow = 0; PIPE.key = null; if (lastDash) { renderPipe(lastDash); return; } }
  }
  else if (parts) TRACE.parts = parts;
  paintTrace(lastDash);
};

/* the trace of a sent record lights the nodes it has passed */
window.PipeLight = (ids) => {
  PIPE.lit = new Set(ids || []);
  document.querySelectorAll("#pipe .node").forEach((nd) => nd.classList.toggle("lit", PIPE.lit.has(nd.id.slice(3))));
};

/* ------------------------------------------------------------------ the change table */
const FEED = { rows: [], shown: 12, by: "all", tr: "all", open: new Set(), seen: null, pending: 0, held: null };
function feedKey(c) { return [c.batch_id, c.patient_id, c.nct_id, c.ts, c.to].join("|"); }
/* consecutive changes of one patient with the same transition and cause collapse into one row */
function groupRuns(rows) {
  const out = [];
  for (const c of rows) {
    const g = out[out.length - 1];
    const sig = [c.patient_id, transitionKey(c), decidedKind(c), shortCause(c)].join("|");
    if (g && g.sig === sig) g.items.push(c); else out.push({ sig, items: [c] });
  }
  return out;
}
function feedFilter(c) {
  if (FEED.by !== "all" && decidedKind(c) !== FEED.by) return false;
  if (FEED.tr !== "all" && transitionKey(c) !== FEED.tr) return false;
  return true;
}
function renderFilters() {
  const rows = FEED.rows;
  const cnt = (f) => rows.filter(f).length;
  const seg = (name, opts) => `<div class="seg" role="group" aria-label="${name}">` + opts.map(([v, label, k, c]) =>
    `<button type="button" data-f="${name}" data-v="${v}" class="${FEED[name] === v ? "on" : ""}" aria-pressed="${FEED[name] === v}">${k ? mark(k) : ""}${label}` +
    `${c != null ? ` <span class="faint mono">${c}</span>` : ""}</button>`).join("") + `</div>`;
  document.getElementById("filters").innerHTML =
    seg("by", [["all", "All", "", rows.length], ["rule", "Rule", "rule", cnt((c) => decidedKind(c) === "rule")], ["time", "Time", "time", cnt((c) => decidedKind(c) === "time")],
      ["model", "Model", "model", cnt((c) => decidedKind(c) === "model")]]) +
    seg("tr", [["all", "Any"], ["out", "→ Ruled out"], ["cand", "→ Candidate"], ["items", "To confirm"]]);
}
function rowHtml(c, cls, extra) {
  return `<tr class="ch ${cls || ""}" data-k="${esc(feedKey(c))}" tabindex="0"><td class="when hn" title="${esc(dtm(c.ts))}">${esc(dtm(c.ts).slice(5))}</td>` +
    `<td>${patientLink(c.patient_id, "#" + encodeURIComponent(c.nct_id))}</td><td>${trialLink(c.nct_id)}</td>` +
    `<td>${shortResult(c)}${extra || ""}</td><td class="hn">${byChip(decidedKind(c))}</td><td class="cause hn">${shortCause(c)}</td></tr>`;
}
function renderFeed() {
  const el = document.getElementById("feed");
  const list = FEED.rows.filter(feedFilter);
  if (!FEED.rows.length) { el.innerHTML = `<div class="empty">No changes yet</div>`; return; }
  const groups = groupRuns(list);
  const shown = groups.slice(0, FEED.shown);
  let body = "";
  for (const g of shown) {
    const c = g.items[0], k = feedKey(c), isNew = FEED.fresh && FEED.fresh.has(k);
    if (g.items.length > 1) {
      const open = FEED.open.has("g:" + k);
      body += rowHtml(c, "grp" + (isNew ? " new" : ""), ` <button type="button" class="link count" data-g="${esc(k)}" aria-expanded="${open}" title="Same patient, transition and cause">×${g.items.length}</button>`);
      if (open) body += g.items.slice(1).map((x) => rowHtml(x, "sub")).join("");
    } else body += rowHtml(c, isNew ? "new" : "");
    if (FEED.open.has(k)) body += `<tr class="why"><td colspan="6">${changeWhy(c)}</td></tr>`;
  }
  el.innerHTML = (FEED.pending ? `<button type="button" class="newbar" id="newbar">${FEED.pending} new</button>` : "") +
    (list.length ? `<table class="ctable"><colgroup><col class="c-when"><col class="c-pid"><col class="c-nct"><col class="c-res"><col class="c-by"><col class="c-cause"></colgroup>` +
      `<thead><tr><th class="hn">Time</th><th>Patient</th><th>Trial</th><th>Change</th><th class="hn">Decided by</th><th class="hn">Cause</th></tr></thead><tbody>${body}</tbody></table>`
      : `<div class="empty">None with this filter</div>`) +
    (groups.length > FEED.shown ? `<div class="more-row"><button type="button" class="sm" id="feedMore">Show more</button><span class="tiny faint">${groups.length - FEED.shown} more rows</span></div>` : "");
  FEED.fresh = null;
}
/* while the reader is further down the page, new rows wait behind an "N new" button instead of pushing the page */
function reading() {
  const t = document.getElementById("feed").getBoundingClientRect().top;
  return window.scrollY > 0 && t < 120;
}
function takeFeed(d) {
  const rows = (d.feed || []).filter((c) => c.change !== "reasons_changed");
  const keys = new Set(rows.map(feedKey));
  if (FEED.seen === null) { FEED.rows = rows; FEED.seen = keys; renderFilters(); renderFeed(); return; }
  const fresh = rows.filter((c) => !FEED.seen.has(feedKey(c)));
  if (!fresh.length) return;
  if (reading()) { FEED.held = rows; FEED.pending += fresh.length; renderFeed(); return; }
  applyFeed(rows, fresh);
}
function applyFeed(rows, fresh) {
  FEED.rows = rows; FEED.seen = new Set(rows.map(feedKey)); FEED.pending = 0; FEED.held = null;
  FEED.fresh = new Set(fresh.map(feedKey));
  renderFilters(); renderFeed();
}
document.getElementById("filters").addEventListener("click", (e) => {
  const b = e.target.closest("button[data-f]");
  if (!b) return;
  FEED[b.dataset.f] = b.dataset.v; FEED.shown = 12;
  renderFilters(); renderFeed();
});
document.getElementById("feed").addEventListener("click", (e) => {
  if (e.target.closest("#newbar")) {
    const fresh = FEED.held.filter((c) => !FEED.seen.has(feedKey(c)));
    applyFeed(FEED.held, fresh);
    document.getElementById("hFeed").scrollIntoView({ block: "start" });
    window.scrollBy(0, -110);
    return;
  }
  if (e.target.closest("#feedMore")) { FEED.shown += 30; renderFeed(); return; }
  const g = e.target.closest("button[data-g]");
  if (g) { const k = "g:" + g.dataset.g; FEED.open.has(k) ? FEED.open.delete(k) : FEED.open.add(k); renderFeed(); return; }
  const tr = e.target.closest("tr.ch");
  if (tr && !e.target.closest("a")) { const k = tr.dataset.k; FEED.open.has(k) ? FEED.open.delete(k) : FEED.open.add(k); renderFeed(); }
});
document.getElementById("feed").addEventListener("keydown", (e) => {
  const tr = e.target.closest && e.target.closest("tr.ch");
  if (tr && e.key === "Enter") { const k = tr.dataset.k; FEED.open.has(k) ? FEED.open.delete(k) : FEED.open.add(k); renderFeed(); }
});

/* ------------------------------------------------------------------ the side column */
function renderSide() {
  // answers from the deterministic test stub stay marked wherever answers or a model name are shown
  const ans = (META && META.answers) || {}, jm = ((pipe && pipe.judge) || {}).model || "";
  document.getElementById("byModelStub").innerHTML = stubTag(ans.any_stub || /^stub/i.test(jm)).trim();
  const mt = document.getElementById("byModel");
  const m = FEED.rows.filter((c) => decidedKind(c) === "model").slice(0, 6);
  mt.innerHTML = m.length ? m.map((c) => `<li><span>${patientLink(c.patient_id, "#" + encodeURIComponent(c.nct_id))} <span class="faint">·</span> ${trialLink(c.nct_id)}</span>` +
    `<span class="mono tiny faint">${esc(dtm(c.ts).slice(5))}</span><span class="sub">${shortResult(c)} <span class="muted">${shortCause(c)}</span></span></li>`).join("")
    : `<li><span class="faint small">None in the latest changes</span></li>`;
  const tt = document.getElementById("topTrials");
  if (!trialsTop) return;
  const top = trialsTop.slice(0, 6), mx = Math.max(1, ...top.map((t) => t.candidates || 0));
  tt.innerHTML = top.map((t) => `<li><span>${trialLink(t.nct_id)}</span><span class="mono small">${n(t.candidates)}</span>` +
    `<span class="bar"><i style="width:${(100 * (t.candidates || 0)) / mx}%"></i></span><span class="sub" title="${esc(t.title)}">${esc(t.title || "")}</span></li>`).join("");
}
async function loadTrialsTop() {
  if (Date.now() - trialsAt < 30000) return;
  trialsAt = Date.now();
  try {
    const t = (await api("/api/trials")).trials || [];
    trialsTop = t.slice().sort((a, b) => (b.candidates || 0) - (a.candidates || 0));
  } catch (e) { /* keep the last list */ }
}

/* ------------------------------------------------------------------ figures and charts */
function renderMonth(m) {
  const el = document.getElementById("month");
  if (!m) { el.innerHTML = `<div class="empty">No data yet</div>`; return; }
  document.getElementById("mRange").textContent = `${day(m.from)} → ${day(m.to)}`;
  const ro = Object.entries(m.ruled_out_by || {});
  const net = m.net_candidates;
  const mx = Math.max(1, ...(m.top_trials || []).map((t) => Math.max(t.gained || 0, t.lost || 0)));
  el.innerHTML =
    `<div class="figs f4" style="margin-top:0"><div><div class="k">New candidates</div><b class="big">${n(m.new_candidates)}</b></div>` +
    `<div><div class="k">Ruled out</div><b class="big">${n(m.ruled_out)}</b></div>` +
    `<div><div class="k">Net</div><b class="big">${net >= 0 ? "+" : "−"}${n(Math.abs(net))}</b></div>` +
    `<div><div class="k">Changes</div><b class="big">${n(m.changes)}</b></div></div>` +
    `<div class="cols c2">` +
    (ro.length ? `<div><h3>Ruled out by</h3>` + hbars(ro.map(([k, v]) => ({ label: k, value: v, color: /model/i.test(k) ? "var(--model)" : /time/i.test(k) ? "var(--time)" : "" })), { total: m.ruled_out }) + `</div>` : "<div></div>") +
    ((m.top_trials || []).length ? `<div><h3>Most changed trials</h3><table><thead><tr><th>Trial</th>` +
      `<th class="num">New candidates</th><th class="num">Ruled out</th></tr></thead><tbody>` +
      m.top_trials.map((t) => `<tr><td>${trialLink(t.nct_id)}</td>` +
        `<td class="num">${microBar(t.gained, mx)}</td><td class="num">${microBar(t.lost, mx, "out")}</td></tr>`).join("") + `</tbody></table></div>` : "") +
    `</div>`;
}

function renderItems(p) {
  const b = p.candidates_by_items_left || {};
  document.getElementById("itemsTot").textContent = `${n(p.candidates)} candidates`;
  document.getElementById("itemsLeft").innerHTML = stackBar([
    { label: "0 to confirm", value: b["0"] || 0, color: "var(--q0)" }, { label: "1", value: b["1"] || 0, color: "var(--q1)" },
    { label: "2", value: b["2"] || 0, color: "var(--q2)" }, { label: "3 or more", value: b["3+"] || 0, color: "var(--q3)" }], "Candidates by items left to confirm");
}

function runSentence(d) {
  const el = document.getElementById("runSentence");
  el.textContent = d.run.last_commit
    ? `${d.run.query_name || "stream"} · ${n(d.run.batches)} batches · ${n(d.patients)} patients`
    : "No batches yet";
}

function drawCharts(d) {
  const bs = d.batches || [];
  const labels = bs.map((x) => "#" + x.batch_id);
  const times = bs.map((x) => (x.committed_at ? localDT(x.committed_at).slice(11) : ""));
  const lb = d.last_batch || {};
  document.getElementById("nowRate").textContent = `${n(Math.round(d.events_per_s_recent || 0))} records/s`;
  tsChart(document.getElementById("chartRate"), { labels, times, height: 150, title: "Records per second per batch", yTitle: "records/s", unit: "records/s", vFmt: (v) => nk(Math.round(v)),
    series: [{ name: "Throughput", color: "var(--fg-2)", area: true, values: bs.map((x) => x.events_per_s) }] });
  document.getElementById("nowLat").textContent = lb.latency_p50_ms != null ? `p50 ${ms(lb.latency_p50_ms)}` : "";
  tsChart(document.getElementById("chartLat"), {
    labels, times, height: 150, title: "Latency per batch", yTitle: "seconds", unit: "s", endPad: 36, vFmt: (v) => n1(v),
    series: [{ name: "p50", color: "var(--fg)", values: bs.map((x) => x.latency_p50_ms == null ? null : x.latency_p50_ms / 1000) },
             { name: "p95", color: "var(--fg-3)", dash: "4 3", values: bs.map((x) => x.latency_p95_ms == null ? null : x.latency_p95_ms / 1000) }],
  });
  const fl = document.getElementById("chartFlow");
  if (!flow || !flow.length) { fl.innerHTML = `<div class="empty">No data yet</div>`; return; }
  let c = 0, o = 0;
  const cand = [], out = [];
  for (const r of flow) {
    c += r.new_cand + r.out_to_cand - r.cand_to_out; o += r.new_out + r.cand_to_out - r.out_to_cand;
    cand.push(c); out.push(o);
  }
  const tm = Object.fromEntries(bs.map((x) => [x.batch_id, x.committed_at ? localDT(x.committed_at).slice(11) : ""]));
  document.getElementById("nowFlow").textContent = `${nk(c)} / ${nk(o)}`;
  tsChart(fl, {
    labels: flow.map((r) => (r.batch_id < 0 ? "start" : "#" + r.batch_id)), times: flow.map((r) => tm[r.batch_id] || ""), height: 150,
    title: "Candidates and ruled out after each batch", yTitle: "matches", unit: "matches", endPad: 70,
    series: [{ name: "Candidates", color: "var(--accent)", values: cand }, { name: "Ruled out", color: "var(--fg)", dash: "4 3", values: out }],
  });
}

function render(d) {
  lastDash = d;
  runSentence(d);
  setFig(document.getElementById("kClock"), day(d.clock));
  document.getElementById("kClockS").textContent = d.clock ? d.clock.slice(11, 19) : "";
  setFig(document.getElementById("kEvents"), n(d.events_processed));
  const k = pipe && pipe.kafka;
  document.getElementById("kEventsS").textContent = k && k.end_offset != null
    ? `${n(Math.max(0, k.end_offset - d.events_processed))} behind sent` : `${n(Math.round(d.events_per_s_recent || 0))} /s`;
  setFig(document.getElementById("kChanges"), n(d.status_changes));
  const p = d.pairs;
  setFig(document.getElementById("kCand"), n(p.candidates));
  document.getElementById("kCandS").textContent = `${n((p.candidates_by_items_left || {})["0"])} with 0 to confirm`;
  setFig(document.getElementById("kOut"), n(p.ruled_out));
  document.getElementById("kOutS").textContent = `of ${n(p.pairs)} matches`;
  if (firstChanges === null) firstChanges = d.status_changes;
  document.getElementById("sinceOpen").textContent = `+${n(d.status_changes - firstChanges)} since opened`;
  renderItems(p);
  drawCharts(d);
  renderMonth(d.last_month);
  takeFeed(d);
  renderSide();
}

let failures = 0, timer = null, inflight = false;
async function poll() {
  if (inflight) return;
  clearTimeout(timer);
  inflight = true;
  if (!document.hidden) {
    try {
      // the pipeline endpoint: asked every poll while it exists, once a minute while it is missing
      if (pipe !== null || Date.now() - pipeAskedAt > 60000) {
        pipeAskedAt = Date.now();
        try { pipe = await optionalApi("/api/pipeline"); } catch (e) { pipe = pipe || null; }
      }
      const d = await api("/api/dashboard");
      Run.set({ serverTime: d.server_time, lastCommit: d.run.last_commit, mode: pipe ? pipe.mode : null });
      const v = JSON.stringify(d.version);
      if (v !== lastVersion) {
        try { flow = (await optionalApi("/api/batch_flow") || {}).batches || null; } catch (e) { flow = null; }
        await loadTrialsTop();
        render(d); lastVersion = v;
      }
      renderPipe(d);
      failures = 0;
      document.getElementById("ledger").classList.remove("stale");
      document.getElementById("checked").textContent = hms(new Date());
    } catch (e) {
      failures += 1;
      Run.set({ failed: failures });
      document.getElementById("ledger").classList.add("stale");
      document.getElementById("checked").textContent = "Update failed";
      if (failures === 1) console.warn("dashboard poll failed:", e);
    }
  }
  inflight = false;
  timer = setTimeout(poll, failures ? Math.min(10000, POLL_MS * (1 + failures)) : POLL_MS);
}
function redraw() { if (lastDash) { PIPE.key = null; renderPipe(lastDash); drawCharts(lastDash); } }
let resizeT = null;
window.addEventListener("resize", () => { clearTimeout(resizeT); resizeT = setTimeout(redraw, 150); });
document.addEventListener("themechange", redraw);
document.addEventListener("visibilitychange", () => { if (!document.hidden) poll(); });
metaReady.then(poll);
TryIt.mount(document.getElementById("tryit"), {});
