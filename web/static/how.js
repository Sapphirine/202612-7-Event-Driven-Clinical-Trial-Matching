/* How it works: one architecture diagram that stays in view while the seven steps scroll past, each step
   shown with a real row from the schema (GET /api/explain); then the measured results with their limits. */
"use strict";
header("/how");
watchRun();

function sexAge(p, atIso) {
  const sex = p.sex === "F" ? "female" : p.sex === "M" ? "male" : "";
  let age = "";
  if (p.birth_date && atIso) {
    const b = new Date(p.birth_date + "T00:00:00Z"), a = new Date(atIso);
    let y = a.getUTCFullYear() - b.getUTCFullYear();
    if (a.getUTCMonth() < b.getUTCMonth() || (a.getUTCMonth() === b.getUTCMonth() && a.getUTCDate() < b.getUTCDate())) y -= 1;
    age = String(y);
  }
  return [sex, age].filter(Boolean).join(", ");
}

/* ------------------------------------------------------------------ architecture diagram */
/* Inputs on the left (trial updates, registry, rules, model), the stream on the right. Patient records, model
   answers and daily trial updates all enter through Kafka; open questions leave PostgreSQL for the model. */
const NODES = {
  l7: { x: 0, y: 0, h: 52, t: "Registry updates", s: "daily trial versions" },
  l1: { x: 0, y: 92, h: 52, t: "Registry", s: "ClinicalTrials.gov, Spark" },
  l2: { x: 0, y: 184, h: 52, t: "Criteria → rules", s: "converted once" },
  l5: { x: 0, y: 288, h: 52, t: "Model", s: "free-text criteria" },
  l3: { x: 270, y: 0, h: 52, t: "Kafka", s: "records, answers, updates" },
  l4: { x: 270, y: 120, h: 84, t: "Spark streaming", s: "state, index, timers" },
  l6: { x: 270, y: 288, h: 52, t: "PostgreSQL", s: "matches, changes" },
};
/* [step, path, label, label x, label y, anchor, extra class] */
const EDGES = [
  ["l7", "M180,26 L268,26", "updates", 225, 20, "middle", ""],
  ["l1", "M90,144 L90,182", "criteria", 98, 167, "start", ""],
  ["l2", "M180,196 L268,196", "rules", 202, 190, "middle", ""],
  ["l3", "M360,52 L360,118", "events", 368, 89, "start", ""],
  ["l6", "M360,204 L360,286", "commit", 368, 249, "start", ""],
  ["l5", "M268,320 L182,320", "questions", 225, 313, "middle", " d"],
  ["l5", "M150,288 L150,262 L225,262 L225,40 L268,40", "answers", 231, 110, "start", " d"],
];
function archSvg(active) {
  const W = 180;
  let s = `<svg viewBox="-2 -2 456 346" role="img" aria-label="Architecture: registry updates, registry, rules and model answers feed Kafka and Spark streaming, which commits to PostgreSQL">` +
    `<defs><marker id="aa" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">` +
    `<path class="ah" d="M0,0.5 L7.5,4 L0,7.5"/></marker></defs>`;
  for (const [id, d, lab, lx, ly, anc, cls] of EDGES)
    s += (cls ? `<path class="e halo" d="${d}"/>` : "") +
      `<path class="e${cls}${active === id ? " on" : ""}" d="${d}" marker-end="url(#aa)"/>` + (lab ? `<text class="el" x="${lx}" y="${ly}" text-anchor="${anc}">${lab}</text>` : "");
  for (const [id, n_] of Object.entries(NODES)) {
    s += `<a href="#${id}"><g class="n${active === id ? " on" : ""}${id === "l5" ? " m" : ""}" data-n="${id}" transform="translate(${n_.x},${n_.y})"><rect class="bx" width="${W}" height="${n_.h}" rx="6"/>` +
      `<rect class="rl" x="6" y="0" width="${W - 12}" height="2" rx="1"/>` +
      `<text class="no" x="12" y="20">${id.slice(1).padStart(2, "0")}</text><text x="34" y="20">${n_.t}</text>` +
      `<text class="sub" x="34" y="38">${n_.s}</text></g></a>`;
  }
  return s + `</svg>`;
}

/* ------------------------------------------------------------------ steps */
function step(id, title, one, body) {
  return `<section class="layer" id="${id}" aria-labelledby="${id}h"><div class="no">${id.slice(1).padStart(2, "0")}</div>` +
    `<h2 id="${id}h">${title}</h2><p class="one">${one}</p>${body}</section>`;
}
function spec(cap, body, right) {
  return `<div class="specimen"><div class="cap"><span>${cap}</span>${right ? `<span class="mono">${right}</span>` : ""}</div>${body}</div>`;
}
function fig(k, v) { return `<div><div class="k">${k}</div><b class="big">${v}</b></div>`; }
function kv(rows) {
  return `<table class="small"><tbody>${rows.map(([k, v]) => `<tr><td class="faint nowrap" style="width:7em">${k}</td><td>${v}</td></tr>`).join("")}</tbody></table>`;
}
function change(c) { return `${stateBadge(c.from_state, c.from)}<span class="arrow">→</span>${stateBadge(c.to_state, c.to)}`; }

function render(x) {
  const reg = x.registry || {}, rs = x.rule_set || {}, run = x.run || {};
  const ev = x.event_example, tm = x.timer_example, an = x.answer_example, rule = x.rule_example;
  const out = [];

  out.push(step("l1", "Registry", "Spark splits every trial's entry criteria into single items.",
    `<div class="figs" style="margin:0 0 12px">${fig("Trials", n(reg.trials))}${fig("Criteria", n(reg.criteria_rows))}${fig("Distinct texts", n(reg.distinct_texts))}</div>` +
    (rule ? spec(`${esc(critName(rule.criterion_id))} · ${trialLink(rule.nct_id)}`, `<div class="quote">${esc(rule.text)}</div>`) : "")));

  const cats = rs.by_category || [];
  out.push(step("l2", "Criteria to rules", `Each of ${n(rs.criteria)} criteria was converted once into a rule, or kept as text for the model.`,
    (rule ? `<div class="pairspec">${spec("Criterion", `<div class="quote">${esc(rule.text)}</div>`)}<div class="to">→</div>` +
      spec(`Rule · ${esc(rule.category_label)}`, `<div class="code">${esc(rule.rule_text || "")}</div>` +
        `<div class="tiny faint mt">Reads ${(rule.depends_on || []).map((k) => `<span class="mono">${esc(k.key)}</span>`).join(", ")}` +
        `${rule.time_sensitive ? " · time-dependent" : ""}</div>`) + `</div>` : "") +
    `<h3>${n(rs.criteria)} criteria became</h3>` + hbars(cats.map((c) => ({ label: c.label, value: c.n, color: /model/i.test(c.label) ? "var(--model)" : "" })), { total: rs.criteria })));

  if (ev) {
    out.push(step("l3", "Records into Kafka", "Each record is routed only to the criteria that read its kind of data.",
      spec("Record", kv([["Time", `<span class="mono">${esc(dtm(ev.ts))}</span>`],
        ["Patient", `${patientLink(ev.patient.patient_id, "#" + encodeURIComponent(ev.change.nct_id))} <span class="faint">${esc(sexAge(ev.patient, ev.ts))}</span>`],
        ["Record", `<b>${esc(ev.display)}</b> = <b>${esc(ev.value)}</b>`], ["Key", `<span class="mono">${esc(ev.key || "")}</span>`]]), `batch #${n(ev.batch_id)}`) +
      `<div class="figs f4">${fig("Rule set", n(ev.criteria_total))}${fig("Read this key", n(ev.criteria_reading_key))}` +
      fig("Patient's criteria", n(ev.patient_criteria)) + fig("Re-checked", n(ev.criteria_touched)) + `</div>`));
  }

  if (ev || tm) {
    const c = ev && ev.change, cr = ev && ev.criterion;
    out.push(step("l4", "Spark keeps state", "Spark keeps one state per patient and re-evaluates only the routed rules; timers catch changes with no record.",
      (ev ? spec(`${trialLink(c.nct_id)} · ${esc(critName(cr.criterion_id))}`,
        `<div class="code">${esc(cr.rule_text || "")}</div>` +
        kv([["Value", `<b>${esc(ev.value)}</b>`], ["Result", cr.polarity === "inclusion" ? "Not met" : "Applies"], ["Match", change(c)]]), "record") : "") +
      (tm ? spec(`${trialLink(tm.change.nct_id)} · ${esc(critName(tm.criterion.criterion_id))}`,
        `<div class="code">${esc(tm.criterion.rule_text || "")}</div>` +
        kv([["Born", `<span class="mono">${esc(tm.patient.birth_date)}</span>`], ["Timer fired", `<span class="mono">${esc(day(tm.ts))}</span>` +
          (tm.age_at_change != null ? ` <span class="faint">age ${tm.age_at_change}</span>` : "")], ["Match", change(tm.change)]]), "timer") : "") +
      `<div class="figs">${fig("Evaluations", n(run.evaluations))}${fig("Per record", n1(run.evaluations_per_event))}${fig("Timers fired", n(run.timers_fired))}</div>`));
  }

  const A = x.answers;
  const models = Object.keys((A && A.models) || {});
  out.push(step("l5", "Model for free text", "Questions go out for candidates only; answers return through the stream, which never waits.",
    (an ? `<div class="pairspec">${spec(`Question · ${esc(critName(an.criterion.criterion_id))}`, `<div class="quote">${esc(an.criterion.text)}</div>` +
        `<div class="tiny faint mt">${patientLink(an.patient.patient_id, "#" + encodeURIComponent(an.change.nct_id))} · ${trialLink(an.change.nct_id)}</div>`)}` +
      `<div class="to">→</div>${spec(`Answer · <span class="mono">${esc(an.answer.model)}</span>`,
        `<div><b>${esc(an.answer.verdict_label)}</b>${stubTag(an.answer.stub)}</div><div class="small muted mt">${esc(an.answer.reason || "")}</div>` +
        `<div class="mt">${change(an.change)}</div>`, `batch #${n(an.batch_id)}`)}</div>` : `<div class="empty">No model answers</div>`) +
    (A ? `<table class="mt"><tbody>` +
      `<tr><td>Model answers <span class="faint mono">${esc(models.join(", "))}</span></td><td class="num">${n(A.by_source.model)}</td></tr>` +
      (A.by_source.cache ? `<tr><td>From cache</td><td class="num">${n(A.by_source.cache)}</td></tr>` : "") +
      (A.by_source.no_facts ? `<tr><td>No call needed</td><td class="num">${n(A.by_source.no_facts)}</td></tr>` : "") +
      (A.by_source.stub ? `<tr><td>Stub ${STUB_TAG}</td><td class="num">${n(A.by_source.stub)}</td></tr>` : "") +
      `<tr><td>Held back (ruled out first)</td><td class="num">${n(run.held_back)}</td></tr>` +
      `<tr><td>Applied</td><td class="num">${n((A.by_outcome || {}).applied)}</td></tr><tr><td>Stale, asked again</td><td class="num">${n((A.by_outcome || {}).stale)}</td></tr>` +
      `<tr><td>Mode now</td><td class="num"><a href="/">${Run.live() ? "Live" : "Stored answers"}</a></td></tr></tbody></table>` : "")));

  const tabs = x.store || [];
  out.push(step("l6", "PostgreSQL", "Each micro-batch commits in one transaction; a re-run batch replaces its own rows.",
    `<table><thead><tr><th>Table</th><th class="hide-narrow">Holds</th><th class="num">Rows</th></tr></thead><tbody>` +
      tabs.map((t) => `<tr><td class="mono small">${esc(t.schema !== x.schema ? t.schema + "." : "")}${esc(t.table)}</td><td class="muted small hide-narrow">${esc(t.holds)}</td>` +
        `<td class="num">${n(t.rows_estimate)}</td></tr>`).join("") + `</tbody></table>` +
    `<div class="figs">${fig("Batches", n(run.batches))}${fig("Simulated", `<span class="mono" style="font-size:15px">${esc(day(run.sim_from))} → ${esc(day(run.sim_to))}</span>`)}` +
      fig("Last commit", `<span class="mono" style="font-size:15px">${esc(localDT(run.last_commit))}</span>`) + `</div>`));

  out.push(step("l7", "Registry updates", "New trial versions are matched against every patient's current state.",
    `<table><tbody>` +
      `<tr><td>Trials in updates, Nov 25–30</td><td class="num">3,561</td></tr>` +
      `<tr><td>Versions in scope</td><td class="num">35</td></tr>` +
      `<tr><td>One day (998 messages) to committed rows</td><td class="num">8.2 s</td></tr>` +
      `<tr><td>Matches checked against full recompute</td><td class="num">112,049</td></tr>` +
      `<tr><td>Differences</td><td class="num"><b>0</b></td></tr></tbody></table>` +
    `<p class="tiny faint mt">Real updates of Nov 23–30 plus three constructed edits; 22,901 patients.</p>`));

  document.getElementById("steps").innerHTML = out.join("");
  const M = x.measured || [];
  document.getElementById("results").innerHTML =
    `<table class="results"><thead><tr><th>Claim</th><th>Result</th><th class="hide-narrow">Detail</th><th>Limit</th></tr></thead><tbody>` +
    M.map((m) => `<tr><td>${esc(m.claim)}</td><td class="fig">${esc(m.figure)}</td><td class="muted hide-narrow">${esc(m.detail)}</td><td class="lim">${esc(m.limit)}</td></tr>`).join("") +
    `</tbody></table><p class="tiny faint mt">${esc(x.limits || "")}</p>`;

  setActive("l1");
  watchSteps();
  if (location.hash) { const t = document.getElementById(location.hash.slice(1)); if (t) t.scrollIntoView(); }
}

let activeStep = null;
function setActive(id) {
  if (id === activeStep) return;
  activeStep = id;
  document.getElementById("arch").innerHTML = archSvg(id);
}
/* the step whose top has most recently passed a line 35% down the viewport is the active one */
function watchSteps() {
  const els = [...document.querySelectorAll("#steps .layer")];
  const pick = () => {
    const line = window.innerHeight * 0.35;
    let cur = els[0];
    for (const el of els) if (el.getBoundingClientRect().top <= line) cur = el;
    if (window.innerHeight + window.scrollY >= document.documentElement.scrollHeight - 4) cur = els[els.length - 1];
    if (cur) setActive(cur.id);
  };
  let raf = 0;
  window.addEventListener("scroll", () => { if (!raf) raf = requestAnimationFrame(() => { raf = 0; pick(); }); }, { passive: true });
  pick();
}

api("/api/explain").then(render).catch((e) => {
  document.getElementById("steps").innerHTML = `<p class="err">${esc(e.message)}</p>`;
});
