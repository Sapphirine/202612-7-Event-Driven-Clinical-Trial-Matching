/* Trials: (a) one trial: its candidates (fewest to confirm first) and its criteria with the rule each became;
   (b) statistics of the whole registry. */
"use strict";
header("/query");
watchRun();

let trials = [];
let selected = null;
const DISEASE = { type2_diabetes: "type 2 diabetes", hypertension: "hypertension", ckd: "chronic kidney disease", asthma: "asthma", copd: "COPD",
  lung_cancer: "lung cancer", colorectal_cancer: "colorectal cancer", breast_cancer: "breast cancer" };

function dis(ds) { return (ds || []).map((d) => DISEASE[d] || d).join(", "); }

let candMax = 1;
function trialRows(list) {
  return list.map((t) => `<tr class="click${t.nct_id === selected ? " sel" : ""}" data-nct="${esc(t.nct_id)}" tabindex="0">` +
    `<td><span class="mono">${esc(t.nct_id)}</span> <span class="faint tiny">${esc(dis(t.diseases))}</span><div class="tiny muted">${esc((t.title || "").slice(0, 70))}</div></td>` +
    `<td class="num">${microBar(t.candidates, candMax, "narrow")}</td><td class="num">${n(t.ruled_out)}</td></tr>`).join("") || `<tr><td colspan="3" class="empty">No trials</td></tr>`;
}

/* matches by disease group: candidates and ruled out summed over the trials of each group (a trial with two
   diseases counts in both); a click filters the list */
let disFilter = null;
function renderByDisease() {
  const by = {};
  trials.forEach((t) => (t.diseases || []).forEach((d) => {
    const o = (by[d] = by[d] || { cand: 0, out: 0, trials: 0 });
    o.cand += t.candidates || 0; o.out += t.ruled_out || 0; o.trials += 1;
  }));
  const rows = Object.entries(by).sort((a, b) => b[1].cand + b[1].out - a[1].cand - a[1].out);
  const mx = Math.max(1, ...rows.map(([, o]) => o.cand + o.out));
  document.getElementById("byDisease").innerHTML = `<div class="tiny muted">Matches by disease</div><ul class="mini dis">` + rows.map(([d, o]) =>
      `<li data-d="${esc(d)}" role="button" tabindex="0" class="${disFilter === d ? "on" : ""}" title="${n(o.trials)} trials · a trial counts under each of its diseases">` +
      `<span>${esc(DISEASE[d] || d)}</span><span class="mono tiny">${nk(o.cand)} <span class="faint">/ ${nk(o.out)}</span></span>` +
      `<span class="bar2"><i style="width:${(100 * o.cand) / mx}%;background:var(--accent)"></i><i style="width:${(100 * o.out) / mx}%;background:var(--fg-3)"></i></span></li>`).join("") + `</ul>` +
    `<div class="stack-legend" style="margin-top:6px"><span><i style="background:var(--accent)"></i>Candidates</span><span><i style="background:var(--fg-3)"></i>Ruled out</span></div>`;
}
document.getElementById("byDisease").addEventListener("click", (e) => {
  const l = e.target.closest("[data-d]");
  if (!l) return;
  disFilter = disFilter === l.dataset.d ? null : l.dataset.d;
  renderByDisease(); filterList();
});
document.getElementById("byDisease").addEventListener("keydown", (e) => { if (e.key === "Enter" && e.target.closest("[data-d]")) e.target.click(); });

function filterList() {
  const q = document.getElementById("tq").value.trim().toLowerCase();
  let list = q ? trials.filter((t) => (t.nct_id + " " + (t.title || "") + " " + dis(t.diseases) + " " + (t.diseases || []).join(" ")).toLowerCase().includes(q)) : trials;
  if (disFilter) list = list.filter((t) => (t.diseases || []).includes(disFilter));
  document.getElementById("tlist").innerHTML = trialRows(list.slice(0, 400)) +
    (list.length > 400 ? `<tr><td colspan="3" class="tiny faint">+${n(list.length - 400)} more</td></tr>` : "");
}

async function loadTrials() {
  try {
    trials = (await api("/api/trials")).trials;
    document.getElementById("tCount").textContent = n(trials.length);
    candMax = Math.max(1, ...trials.map((t) => t.candidates || 0));
    renderByDisease();
    filterList();
  } catch (e) { document.getElementById("tlist").innerHTML = `<tr><td class="err" colspan="3">${esc(e.message)}</td></tr>`; }
}

function critRow(c) {
  let rule;
  if (c.status === "rule") rule = `<div>${esc(c.rule_text || "")}</div>` + (c.opaque && c.opaque.length ? `<div class="tiny faint">Unchecked part: ${esc(c.opaque.map((o) => (o.concept || o[0] || JSON.stringify(o)) + (o.why === "human" ? " (person)" : o.why === "data" ? " (no data)" : "")).join("; "))}</div>` : "");
  else if (c.status === "not_patient") rule = `<span class="faint">${esc(c.reason || "Not about the patient")}</span>`;
  else rule = `<span class="muted">${esc(c.reason || "")}</span>` + (c.missing_concepts && c.missing_concepts.length ? `<div class="tiny faint">Missing: ${esc(c.missing_concepts.join("; "))}</div>` : "");
  return `<tr><td class="nowrap mono small">${esc(critName(c.criterion_id))}</td>` +
    `<td>${esc(c.text)}</td><td><span class="cat ${esc(c.category || c.status)}">${esc(c.status_label)}</span>` +
    (c.polarity === "unknown" ? `<div class="tiny faint">polarity unclear</div>` : "") + `</td>` +
    `<td class="small mono">${rule}</td>` +
    `<td class="num">${c.rules_out_n ? `<b>${n(c.rules_out_n)}</b>` : `<span class="muted">0</span>`}</td>` +
    `<td class="num">${c.open_for_candidates_n ? n(c.open_for_candidates_n) : `<span class="muted">0</span>`}</td></tr>`;
}

async function openTrial(nct) {
  selected = nct;
  setQs("trial", nct);
  document.querySelectorAll("#tlist tr[data-nct]").forEach((tr) => tr.classList.toggle("sel", tr.dataset.nct === nct));
  const box = document.getElementById("trial");
  box.innerHTML = skelBlock(110) + skelRows(6);
  setContext(nct);
  let d;
  try { d = await api("/api/trials/" + encodeURIComponent(nct)); } catch (e) { box.innerHTML = `<div class="err">${esc(e.message)}</div>`; return; }
  if (selected !== nct) return;
  const t = d.trial, c = d.counts;
  const byS = {};
  d.criteria.forEach((x) => { byS[x.status_label] = (byS[x.status_label] || 0) + 1; });
  const age = (t.min_age != null ? Math.round(t.min_age * 10) / 10 : "any") + " to " + (t.max_age != null ? Math.round(t.max_age * 10) / 10 : "any");
  const nRule = d.criteria.filter((x) => x.status === "rule").length;
  const pendMax = Math.max(1, ...d.candidates.map((p) => p.pending || 0));
  box.innerHTML =
    `<h2>${idCopy(t.nct_id)}</h2><p class="muted" style="margin:2px 0 8px">${esc(t.title || "")}</p>` +
    `<div class="facts"><span><b>${esc(dis(t.diseases))}</b></span><span>Age ${esc(age)}</span><span>Sex ${esc((t.sex || "all").toLowerCase())}</span>` +
    `<span class="secondary"><a href="https://clinicaltrials.gov/study/${encodeURIComponent(t.nct_id)}" target="_blank" rel="noopener noreferrer">ClinicalTrials.gov \u2197</a></span></div>` +
    `<div class="ledger mt" style="--n:4"><div><div class="k">Candidates</div><div class="v">${n(c.candidates)}</div></div>` +
    `<div><div class="k">Ruled out</div><div class="v">${n(c.ruled_out)}</div><div class="s">${n(c.ruled_out_deceased)} at death</div></div>` +
    `<div><div class="k">Criteria</div><div class="v">${n(d.criteria.length)}</div></div>` +
    `<div><div class="k">Rules</div><div class="v">${n(nRule)}</div><div class="s">${Object.entries(byS).filter(([k]) => k !== "Rule").map(([k, v]) => `${v} ${esc(k.toLowerCase())}`).join(" \u00b7 ")}</div></div></div>` +

    `<section class="sec"><div class="hd"><h2>Candidates</h2><span class="aside">Fewest to confirm first${d.candidates_shown < c.candidates ? ` \u00b7 ${n(d.candidates_shown)} shown` : ""}` +
    `${META && META.answers && META.answers.any_stub ? " " + STUB_TAG : ""}</span></div>` +
    `<div class="scroll" style="max-height:520px"><table><thead><tr><th>Patient</th><th class="num">To confirm</th><th>Open items</th><th class="hide-narrow">Sex</th><th class="num hide-narrow">Age</th></tr></thead><tbody>` +
    (d.candidates.map((p) => `<tr><td>${patientLink(p.patient_id, "#" + encodeURIComponent(t.nct_id))}</td><td class="num">${microBar(p.pending, pendMax)}</td>` +
      `<td>${kindChips(p.breakdown) || '<span class="faint">\u2013</span>'}</td><td class="hide-narrow">${esc(p.sex || "")}</td><td class="num hide-narrow">${p.age != null ? p.age : ""}</td></tr>`).join("") ||
      `<tr><td colspan="5" class="empty">No candidates</td></tr>`) +
    `</tbody></table></div></section>` +

    `<section class="sec secondary"><div class="chart-hd"><h3>Matches by month</h3><span class="now">${n(c.candidates)} / ${n(c.ruled_out)}</span></div><div id="tChart"></div></section>` +

    `<section class="sec"><div class="hd"><h2>Criteria</h2></div>` +
    `<div class="tbl-wrap"><table><thead><tr><th>Criterion</th><th>Text</th><th>Became</th><th>Rule</th>` +
    `<th class="num" title="Matches this criterion rules out">Rules out</th><th class="num" title="Candidates for whom it is still open">Open</th></tr></thead><tbody>` +
    d.criteria.map(critRow).join("") + `</tbody></table></div></section>`;

  const m = d.monthly || [];
  lineChart(document.getElementById("tChart"), {
    labels: m.map((r) => r.month), height: 170, title: "Candidates and ruled out by month", xEvery: 24, yTitle: "matches", endPad: 74,
    series: [{ name: "Candidates", color: "var(--s1)", values: m.map((r) => r.candidates) },
             { name: "Ruled out", color: "var(--s2)", dash: "4 3", values: m.map((r) => r.ruled_out) }],
  });
}

const tl = document.getElementById("tlist");
tl.addEventListener("click", (e) => { const tr = e.target.closest("tr[data-nct]"); if (tr) openTrial(tr.dataset.nct); });
tl.addEventListener("keydown", (e) => { const tr = e.target.closest("tr[data-nct]"); if (tr && e.key === "Enter") openTrial(tr.dataset.nct); });
document.getElementById("tq").addEventListener("input", filterList);

/* ------------------------------------------------------------------ registry */

let registryLoaded = false;
async function loadRegistry() {
  if (registryLoaded) return;
  const box = document.getElementById("viewRegistry");
  box.innerHTML = skelBlock(110) + skelRows(6);
  let d;
  try { d = await api("/api/registry"); } catch (e) { box.innerHTML = `<div class="err">${esc(e.message)}</div>`; return; }
  registryLoaded = true;
  const r = d.registry, tt = r.totals || {}, pop = d.population || {}, pilot = r.pilot || {};
  const sr = pilot.status_rows || {};
  const cell = (k, v, s) => `<div><div class="k">${k}</div><div class="v">${v}</div><div class="s">${s || "&nbsp;"}</div></div>`;
  box.innerHTML =
    `<div class="ledger" style="--n:4">` +
    cell("Trials", n(tt.trials), "ClinicalTrials.gov, 2026-11-24") +
    cell("Criteria", n(tt.criteria_rows), `${n1(tt.mean_criteria_per_trial)} per trial`) +
    cell("Distinct texts", n(tt.distinct_texts), `${pct(tt.share_exclusion)} exclusions`) +
    cell("Rule set rows", n(sr.n), `${pct((sr.rule_pct || 0) / 100)} executable`) +
    `</div>` +
    `<div class="cols c2"><section class="sec"><div class="hd"><h2>Upper age limits</h2><span class="aside">Interventional, adult</span></div><div id="ageChart"></div></section>` +
    `<section class="sec"><div class="hd"><h2>By disease and period</h2><span class="aside">Adult trials</span></div><div class="tbl-wrap"><table><thead><tr><th>Disease</th><th>Period</th><th class="num">Trials</th><th class="num">Any limit</th><th class="num">\u2264 65</th><th class="num">\u2264 75</th></tr></thead><tbody>` +
    (r.age_by_disease_period || []).map((x) => `<tr><td>${esc(x.disease)}</td><td>${esc(x.period)}</td><td class="num">${n(x.trials)}</td><td class="num">${pct(x.share_any_upper)}</td><td class="num">${pct(x.share_upper_le_65)}</td><td class="num">${pct(x.share_upper_le_75)}</td></tr>`).join("") +
    `</tbody></table></div></section></div>` +

    `<div class="cols c2"><section class="sec"><div class="hd"><h2>Population replay</h2><span class="aside">22,901 patients \u00b7 pilot rule set</span></div><div id="popChart"></div></section>` +
    `<section class="sec"><div class="hd"><h2>Criteria became</h2><span class="aside">${n(sr.n)} rows \u00b7 ${n((pilot.trials || {}).n)} trials</span></div>` +
    hbars([{ label: "Rule", value: sr.rule }, { label: "Model question", value: sr.text, color: "var(--model)" },
           { label: "Not in the data", value: sr.unobservable }, { label: "Needs a person", value: sr.human },
           { label: "Not about patient", value: sr.not_patient }], { total: sr.n }) +
    `<h3>By disease</h3><div class="tbl-wrap"><table><thead><tr><th>Disease</th><th class="num">Rows</th><th class="num">Rule</th><th class="num">Text</th><th class="num">Not in data</th><th class="num">Person</th></tr></thead><tbody>` +
    Object.entries(pilot.status_by_disease_rows || {}).map(([k, v]) => `<tr><td>${esc(k)}</td><td class="num">${n(v.n)}</td><td class="num">${v.rule_pct}%</td><td class="num">${v.text_pct}%</td><td class="num">${v.unobservable_pct}%</td><td class="num">${v.human_pct}%</td></tr>`).join("") +
    `</tbody></table></div><h3>Most often missing</h3><p class="small muted">${(pilot.missing_concepts_top || []).map((x) => `${esc(x[0])} (${x[1]})`).join(", ")}</p></section></div>` +

    `<div class="cols c2"><section class="sec"><div class="hd"><h2>Focus diseases</h2><span class="aside">Recruiting, interventional</span></div><table><thead><tr><th>Disease</th><th class="num">Trials</th><th class="num">Criteria</th><th class="num">Distinct</th></tr></thead><tbody>` +
    (r.focus_recruiting || []).map((x) => `<tr><td>${esc(x.subset)}</td><td class="num">${n(x.trials)}</td><td class="num">${n(x.criteria_rows)}</td><td class="num">${n(x.distinct_criteria)}</td></tr>`).join("") +
    `</tbody></table></section>` +
    `<section class="sec"><div class="hd"><h2>Most repeated criteria</h2></div><div class="tbl-wrap"><table><thead><tr><th class="num">Rows</th><th class="num">Trials</th><th>Text</th></tr></thead><tbody>` +
    (r.top_criteria || []).map((x) => `<tr><td class="num">${n(x.n_rows)}</td><td class="num">${n(x.n_studies)}</td><td>${esc(String(x.example_text).slice(0, 110))}</td></tr>`).join("") +
    `</tbody></table></div></section></div>`;

  const ay = r.age_by_year_adult || r.age_by_year || [];
  lineChart(document.getElementById("ageChart"), {
    labels: ay.map((x) => String(x.first_post_year)), height: 200, yMax: 1, yFmt: (v) => Math.round(v * 100) + "%", xEvery: 5, yTitle: "share of trials", endPad: 70,
    series: [{ name: "Any limit", color: "var(--s1)", values: ay.map((x) => x.share_any_upper) },
             { name: "\u2264 75", color: "var(--s2)", dash: "4 3", values: ay.map((x) => x.share_upper_le_75) },
             { name: "\u2264 65", color: "var(--s3)", dash: "1.5 2.5", values: ay.map((x) => x.share_upper_le_65) }],
  });
  const pm = pop.monthly || [];
  lineChart(document.getElementById("popChart"), {
    labels: pm.map((x) => x.month), height: 200, xEvery: 24, yTitle: "matches", endPad: 80, title: "Population replay by month",
    series: [{ name: "Candidates", color: "var(--s1)", values: pm.map((x) => x.candidates) },
             { name: "Ruled out", color: "var(--s2)", dash: "4 3", values: pm.map((x) => x.ruled_out) },
             { name: "0 to confirm", color: "var(--s3)", dash: "1.5 2.5", values: pm.map((x) => x.candidates_0) }],
  });
}

function showTab(which) {
  const reg = which === "registry";
  document.getElementById("viewTrials").style.display = reg ? "none" : "";
  document.getElementById("viewRegistry").style.display = reg ? "" : "none";
  document.getElementById("tabTrials").classList.toggle("on", !reg);
  document.getElementById("tabRegistry").classList.toggle("on", reg);
  document.getElementById("tabTrials").setAttribute("aria-selected", String(!reg));
  document.getElementById("tabRegistry").setAttribute("aria-selected", String(reg));
  setQs("view", reg ? "registry" : null);
  if (reg) loadRegistry();
}
document.getElementById("tabTrials").addEventListener("click", () => showTab("trials"));
document.getElementById("tabRegistry").addEventListener("click", () => showTab("registry"));

metaReady.then(() => loadTrials()).then(() => {
  const t = qs("trial");
  if (t) openTrial(t);
  else if (trials.length) openTrial(trials[0].nct_id);
});
if (qs("view") === "registry") showTab("registry");
