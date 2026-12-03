/* Query page: (a) a trial -> its criteria (text, converted rule or why it stayed text/human/
   unobservable) and its candidates sorted by fewest items left; (b) registry-scale statistics. */
"use strict";
header("/query");

let trials = [];
let selected = null;
const DISEASE = { type2_diabetes: "T2 diabetes", hypertension: "Hypertension", ckd: "CKD", asthma: "Asthma", copd: "COPD" };

function dis(ds) { return (ds || []).map((d) => DISEASE[d] || d).join(", "); }

function trialRows(list) {
  const maxC = Math.max(1, ...list.map((t) => t.candidates));
  return list.map((t) => `<tr class="click${t.nct_id === selected ? " sel" : ""}" data-nct="${esc(t.nct_id)}">` +
    `<td><span class="mono">${esc(t.nct_id)}</span> <span class="muted">${esc(dis(t.diseases))}</span><br><span class="small">${esc((t.title || "").slice(0, 70))}</span></td>` +
    `<td class="right num nowrap">${n(t.candidates)}<br><span class="minibar" style="width:${Math.round((40 * t.candidates) / maxC)}px"></span></td>` +
    `<td class="right num">${n(t.ruled_out)}</td></tr>`).join("") || `<tr><td colspan="3" class="empty">No trial matches.</td></tr>`;
}

function filterList() {
  const q = document.getElementById("tq").value.trim().toLowerCase();
  const list = q ? trials.filter((t) => (t.nct_id + " " + (t.title || "") + " " + dis(t.diseases) + " " + (t.diseases || []).join(" ")).toLowerCase().includes(q)) : trials;
  document.getElementById("tlist").innerHTML = trialRows(list);
}

async function loadTrials() {
  try {
    trials = (await api("/api/trials")).trials;
    document.getElementById("tCount").textContent = `(${trials.length})`;
    filterList();
  } catch (e) { document.getElementById("tlist").innerHTML = `<tr><td class="err" colspan="3">${esc(e.message)}</td></tr>`; }
}

function critRow(c) {
  let rule;
  if (c.status === "rule") rule = `<div>${esc(c.rule_text || "")}</div>` + (c.opaque && c.opaque.length ? `<div class="muted small">Part a rule cannot check: ${esc(c.opaque.map((o) => (o.concept || o[0] || JSON.stringify(o)) + (o.why === "human" ? " (a person)" : o.why === "data" ? " (not in the data)" : "")).join("; "))}</div>` : "");
  else if (c.status === "not_patient") rule = `<span class="muted">Skipped: ${esc(c.reason || "not about the patient")}</span>`;
  else rule = `<span class="muted">${esc(c.reason || "")}</span>` + (c.missing_concepts && c.missing_concepts.length ? `<div class="small muted">Missing in the data: ${esc(c.missing_concepts.join("; "))}</div>` : "");
  return `<tr><td class="mono nowrap">${esc(critShort(c.criterion_id))}</td>` +
    `<td>${esc(c.text)}</td><td><span class="st st-${esc(c.category || c.status)}">${esc(c.status_label)}</span>` +
    (c.polarity === "unknown" ? `<div class="small muted">inclusion/exclusion unclear</div>` : "") + `</td>` +
    `<td class="small">${rule}</td>` +
    `<td class="right num">${c.rules_out_n ? `<b style="color:var(--out)">${n(c.rules_out_n)}</b>` : `<span class="muted">0</span>`}</td>` +
    `<td class="right num">${c.open_for_candidates_n ? n(c.open_for_candidates_n) : `<span class="muted">0</span>`}</td></tr>`;
}

async function openTrial(nct) {
  selected = nct;
  setQs("trial", nct);
  document.querySelectorAll("#tlist tr[data-nct]").forEach((tr) => tr.classList.toggle("sel", tr.dataset.nct === nct));
  const box = document.getElementById("trial");
  box.innerHTML = `<div class="panel"><div class="empty">loading ${esc(nct)}…</div></div>`;
  let d;
  try { d = await api("/api/trials/" + encodeURIComponent(nct)); } catch (e) { box.innerHTML = `<div class="panel err">${esc(e.message)}</div>`; return; }
  if (selected !== nct) return;
  const t = d.trial, c = d.counts;
  const byS = {};
  d.criteria.forEach((x) => { byS[x.status_label] = (byS[x.status_label] || 0) + 1; });
  const age = (t.min_age != null ? Math.round(t.min_age * 10) / 10 : "any") + "–" + (t.max_age != null ? Math.round(t.max_age * 10) / 10 : "any");
  box.innerHTML =
    `<div class="panel"><h1 style="margin-bottom:4px"><a class="mono" href="https://clinicaltrials.gov/study/${encodeURIComponent(t.nct_id)}" target="_blank" rel="noopener noreferrer">${esc(t.nct_id)}</a> ${esc(t.title || "")}</h1>` +
    `<div class="row small muted" style="gap:14px"><span>disease group: <b>${esc(dis(t.diseases))}</b></span><span>conditions: ${esc((t.conditions || []).join("; "))}</span><span>age ${esc(age)} years</span><span>sex ${esc(t.sex || "ALL")}</span></div>` +
    `<div class="row mt" style="gap:12px"><span class="badge b-cand">${n(c.candidates)} candidates</span><span class="badge b-out">${n(c.ruled_out)} ruled out</span>` +
    `<span class="muted small">(${n(c.ruled_out_deceased)} of them because the patient died) · simulated clock ${day(d.clock)}</span>` +
    (META && META.answers && META.answers.any_stub ? ` <span class="small">counts include test answers</span>${STUB_TAG}` : "") + `</div>` +
    `<div class="small mt">${Object.entries(byS).map(([k, v]) => `${esc(k)} <b>${v}</b>`).join(" · ")}</div></div>` +

    `<div class="grid g2w mt"><div class="panel"><h2>Candidates and ruled-out pairs at the end of each simulated month</h2><div id="tChart"></div></div>` +
    `<div class="panel"><h2>Candidates, fewest items left first <span class="muted small">(${d.candidates_shown} shown)</span></h2>` +
    `<div class="scroll" style="max-height:300px"><table class="small"><thead><tr><th>Patient</th><th>Status</th><th>Items left by kind</th><th class="hide-narrow">Sex/age</th></tr></thead><tbody>` +
    (d.candidates.map((p) => `<tr><td>${patientLink(p.patient_id, "#" + encodeURIComponent(t.nct_id))}</td><td class="nowrap">${stateBadge("candidate", p.label)}</td>` +
      `<td>${kindChips(p.breakdown)}</td><td class="hide-narrow">${esc(p.sex || "")} ${p.age != null ? p.age : ""}</td></tr>`).join("") || `<tr><td colspan="4" class="empty">No candidates.</td></tr>`) +
    `</tbody></table></div></div></div>` +

    `<div class="panel mt"><h2>Criteria (${d.criteria.length}): original text, converted rule, or why it stayed text / human / not in the data</h2>` +
    `<div class="tbl-wrap"><table><thead><tr><th>#</th><th>Original text</th><th>Kind</th><th>Converted rule / reason</th><th class="right" title="pairs this criterion rules out">Rules out</th><th class="right" title="candidates for whom this criterion is still open">Open for</th></tr></thead><tbody>` +
    d.criteria.map(critRow).join("") + `</tbody></table></div></div>`;

  const m = d.monthly || [];
  lineChart(document.getElementById("tChart"), {
    labels: m.map((r) => r.month), height: 190, title: "candidates per month",
    xEvery: 12,
    series: [{ name: "Candidates", color: "#1f6fb8", values: m.map((r) => r.candidates) },
             { name: "Ruled out", color: "#a63d32", values: m.map((r) => r.ruled_out) }],
  });
}

document.getElementById("tlist").addEventListener("click", (e) => {
  const tr = e.target.closest("tr[data-nct]");
  if (tr) openTrial(tr.dataset.nct);
});
document.getElementById("tq").addEventListener("input", filterList);

/* ------------------------------------------------------------------ registry */

let registryLoaded = false;
async function loadRegistry() {
  if (registryLoaded) return;
  const box = document.getElementById("viewRegistry");
  box.innerHTML = `<div class="panel"><div class="empty">loading…</div></div>`;
  let d;
  try { d = await api("/api/registry"); } catch (e) { box.innerHTML = `<div class="panel err">${esc(e.message)}</div>`; return; }
  registryLoaded = true;
  const r = d.registry, tt = r.totals || {}, pop = d.population || {}, pilot = r.pilot || {};
  const sr = pilot.status_rows || {};
  const kpi = (k, v, s) => `<div class="kpi"><div class="k">${k}</div><div class="v">${v}</div><div class="s">${s || "&nbsp;"}</div></div>`;
  const cbl = pop.candidates_by_items_left || {};
  box.innerHTML =
    `<div class="kpis">` +
    kpi("Trials in the registry", n(tt.trials), "ClinicalTrials.gov snapshot 2026-11-24") +
    kpi("Single criteria", n(tt.criteria_rows), `split by Spark · ${n1(tt.mean_criteria_per_trial)} per trial`) +
    kpi("Distinct criterion texts", n(tt.distinct_texts), `${pct(tt.share_exclusion)} exclusion rows`) +
    kpi("Criteria rows converted", n(sr.n), `${pct((sr.rule_pct || 0) / 100)} became executable rules`) +
    kpi("Synthetic patients", n(pop.patients), `${n(pop.replay_events)} replayed records`) +
    kpi("Pairs at the end", n((pop.candidates || 0) + (pop.ruled_out || 0)), `${n(pop.candidates)} candidates · ${n(pop.ruled_out)} ruled out`) +
    `</div>` +
    `<div class="grid g2"><div class="panel"><h2>Interventional trials with an upper age limit, by first-post year (pediatric-only trials excluded)</h2><div id="ageChart"></div>` +
    `<div class="small muted">Interventional trials of the full registry snapshot, without trials whose upper limit is under 18. Source: data/processed/stats/age_upper_limit_by_year_adult_trials.csv (Spark job 03).</div></div>` +
    `<div class="panel"><h2>Upper age limits by disease and period (adult trials)</h2><div class="tbl-wrap"><table class="small"><thead><tr><th>Disease</th><th>Period</th><th class="right">Trials</th><th class="right">Any upper limit</th><th class="right">≤ 65</th><th class="right">≤ 75</th></tr></thead><tbody>` +
    (r.age_by_disease_period || []).map((x) => `<tr><td>${esc(x.disease)}</td><td>${esc(x.period)}</td><td class="right num">${n(x.trials)}</td><td class="right num">${pct(x.share_any_upper)}</td><td class="right num">${pct(x.share_upper_le_65)}</td><td class="right num">${pct(x.share_upper_le_75)}</td></tr>`).join("") +
    `</tbody></table></div></div></div>` +

    `<div class="grid g2 mt"><div class="panel"><h2>All 22,901 patients, offline replay: pairs per simulated month</h2><div id="popChart"></div>` +
    `<div class="small muted">Rule set pilot_v2 (100 trials), R4 configuration; the stream reproduces these numbers exactly. At the end: candidates with 0 / 1 / 2 / 3+ items left = ${["0", "1", "2", "3+"].map((k) => n(cbl[k])).join(" / ")}.</div></div>` +
    `<div class="panel"><h2>Converting criteria into rules (loaded rule set: ${n(sr.n)} rows of ${n((pilot.trials || {}).n)} trials)</h2>` +
    stackBar([{ label: "Executable rule", value: sr.rule, color: "#1f5fae" }, { label: "Free text (model)", value: sr.text, color: "#7a4fb5" },
              { label: "Not in the data", value: sr.unobservable, color: "#6d7883" }, { label: "Needs a person", value: sr.human, color: "#b26b00" },
              { label: "Not about the patient", value: sr.not_patient, color: "#c9ced4" }]) +
    `<h3>By disease</h3><table class="small"><thead><tr><th>Disease</th><th class="right">Rows</th><th class="right">Rule</th><th class="right">Text</th><th class="right">Not in data</th><th class="right">Human</th></tr></thead><tbody>` +
    Object.entries(pilot.status_by_disease_rows || {}).map(([k, v]) => `<tr><td>${esc(k)}</td><td class="right num">${n(v.n)}</td><td class="right num">${v.rule_pct}%</td><td class="right num">${v.text_pct}%</td><td class="right num">${v.unobservable_pct}%</td><td class="right num">${v.human_pct}%</td></tr>`).join("") +
    `</tbody></table><h3>Concepts most often missing from the synthetic records</h3><div class="small">${(pilot.missing_concepts_top || []).map((x) => `${esc(x[0])} <b>${x[1]}</b>`).join(" · ")}</div></div></div>` +

    `<div class="grid g2 mt"><div class="panel"><h2>Focus diseases: recruiting interventional trials</h2><table class="small"><thead><tr><th>Disease</th><th class="right">Trials</th><th class="right">Criteria rows</th><th class="right">Distinct texts</th></tr></thead><tbody>` +
    (r.focus_recruiting || []).map((x) => `<tr><td>${esc(x.subset)}</td><td class="right num">${n(x.trials)}</td><td class="right num">${n(x.criteria_rows)}</td><td class="right num">${n(x.distinct_criteria)}</td></tr>`).join("") +
    `</tbody></table></div>` +
    `<div class="panel"><h2>Most repeated criterion texts in the registry</h2><table class="small"><thead><tr><th class="right">Rows</th><th class="right">Trials</th><th>Example text</th></tr></thead><tbody>` +
    (r.top_criteria || []).map((x) => `<tr><td class="right num">${n(x.n_rows)}</td><td class="right num">${n(x.n_studies)}</td><td>${esc(String(x.example_text).slice(0, 110))}</td></tr>`).join("") +
    `</tbody></table></div></div>`;

  const ay = r.age_by_year_adult || r.age_by_year || [];
  lineChart(document.getElementById("ageChart"), {
    labels: ay.map((x) => String(x.first_post_year)), height: 210, yMax: 1, yFmt: (v) => Math.round(v * 100) + "%", xEvery: 3,
    series: [{ name: "any upper limit", color: "#1f6fb8", values: ay.map((x) => x.share_any_upper) },
             { name: "upper limit ≤ 75", color: "#b26b00", values: ay.map((x) => x.share_upper_le_75) },
             { name: "upper limit ≤ 65", color: "#a63d32", values: ay.map((x) => x.share_upper_le_65) }],
  });
  const pm = pop.monthly || [];
  lineChart(document.getElementById("popChart"), {
    labels: pm.map((x) => x.month), height: 210, xEvery: 12,
    series: [{ name: "Candidates", color: "#1f6fb8", values: pm.map((x) => x.candidates) },
             { name: "Ruled out", color: "#a63d32", values: pm.map((x) => x.ruled_out) },
             { name: "Candidates with 0 left", color: "#0f4c8a", dash: "4 3", values: pm.map((x) => x.candidates_0) }],
  });
}

function showTab(which) {
  const reg = which === "registry";
  document.getElementById("viewTrials").style.display = reg ? "none" : "";
  document.getElementById("viewRegistry").style.display = reg ? "" : "none";
  document.getElementById("tabTrials").classList.toggle("on", !reg);
  document.getElementById("tabRegistry").classList.toggle("on", reg);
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
