/* Dashboard: polls /api/dashboard every 2 s. The server answers from a cache keyed on the
   newest batch, so an idle poll costs one tiny query. */
"use strict";
header("/");

const POLL_MS = 2000;
let lastVersion = null;
let seenFeed = new Set();
let firstLoad = true;

function feedKey(c) { return [c.batch_id, c.patient_id, c.nct_id, c.ts, c.to].join("|"); }

function changeCell(c) {
  const from = c.from ? stateBadge(c.from_state, c.from) + '<span class="arrow">→</span>' : '<span class="muted small">new pair</span> ';
  return from + stateBadge(c.to_state, c.to);
}

function causeCell(c) {
  if (c.event) return `<span>${esc(c.event.text)}</span>${stubTag(c.event.stub)} <span class="muted small mono">${esc(c.event.code || "")}</span>`;
  return `<span class="muted">${esc(c.trigger_label || c.trigger || "")}</span>`;
}

function renderFeed(d) {
  const rows = d.feed || [];
  if (!rows.length) { document.getElementById("feed").innerHTML = `<tr><td colspan="6" class="empty">No status changes yet.</td></tr>`; return; }
  const html = rows.map((c) => {
    const k = feedKey(c);
    const isNew = !firstLoad && !seenFeed.has(k);
    return `<tr class="${isNew ? "new" : ""}"><td class="nowrap num">${dtm(c.ts)}</td>` +
      `<td>${patientLink(c.patient_id, "#" + encodeURIComponent(c.nct_id))}</td>` +
      `<td>${trialLink(c.nct_id)} <span class="muted small hide-narrow">${esc((c.title || "").slice(0, 60))}</span></td>` +
      `<td class="nowrap">${changeCell(c)}</td><td>${causeCell(c)}</td>` +
      `<td class="hide-narrow mono small">${c.criteria.map(critShort).map(esc).join(", ")}</td></tr>`;
  }).join("");
  document.getElementById("feed").innerHTML = html;
  seenFeed = new Set(rows.map(feedKey));
}

function stubAnswers() { return !!(META && META.answers && META.answers.any_stub); }

function renderMonth(m) {
  const el = document.getElementById("month");
  if (!m) { el.innerHTML = `<div class="empty">No simulated time yet.</div>`; return; }
  document.getElementById("mRange").textContent = `${day(m.from)} → ${day(m.to)}`;
  const net = m.net_candidates;
  const ro = Object.entries(m.ruled_out_by || {});
  el.innerHTML =
    `<div class="row" style="gap:18px">` +
    `<div><div class="muted small">New candidates</div><div class="num" style="font-size:22px;font-weight:650;color:var(--cand)">+${n(m.new_candidates)}</div></div>` +
    `<div><div class="muted small">Ruled out</div><div class="num" style="font-size:22px;font-weight:650;color:var(--out)">−${n(m.ruled_out)}</div></div>` +
    `<div><div class="muted small">Net candidates</div><div class="num" style="font-size:22px;font-weight:650">${net >= 0 ? "+" : ""}${n(net)}</div></div>` +
    `<div><div class="muted small">All changes</div><div class="num" style="font-size:22px;font-weight:650">${n(m.changes)}</div></div></div>` +
    `<h3>Why pairs were ruled out</h3>` +
    (ro.length ? `<table class="small"><tbody>${ro.map(([k, v]) => `<tr><td>${esc(k)}${stubTag(k === "model answer" && stubAnswers())}</td><td class="right num">${n(v)}</td></tr>`).join("")}</tbody></table>` : `<div class="muted small">none</div>`) +
    `<h3>What triggered changes</h3><div class="small">${Object.entries(m.by_trigger || {}).map(([k, v]) => `${esc(k)} <b class="num">${n(v)}</b>${stubTag(k === "model answer" && stubAnswers())}`).join(" · ")}</div>` +
    `<h3>Most active trials</h3>` +
    `<table class="small"><tbody>${(m.top_trials || []).map((t) => `<tr><td>${trialLink(t.nct_id)}</td><td class="muted">${esc((t.title || "").slice(0, 46))}</td><td class="right num nowrap" style="color:var(--cand)">+${t.gained}</td><td class="right num nowrap" style="color:var(--out)">−${t.lost}</td></tr>`).join("")}</tbody></table>`;
}

function render(d) {
  document.getElementById("schema").textContent = d.schema;
  document.getElementById("runInfo").textContent = d.run.query_name ? `run “${d.run.query_name}”, ${n(d.run.batches)} micro-batches, ${n(d.patients)} patients` : "";
  // live indicator: a batch committed in the last 10 s of wall time
  const age = d.run.last_commit ? (Date.parse(d.server_time) - Date.parse(d.run.last_commit)) / 1000 : null;
  const live = age !== null && age < 10;
  document.getElementById("live").className = "live" + (live ? " on" : "");
  document.getElementById("liveText").textContent = live ? "LIVE · replay running" : (d.run.last_commit ? `idle · last batch ${ago(d.run.last_commit, d.server_time)}` : "no batches yet");

  document.getElementById("kClock").textContent = day(d.clock);
  document.getElementById("kClockS").textContent = d.clock ? d.clock.slice(11, 19) + " UTC (simulated)" : "";
  document.getElementById("kEvents").textContent = n(d.events_processed);
  document.getElementById("kEventsS").textContent = "patient records applied";
  document.getElementById("kRate").textContent = n(Math.round(d.events_per_s_recent || 0));
  document.getElementById("kRateS").textContent = `last 10 batches · whole run ${n(Math.round(d.events_per_s_run || 0))}`;
  const lb = d.last_batch || {};
  document.getElementById("kLat").textContent = lb.latency_p50_ms != null ? `${n1(lb.latency_p50_ms / 1000)} / ${n1(lb.latency_p95_ms / 1000)} s` : "–";
  document.getElementById("kLatS").textContent = lb.batch_id != null ? `batch ${lb.batch_id}: ${n(lb.events)} events in ${n(lb.batch_ms)} ms` : "";
  document.getElementById("kJudge").textContent = n(d.judge.requests);
  const j = d.judge || {};
  const stubAns = !!j.any_stub;
  document.getElementById("kJudgeS").innerHTML = j.answered == null ? "answers: not wired yet"
    : `answers applied ${n(j.applied)} \u00b7 arrived stale ${n(j.stale)}` +
      (j.superseded != null ? ` \u00b7 superseded before judging ${n(j.superseded)}` : "") + stubTag(stubAns);
  document.getElementById("pAnsNote").innerHTML = stubAns && j.applied
    ? `These counts include the effect of ${n(j.applied)} applied test answers.${STUB_TAG}` : "";
  document.getElementById("kChanges").textContent = n(d.status_changes);
  document.getElementById("kChangesS").textContent = "status or items-left changes";

  const p = d.pairs;
  document.getElementById("pOut").textContent = n(p.ruled_out);
  document.getElementById("pOutS").textContent = `${n(p.ruled_out_deceased)} because the patient died`;
  document.getElementById("pCand").textContent = n(p.candidates);
  document.getElementById("pCandS").textContent = p.tracked != null
    ? `of ${n(p.pairs)} pairs (${n(p.tracked)} still tracked)` : `of ${n(p.pairs)} pairs`;
  const b = p.candidates_by_items_left;
  document.getElementById("pBuckets").innerHTML = stackBar(["0", "1", "2", "3+"].map((k) => ({ label: `${k} left`, value: b[k], color: BUCKET_COLOR[k] })));
  document.getElementById("pBucketTable").innerHTML = ["0", "1", "2", "3+"].map((k) =>
    `<tr><td>Candidate — ${k} item${k === "1" ? "" : "s"} left to confirm</td><td class="right num">${n(b[k])}</td><td class="right muted num">${pct(b[k] / (p.candidates || 1), 1)}</td></tr>`).join("");

  const bs = d.batches || [];
  document.getElementById("tpNote").textContent = bs.length ? `(last ${bs.length})` : "";
  barChart(document.getElementById("chartRate"), { labels: bs.map((x) => "#" + x.batch_id), values: bs.map((x) => x.events_per_s), color: "#1f6fb8", height: 120, title: "events per second" });
  lineChart(document.getElementById("chartLat"), {
    labels: bs.map((x) => "#" + x.batch_id), height: 120, title: "latency",
    series: [{ name: "p50", color: "#1f6fb8", values: bs.map((x) => x.latency_p50_ms) },
             { name: "p95", color: "#a63d32", values: bs.map((x) => x.latency_p95_ms) },
             { name: "batch time", color: "#9aa3ad", dash: "4 3", values: bs.map((x) => x.batch_ms) }],
  });
  renderMonth(d.last_month);
  renderFeed(d);
  firstLoad = false;
}

let lastNewData = null;   // wall time (browser) when a new batch was last drawn
let failures = 0;
let timer = null;

function clockText(t) { return t.toTimeString().slice(0, 8); }

function showUpdated(d) {
  const el = document.getElementById("updated");
  if (!lastNewData) { el.textContent = ""; return; }
  const lb = d && d.last_batch;
  el.textContent = `data of ${clockText(lastNewData)}` + (lb && lb.batch_id != null ? ` · batch ${lb.batch_id}` : "") +
    ` · checked ${clockText(new Date())}`;
}

let inflight = false;
async function poll() {
  if (inflight) return;      // one request at a time; the running one schedules the next tick
  clearTimeout(timer);
  inflight = true;
  if (!document.hidden) {
    try {
      const d = await api("/api/dashboard");
      const v = JSON.stringify(d.version);
      if (v !== lastVersion) { render(d); lastVersion = v; lastNewData = new Date(); }
      else {  // only the idle/live text depends on the wall clock
        const age = d.run.last_commit ? (Date.parse(d.server_time) - Date.parse(d.run.last_commit)) / 1000 : null;
        const live = age !== null && age < 10;
        document.getElementById("live").className = "live" + (live ? " on" : "");
        document.getElementById("liveText").textContent = live ? "LIVE · replay running" : (d.run.last_commit ? `idle · last batch ${ago(d.run.last_commit, d.server_time)}` : "no batches yet");
      }
      failures = 0;
      document.getElementById("kpis").classList.remove("stale");
      showUpdated(d);
    } catch (e) {
      // keep the last numbers on screen, but dim them and say since when they are old
      failures += 1;
      document.getElementById("kpis").classList.add("stale");
      document.getElementById("live").className = "live err";
      document.getElementById("liveText").textContent = `update failed (${failures}× in a row): ${e.message}` +
        (lastNewData ? ` · numbers shown are from ${clockText(lastNewData)}` : "");
      if (failures === 1) console.warn("dashboard poll failed:", e);
    }
  }
  inflight = false;
  // back off while the API is down (2 s, 4 s, ... up to 10 s), so a stopped server is not hammered
  timer = setTimeout(poll, failures ? Math.min(10000, POLL_MS * (1 + failures)) : POLL_MS);
}
// a tab that becomes visible again refreshes at once instead of waiting for the next tick
document.addEventListener("visibilitychange", () => { if (!document.hidden) poll(); });
metaReady.then(poll);
