/* "Send a record": send one new record for a demo patient and watch it pass through the pipeline.

   Uses the demo endpoints, which exist only when the service runs with demo controls:
     GET  /api/demo/scenarios            -> [{id, kind, patient_id, nct_id, record, expect}]   (202 or 503 while computed)
     POST /api/demo/events {scenario_id} -> {event_id, produced_at, offset, replaced?, record?} (409 when stale)
     GET  /api/trace/{event_id}          -> {stages, status_changes, model_questions, consequence, timings, and plain
                                             numbers: batch_id, batch_events, offset_first, step_ms, rules_*, n_*}
   Without them the panel is hidden. On Live the trace is drawn inside the pipeline diagram (window.PipeTrace);
   elsewhere it is a card under the list. The question the record was chosen for is followed on its own (asked,
   answered, applied); the other questions it raised are a count that ticks up. */
"use strict";

const TryIt = (() => {
  const POLL_MS = 500, SLOW_MS = 2000, GIVE_UP_S = 120, MODEL_WAIT_S = 90, FOLLOW_S = 300, PREP_MS = 2000, PREP_TRIES = 120;
  const STAGES = [["produced", "Produced", ["producer"]], ["read", "Read by Spark", ["kafka", "spark"]], ["evaluated", "Evaluated", ["spark"]],
    ["committed", "Committed", ["pg"]], ["asked", "Model asked", ["model"]], ["applied", "Answer applied", ["model", "spark", "pg"]]];
  function stageKey(name) {
    const s = String(name || "").toLowerCase();
    if (/produc|kafka/.test(s)) return "produced";
    if (/read|consum|spark/.test(s)) return "read";
    if (/evaluat|rule|engine/.test(s)) return "evaluated";
    if (/commit|postgres|store|written/.test(s)) return "committed";
    if (/appl/.test(s)) return "applied";
    if (/answer/.test(s)) return "answered";
    if (/ask|question|judge|model/.test(s)) return "asked";
    return null;
  }
  const num = (x) => (x === null || x === undefined || x === "" || !Number.isFinite(+x) ? null : +x);
  /* times arrive as ISO strings (or, for a while, epoch numbers) */
  const tms = (v) => (v === null || v === undefined || v === "" ? null : typeof v === "number" ? (v < 1e12 ? v * 1000 : v) : Date.parse(v));
  let RUN = 0;   // a new Send stops following the previous trace

  function scenariosOf(d) { return Array.isArray(d) ? d : (d && (d.scenarios || d.items)) || []; }
  /* {list} when ready, {wait} while the list is being computed (202 / 503) or the service is away, {gone} otherwise */
  async function getScenarios() {
    if (!(await hasRoute("/api/demo/scenarios"))) return { gone: true };
    let r;
    try { r = await fetch("/api/demo/scenarios", { headers: { Accept: "application/json" } }); } catch (e) { return { wait: true }; }
    if (r.status === 202 || r.status === 503 || r.status === 502) return { wait: true };
    if (!r.ok) return { gone: true };
    try { return { list: scenariosOf(await r.json()) }; } catch (e) { return { gone: true }; }
  }

  const KIND_CHIP = {
    rule_out: ["out", "Rule out"], fewer_items: ["cand", "Fewer to confirm"], more_items: ["cand", "More to confirm"],
    model_question: ["model", "Model question"], back_to_candidate: ["cand", "Back to candidate"], timer: ["time", "Time passes"],
  };
  function kindChip(k) { const c = KIND_CHIP[k] || ["rule", String(k || "record").replace(/_/g, " ")]; return chip(c[0], c[1]); }
  function itemsOf(e, side) { return num(e[side + "_items_left"]) !== null ? num(e[side + "_items_left"]) : num(e[side + "_blocking"]); }
  /* the promised effect as chips: "Candidate -> Ruled out", "Candidate 6 -> 5 to confirm", "Question: exclusion 7" */
  function effectChips(e, kind) {
    if (!e) return "";
    if ((kind || e.kind) === "model_question")
      return chip("model", "Question") + (e.criterion_id ? ` <span class="mono small" title="${esc(e.criterion_text || "")}">${esc(critName(e.criterion_id))}</span>` : "");
    const a = stateOf(e.from_status), b = stateOf(e.to_status);
    const fb = itemsOf(e, "from"), tb = itemsOf(e, "to");
    if (a && a === b) return stateBadge(a, a === "candidate" ? "Candidate" : "Ruled out") + (fb !== null && tb !== null && fb !== tb ? ` <span class="mono small">${fb}→${tb} to confirm</span>` : "");
    return (a ? stateBadge(a) : `<span class="faint">new</span>`) + `<span class="arrow">→</span>` + (b ? stateBadge(b) : "");
  }
  /* a question's resulting change, given as fields or as "NCT.. a -> b, items left 30 -> 27" */
  function changeChips(c) {
    if (c && typeof c === "object") return effectChips({ from_status: c.from_status, to_status: c.to_status, from_items_left: c.from_items_left != null ? c.from_items_left : c.from_blocking, to_items_left: c.to_items_left != null ? c.to_items_left : c.to_blocking });
    const m = /(\w+) -> (\w+)(?:, items left (\d+) -> (\d+))?/.exec(String(c || ""));
    return m ? effectChips({ from_status: m[1], to_status: m[2], from_items_left: m[3], to_items_left: m[4] }) : "";
  }
  function recordCell(r) {
    if (!r) return "";
    const value = r.value != null ? r.value : r.value_num != null ? r.value_num : r.value_text;
    const v = value != null && value !== "" ? ` ${typeof value === "number" ? n1(value) : value}${r.unit ? " " + r.unit : ""}` : "";
    const label = r.label || r.display || "";
    const sys = r.code_system || r.system || "";
    const type = r.type ? `<span class="faint">${esc(r.type)}</span> ` : "";
    // no name of its own (or the name is the code): the code once
    if (r.code && (!label || String(label).trim() === String(r.code).trim()))
      return `${type}<span class="mono small">${esc((sys + " " + r.code).trim())}</span>${v ? esc(v) : ""}`;
    const name = String(label || r.type || r.kind || "").split(" or ")[0];
    return `<span title="${esc(label + v)}">${type}${esc(name + v)}</span>` +
      (r.code ? ` <span class="mono tiny faint">${esc((sys + " " + r.code).trim())}</span>` : "");
  }
  function scenRow(s, compact) {
    return `<tr data-row="${esc(s.id)}"><td>${kindChip(s.kind || (s.expect || {}).kind)}</td>` +
      (compact ? "" : `<td class="hn">${s.patient_id ? patientLink(s.patient_id, s.nct_id ? "#" + encodeURIComponent(s.nct_id) : "") : ""}</td>`) +
      `<td class="hn">${s.nct_id ? trialLink(s.nct_id) : ""}</td><td>${recordCell(s.record) || esc(s.title || "")}</td>` +
      `<td>${effectChips(s.expect, s.kind)}</td><td><button type="button" class="sm primary" data-sid="${esc(s.id)}">Send</button></td></tr>`;
  }
  function head(compact) {
    return `<colgroup><col class="c-k">${compact ? "" : `<col class="c-p">`}<col class="c-t"><col><col class="c-e"><col class="c-b"></colgroup>` +
      `<thead><tr><th>Kind</th>${compact ? "" : `<th class="hn">Patient</th>`}<th class="hn">Trial</th><th>Record</th><th>Expected</th><th></th></tr></thead>`;
  }
  const countLine = (k) => `${k} prepared record${k === 1 ? "" : "s"}`;

  /* ------------------------------------------------------------------ trace parts, card and slots */
  /* parts: {head, total, stages: [{label, cls, ms, fact}], outcome, extra, note, err} */
  /* the model's reasoning for the promised question: criterion, verdict, who answered, how sure, why, and what it did */
  function reasonHtml(q, a, stale) {
    const stub = a.stub === true || /^stub/i.test(a.model || q.model || "");
    const model = a.model || q.model || "";
    const conf = typeof a.confidence === "number" ? a.confidence.toFixed(2) : a.confidence;
    const text = a.criterion_text || "";
    const verdict = a.verdict_label || verdictLabel(a.verdict || q.verdict);
    return `<div class="reason">` +
      `<div class="r-crit" title="${esc(text)}"><span class="mono">${esc(critName(q.criterion_id))}</span>${text ? ` <span class="muted">${esc(text)}</span>` : ""}</div>` +
      `<div class="r-v">${chip("model", verdict)}` +
      (stub ? stubTag(true) : model ? `<span class="r-m mono">${esc(model)}</span>` : "") +
      (conf != null && conf !== "" && !stub ? `<span class="r-k">confidence <span class="mono">${esc(conf)}</span></span>` : "") + `</div>` +
      (a.evidence ? `<p class="r-e">${esc(a.evidence)}</p>` : "") +
      `<div class="r-c">${stale ? `<span class="faint small">superseded: the patient's records changed before the answer arrived</span>`
        : q.change ? changeChips(q.change) : (q.outcome || q.applied_at) ? `<span class="faint small">no change in state</span>` : `<span class="faint small">waiting to be applied</span>`}</div>` +
      `</div>`;
  }
  function stageHtml(st) {
    return `<div class="stg${st.cls ? " " + st.cls : ""}"><div class="nm">${st.label}</div><div class="ms${st.faintMs ? " faint" : ""}">${st.ms || ""}</div>` +
      (st.fact ? `<div class="fact">${st.fact}</div>` : "") + `</div>`;
  }
  function cardHtml(p) {
    if (p.note) return `<p class="small muted">${p.note}</p>`;
    return `<div class="top-l"><span>${p.head || ""}</span><span class="total">${p.total || ""}</span></div>` +
      (p.stages ? `<div class="stages">${p.stages.map(stageHtml).join("")}</div>` : "") +
      (p.reason || "") + (p.outcome ? `<div class="outcome">${p.outcome}</div>` : "") + (p.extra || "") + (p.err ? `<p class="err">${esc(p.err)}</p>` : "");
  }
  /* the two halves drawn beside the model node on Live */
  function slotHtml(p) {
    if (p.note) return { l: `<div class="pt-head"><span class="small muted">${p.note}</span></div>`, r: "" };
    return {
      l: `<div class="pt-head">${p.head || ""}</div><div class="stages pt-stages">${(p.stages || []).map(stageHtml).join("")}</div>` + (p.reason || ""),
      r: `<div class="total">${p.total || ""}</div>` + (p.outcome ? `<div class="outcome">${p.outcome}</div>` : "") + (p.extra || "") +
        (p.err ? `<p class="err">${esc(p.err)}</p>` : ""),
    };
  }
  /* a quiet stand-in of the same shape before anything is sent */
  function placeholderParts() {
    return { head: `<span class="faint">Send a record to trace it through the pipeline</span>`, total: "",
      stages: STAGES.map(([, label]) => ({ label, cls: "idle" })), outcome: "" };
  }

  /* ------------------------------------------------------------------ mount */
  /* opts: {only: patient id, compact: one-line list for the patient page, onDone(trace, scenario)} */
  async function mount(el, opts) {
    opts = opts || {};
    const compact = !!opts.compact;
    const pipe = !compact && typeof window.PipeTrace === "function";
    let got;
    for (let tries = 0; tries < PREP_TRIES; tries++) {
      got = await getScenarios();
      if (!got.wait) break;
      if (!el.isConnected) return;
      // the list is still being computed: placeholder rows (not on the patient page), ask again
      if (!compact) el.innerHTML = `<section class="try"><div class="hd"><h3 style="margin:0">Send a record</h3><span class="tiny faint">preparing records</span></div>` +
        `<table class="scen-t">${head(false)}<tbody>${[0, 1, 2].map(() => `<tr><td colspan="6"><span class="sk" style="width:${60 + Math.random() * 30}%"></span></td></tr>`).join("")}</tbody></table></section>`;
      await new Promise((r) => setTimeout(r, PREP_MS));
    }
    if (!el.isConnected) return;
    const pick = (list) => (opts.only ? list.filter((x) => x.patient_id === opts.only) : list);
    let sc = got && got.list ? pick(got.list) : [];
    const kept = restoreable(opts);
    if (!sc.length) {
      el.innerHTML = ""; el.hidden = true;
      // the list has moved on, but the last trace on Live can still be shown
      if (pipe && kept) { CLEAR = () => window.PipeTrace("clear"); run(el, (p) => window.PipeTrace(p, true), kept.s, opts, async () => {}, kept); }
      return;
    }
    el.hidden = false;
    const table = `<table class="scen-t${compact ? " compact" : ""}">${head(compact)}<tbody>${sc.map((x) => scenRow(x, compact)).join("")}</tbody></table>`;
    el.innerHTML = compact
      ? `<details class="prep"><summary><span id="scenNote">${countLine(sc.length)}</span></summary>${table}<div class="trace" aria-live="polite" hidden></div></details>`
      : `<div class="trace" aria-live="polite" hidden></div><details class="try prep"${pref("ctmSendList") === "closed" ? "" : " open"}>` +
        `<summary><span class="sum-t">Send a record</span><span class="tiny faint" id="scenNote">${countLine(sc.length)}</span></summary>${table}</details>`;
    const traceEl = el.querySelector(".trace");
    const det = el.querySelector("details.try");
    if (det) det.addEventListener("toggle", () => pref("ctmSendList", det.open ? null : "closed"));
    if (pipe) window.PipeTrace(null, true);
    const paint = (p) => {
      if (pipe) { window.PipeTrace(p, true); return; }
      traceEl.hidden = false;
      traceEl.innerHTML = cardHtml(p);
    };
    CLEAR = () => {
      if (pipe) window.PipeTrace("clear");
      else { traceEl.hidden = true; traceEl.innerHTML = ""; }
      setButtons(el, true);
    };
    el.addEventListener("click", (e) => {
      const b = e.target.closest("button[data-sid]");
      if (!b || b.disabled) return;
      const s = sc.find((x) => String(x.id) === b.dataset.sid);
      if (!s) return;
      run(el, paint, s, opts, async () => {
        // the server's list has moved on: take the current one
        sc = sc.filter((x) => x !== s);
        const fresh = await getScenarios();
        if (fresh.list) sc = pick(fresh.list);
        const tb = el.querySelector(".scen-t tbody");
        if (tb) tb.innerHTML = sc.map((x) => scenRow(x, compact)).join("");
        const note = el.querySelector("#scenNote");
        if (note) note.textContent = countLine(sc.length);
      });
    });
    if (kept) {
      if (compact) { const d = el.querySelector("details.prep"); if (d) d.open = true; }
      run(el, paint, kept.s, opts, async () => {}, kept);
    }
  }

  /* the last sent record survives a reload of the page (per tab) until "clear" */
  const KEEP = "ctmLastTrace";
  function keep(s, sent) { try { sessionStorage.setItem(KEEP, JSON.stringify({ s, sent })); } catch (e) { /* storage blocked */ } }
  function restoreable(opts) {
    let k = null;
    try { k = JSON.parse(sessionStorage.getItem(KEEP) || "null"); } catch (e) { k = null; }
    if (!k || !k.s || !k.sent || !k.sent.event_id) return null;
    if (opts.only && k.s.patient_id !== opts.only) return null;
    return k;
  }
  let CLEAR = null;
  document.addEventListener("click", (e) => {
    if (!e.target.closest("button[data-trace-clear]")) return;
    try { sessionStorage.removeItem(KEEP); } catch (err) { /* storage blocked */ }
    RUN += 1;
    light([]);
    if (CLEAR) CLEAR();
  });

  function setButtons(el, on, sid) {
    el.querySelectorAll("button[data-sid]").forEach((b) => { b.disabled = !on; });
    el.querySelectorAll("tr[data-row]").forEach((tr) => tr.classList.toggle("running", !on && tr.dataset.row === sid));
  }
  function light(ids) { if (window.PipeLight) window.PipeLight(ids); }

  async function run(el, paint, s, opts, drop, kept) {
    const me = ++RUN;
    setButtons(el, false, s.id);
    paint({ head: `${kindChip(s.kind)} <span class="faint">${kept ? "" : "Sending…"}</span>`, total: "", stages: STAGES.map(([, label]) => ({ label, cls: "idle" })) });
    if (!opts.compact && !kept) {
      const anchor = document.getElementById("hPipe");
      if (anchor) {
        const r = anchor.getBoundingClientRect();
        if (r.top < 60 || r.top > window.innerHeight * 0.5) { anchor.scrollIntoView({ block: "start", behavior: REDUCED ? "auto" : "smooth" }); window.scrollBy(0, -110); }
      }
    }
    let sent = kept ? kept.sent : null;
    if (!sent) try {
      sent = await api("/api/demo/events", { method: "POST", headers: { "Content-Type": "application/json", Accept: "application/json" },
        body: JSON.stringify({ scenario_id: s.id }) });
    } catch (e) {
      if (e.status === 409 || e.status === 404) {
        // the prepared record is out of date or no longer listed: drop it, reload the list
        const tr = el.querySelector(`tr[data-row="${CSS.escape(String(s.id))}"]`);
        if (tr) tr.remove();
        paint({ note: "That record is out of date; the list was refreshed." });
        await drop();
      } else paint({ note: `<span class="err">Not sent: ${esc(e.message)}</span>` });
      setButtons(el, true);
      return;
    }
    if (!kept) keep(s, sent);
    light(["producer"]);
    const t0 = tms(sent.produced_at) || Date.now();
    const started = Date.now();
    const promised = Object.assign({ kind: s.kind }, s.expect || {});
    const record = sent.replaced && sent.record ? sent.record : s.record;
    let unlit = false;
    let last = null, finished = false, released = false, fails = 0, committedAt = null, drawn = null, errLine = "";

    const isAnsT = (q) => !!(q.verdict || q.answered_at);
    /* the promised answer's reasoning: from the trace when it carries it, else from the match itself */
    let pairAns = null, pairTries = 0, pairBusy = false;
    const answerOf = (q) => {
      const a = Object.assign({}, pairAns || {});
      for (const k of ["verdict", "model", "evidence", "confidence", "criterion_text"]) if (q[k] !== undefined && q[k] !== null) a[k] = q[k];
      a.criterion_id = q.criterion_id;
      // a criterion that the answer settled no longer appears on the match: the prepared record carries its text
      if (!a.criterion_text && promised.criterion_id === q.criterion_id) a.criterion_text = promised.criterion_text;
      return a;
    };
    const fetchPairAnswer = async (q) => {
      if (pairBusy || pairTries >= 6 || !s.patient_id || !s.nct_id) return;
      if (q.evidence && q.criterion_text) return;
      pairBusy = true; pairTries += 1;
      try {
        const p = await api(`/api/patients/${encodeURIComponent(s.patient_id)}/pairs/${encodeURIComponent(s.nct_id)}`);
        const items = (p.failed || []).concat(...(p.pending_groups || []).map((g) => g.items || []));
        const it = items.find((c) => c.criterion_id === q.criterion_id);
        if (it) {
          const a = it.answer || {};
          pairAns = { criterion_text: it.text, evidence: a.evidence, confidence: a.confidence, model: a.model, verdict: a.verdict,
            verdict_label: a.verdict_label, stub: a.stub, source: a.source };
          if (a.evidence || a.verdict) pairTries = 99;
        }
      } catch (e) { /* the trace still shows the verdict */ }
      pairBusy = false;
    };
    const facts = (tr) => {
      const byKey = {};
      // the earliest stage of each kind (model stages repeat once per question)
      (tr.stages || []).forEach((x) => { const k = stageKey(x.name); if (k && (!byKey[k] || tms(x.at) < tms(byKey[k].at))) byKey[k] = x; });
      const det = (k) => String((byKey[k] || {}).detail || "");
      const m1 = /batch (\d+) \((\d+) events?/.exec(det("read"));
      const stepMs = tr.step_ms && typeof tr.step_ms === "object" ? num(tr.step_ms.evaluated != null ? tr.step_ms.evaluated : tr.step_ms.evaluate) : num(tr.step_ms);
      const evMs = stepMs !== null ? stepMs : num((/([\d.]+) ms/.exec(det("evaluated")) || [])[1]);
      const qs_ = tr.model_questions || [];
      const cid = ((tr.consequence || {}).promised || {}).criterion_id || promised.criterion_id;
      const target = promised.kind === "model_question"
        ? qs_.find((q) => q.promised === true) || (cid ? qs_.find((q) => q.criterion_id === cid) : null) || null : null;
      const isAns = (q) => q.verdict || q.answered_at;
      // an answer that arrived after the patient's facts changed is recorded but not used
      const isStale = (q) => !!q.outcome && q.outcome !== "applied";
      const isApp = (q) => (q.outcome ? q.outcome === "applied" : !!q.applied_at);
      const firstT = (f) => qs_.filter(f).map((q) => tms(q.applied_at || q.answered_at)).filter(Boolean).sort((a, b) => a - b)[0] || null;
      return {
        byKey, target,
        offset: num(tr.offset_first) !== null ? num(tr.offset_first) : num(sent.offset),
        batch: num(tr.batch_id) !== null ? num(tr.batch_id) : m1 ? +m1[1] : null,
        batchN: num(tr.batch_events) !== null ? num(tr.batch_events) : m1 ? +m1[2] : null,
        sel: num(tr.rules_selected_tracked) !== null ? num(tr.rules_selected_tracked) : num(tr.rules_checked),
        total: num(tr.rules_total), evals: num(tr.evaluations), evMs,
        changes: num(tr.n_status_changes) !== null ? num(tr.n_status_changes) : (tr.status_changes || []).length,
        questions: num(tr.n_model_questions) !== null ? num(tr.n_model_questions) : qs_.length,
        answered: qs_.filter(isAns).length, applied: qs_.filter(isApp).length, stale: qs_.filter(isStale).length,
        targetStale: target ? isStale(target) : false,
        askedAt: target ? tms(target.asked_at) : qs_.map((q) => tms(q.asked_at)).filter(Boolean).sort((a, b) => a - b)[0] || null,
        appliedAt: target ? (isApp(target) ? tms(target.applied_at) || tms(target.answered_at) : null) : firstT(isApp),
      };
    };

    const elapsed = () => `<span class="elapsed">+${((Date.now() - started) / 1000).toFixed(1)} s</span>`;
    const draw = () => {
      const tr = last || {};
      const F = facts(tr);
      const at = {
        produced: t0, read: tms((F.byKey.read || {}).at), evaluated: tms((F.byKey.evaluated || {}).at), committed: tms((F.byKey.committed || {}).at),
      };
      at.asked = F.questions ? F.askedAt || at.committed : null;
      at.applied = F.appliedAt || (F.target ? null : tms((F.byKey.applied || {}).at));
      if (at.committed && !committedAt) committedAt = Date.now();
      const T = F.target;
      const fact = {
        produced: F.offset !== null ? `offset <b>${n(F.offset)}</b>` : "",
        read: F.batch !== null ? `batch <b>#${n(F.batch)}</b>${F.batchN !== null ? ` · <b>${n(F.batchN)}</b> records` : ""}` : "",
        evaluated: F.sel !== null ? `<b>${n(F.sel)}</b>${F.total ? ` of ${n(F.total)}` : ""} rules` +
          (F.evals !== null ? ` · <b>${n(F.evals)}</b> evaluations` : "") + (F.evMs !== null ? ` · <b>${n1(F.evMs)}</b> ms` : "") : "",
        committed: at.committed ? `<b>${n(F.changes)}</b> change${F.changes === 1 ? "" : "s"}` : "",
        asked: F.questions ? (T ? `${esc(critName(T.criterion_id))} · ` : "") + `<b>${n(F.questions)}</b> question${F.questions === 1 ? "" : "s"}` : "",
        applied: T && T.verdict ? `<b>${esc(verdictLabel(T.verdict))}</b>${stubTag(/^stub/i.test(T.model || ""))}`
          : F.applied ? `<b>${n(F.applied)}</b> applied` : "",
      };
      const noModel = at.committed && !F.questions;
      let reached = 0;
      const lit = [];
      const stages = STAGES.map(([k, label, nodes], i) => {
        const t = at[k];
        const m = k === "asked" || k === "applied";
        // a record with no promised question (rule-out, fewer items): its questions are paced background work,
        // so this is not a step about to complete
        if (k === "applied" && !T && F.questions && at.committed)
          return { label: "Model answers", cls: "na", ms: "background", fact: F.applied ? `<b>${n(F.applied)}</b> applied` : "" };
        if (t) {
          reached = i + 1;
          nodes.forEach((x) => lit.push(x));
          return { label, cls: "done" + (m ? " m" : ""), ms: "+" + (i === 0 ? "0 ms" : ms(Math.max(0, t - t0))), fact: fact[k] };
        }
        if (m && noModel) return { label, cls: "na", ms: "not needed" };
        if (k === "applied" && at.asked) return { label, cls: finished ? "na" : "now", ms: finished ? "queued" : "waiting", faintMs: true };
        const now = i === reached && !finished;
        return { label, cls: now ? "now" : "idle", ms: now ? "waiting" : "", faintMs: true };
      });
      if (me === RUN && !unlit) light(lit);
      const tot = num((tr.timings || {}).produced_to_committed_ms);
      const totalMs = at.applied && T ? at.applied - t0 : at.committed ? (tot !== null ? tot : at.committed - t0) : null;
      const cons = tr.consequence || {};
      const prom = Object.assign({}, promised, cons.promised || {});
      const happened = promised.kind === "model_question" ? (T && F.targetStale ? false : T && at.applied ? true : null) : cons.happened;
      // the promised question is shown above; the record's other questions are background work at a slow,
      // paced rate, so they are counted as queued and the answered count stays secondary
      const rest = Math.max(0, F.questions - (T ? 1 : 0));
      const restLeft = Math.max(0, rest - Math.max(0, F.answered - (T && isAnsT(T) ? 1 : 0)));
      const queued = restLeft ? `${n(restLeft)} ${T ? "more " : ""}question${restLeft === 1 ? "" : "s"} queued for the model (background)` : "";
      const counts = F.questions ? `<span class="small">${chip("model", queued || `${n(F.answered)} of ${n(F.questions)} answered`)}</span>` +
        ` <span class="tiny faint">${queued ? `${n(F.answered)} of ${n(F.questions)} answered` : ""}` +
        (F.answered ? `${queued ? " · " : ""}${n(F.applied)} applied${F.stale ? ` · ${n(F.stale)} superseded` : ""}` : "") + `</span>` : "";
      const flips = (tr.status_changes || []).filter((c) => stateOf(c.from_status) && stateOf(c.from_status) !== stateOf(c.to_status) && c.nct_id !== s.nct_id).slice(0, 3);
      paint({
        head: `${kindChip(s.kind || promised.kind)} ${idCopy(sent.event_id, String(sent.event_id).slice(0, 12))} ` +
          (opts.compact ? "" : `<span class="faint">·</span> ${s.patient_id ? patientLink(s.patient_id, "#" + encodeURIComponent(s.nct_id || "")) : ""} `) +
          `<span class="faint">·</span> ${s.nct_id ? trialLink(s.nct_id) : ""} <span class="faint">·</span> <span class="small">${recordCell(record)}</span>` +
          `${sent.replaced ? ` <span class="faint tiny">(equivalent record)</span>` : ""}`,
        total: (totalMs !== null ? `<b>${ms(totalMs)}</b> <span class="faint">${at.applied && T ? "to answer" : "to commit"}</span>` : elapsed()) +
          (released ? ` <button type="button" class="link tiny clr" data-trace-clear title="Remove this trace">clear</button>` : ""),
        stages,
        outcome: at.committed ? `<span class="faint">Expected</span>${effectChips(prom, promised.kind)}` +
          (happened === true ? `<span class="ok">✓ happened</span>` : happened === false ? `<span class="no">${F.targetStale ? "superseded" : "not seen"}</span>`
            : `<span class="faint">${T ? "waiting for the answer" : "checking"}</span>`) +
          (s.patient_id && s.nct_id && !opts.compact ? `<a class="small" href="/patient?id=${encodeURIComponent(s.patient_id)}#${encodeURIComponent(s.nct_id)}">Open match</a>` : "") +
          counts : "",
        reason: T && isAnsT(T) ? reasonHtml(T, answerOf(T), F.targetStale) : "",
        extra: at.committed && flips.length ? `<div class="tiny faint mt">Also changed: ${flips.map((c) => `${esc(c.nct_id)} → ${stateOf(c.to_status) === "candidate" ? "candidate" : "ruled out"}`).join(" · ")}</div>` : "",
        err: errLine,
      });
    };

    const release = () => { if (!released) { released = true; setButtons(el, true); } };
    const poll = async () => {
      if (me !== RUN) { release(); return; }
      try {
        const tr = await optionalApi(`/api/trace/${encodeURIComponent(sent.event_id)}`);
        if (tr) { last = tr; fails = 0; errLine = ""; }
      } catch (e) {
        fails += 1;
        if (fails >= 4) errLine = "Trace not reachable: " + e.message;
      }
      let again = true;
      try {
        const F = last ? facts(last) : null;
        const committed = F && F.byKey.committed;
        if (F && F.target && isAnsT(F.target) && (F.target.outcome || F.target.applied_at)) { await fetchPairAnswer(F.target); }
        // the controls come back as soon as the record is committed; answers keep arriving after that
        if (committed) release();
        const wantAnswer = promised.kind === "model_question";
        const waitedModel = committedAt && (Date.now() - committedAt) / 1000 > MODEL_WAIT_S;
        const age = (Date.now() - started) / 1000;
        if (!finished && ((committed && (!wantAnswer || (F && F.appliedAt) || waitedModel)) || age > GIVE_UP_S || fails >= 10)) {
          finished = true;
          release();
          setTimeout(() => { unlit = true; if (me === RUN) light([]); }, 6000);
          if (opts.onDone && !kept) opts.onDone(last, s);
        }
        const sig = JSON.stringify(last) + JSON.stringify(pairAns) + errLine + finished;
        if (sig !== drawn) { drawn = sig; draw(); }
        // after the promised effect, follow the count of answers for a few minutes at a slower pace
        if (finished && (age > FOLLOW_S || fails >= 10 || (F && F.questions && F.answered >= F.questions) || (F && !F.questions && committed))) again = false;
      } catch (e) {
        errLine = "Trace could not be shown: " + e.message;
        finished = true;
        release();
        try { draw(); } catch (e2) { paint({ note: `<span class="err">${esc(errLine)}</span>` }); }
        again = false;
      }
      if (again) setTimeout(poll, finished ? SLOW_MS : POLL_MS);
    };
    const ticker = setInterval(() => {
      if (finished || me !== RUN) { clearInterval(ticker); return; }
      document.querySelectorAll(".elapsed").forEach((e) => { e.textContent = "+" + ((Date.now() - started) / 1000).toFixed(1) + " s"; });
    }, 100);
    try { draw(); } catch (e) { /* first frame without a trace */ }
    poll();
  }

  return { mount, slotHtml, cardHtml, placeholderParts, stageHtml };
})();
