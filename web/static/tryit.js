/* "Send a record": send one new record for a demo patient and watch it pass through the pipeline.

   Uses the demo endpoints, which exist only when the service runs with demo controls:
     GET  /api/demo/scenarios            -> [{id, kind, patient_id, nct_id, record, expect}]   (503 while being computed)
     POST /api/demo/events {scenario_id} -> {event_id, produced_at, offset, replaced?, record?} (409 when stale)
     GET  /api/trace/{event_id}          -> {stages, status_changes, model_questions, consequence, timings, and plain
                                             numbers: batch_id, batch_events, offset_first, step_ms, rules_*, n_*}
   Without them the panel is hidden. The trace sits right under the pipeline diagram and lights each node the
   record has passed. The question the record was chosen for is followed on its own (asked, answered,
   applied); the other questions it raised are a count that ticks up. */
"use strict";

const TryIt = (() => {
  const POLL_MS = 500, SLOW_MS = 2000, GIVE_UP_S = 120, MODEL_WAIT_S = 90, FOLLOW_S = 300;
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
    const name = String(r.label || r.display || r.type || r.kind || "").split(" or ")[0];
    const sys = r.code_system || r.system || "";
    return `<span title="${esc((r.label || r.display || "") + v)}">${r.type ? `<span class="faint">${esc(r.type)}</span> ` : ""}${esc(name + v)}</span>` +
      (r.code ? ` <span class="mono tiny faint">${esc((sys + " " + r.code).trim())}</span>` : "");
  }
  function scenRow(s) {
    return `<tr data-row="${esc(s.id)}"><td>${kindChip(s.kind || (s.expect || {}).kind)}</td>` +
      `<td class="hn">${s.patient_id ? patientLink(s.patient_id, s.nct_id ? "#" + encodeURIComponent(s.nct_id) : "") : ""}</td>` +
      `<td class="hn">${s.nct_id ? trialLink(s.nct_id) : ""}</td><td>${recordCell(s.record) || esc(s.title || "")}</td>` +
      `<td>${effectChips(s.expect, s.kind)}</td><td><button type="button" class="sm primary" data-sid="${esc(s.id)}">Send</button></td></tr>`;
  }
  const HEAD = `<colgroup><col class="c-k"><col class="c-p"><col class="c-t"><col><col class="c-e"><col class="c-b"></colgroup>` +
    `<thead><tr><th>Kind</th><th class="hn">Patient</th><th class="hn">Trial</th><th>Record</th><th>Expected</th><th></th></tr></thead>`;

  async function mount(el, opts) {
    opts = opts || {};
    if (!(await hasRoute("/api/demo/scenarios"))) { el.innerHTML = ""; el.hidden = true; return; }
    let list, wait = 1500;
    for (let tries = 0; tries < 40; tries++) {
      try { list = await optionalApi("/api/demo/scenarios"); break; } catch (e) {
        if (e.status !== 503 && e.status !== 502) { list = undefined; break; }
        // the list is still being computed: show placeholder rows and ask again
        el.innerHTML = `<section class="try"><div class="hd"><h3 style="margin:0">Send a record</h3><span class="tiny faint">preparing records</span></div>` +
          `<table class="scen-t">${HEAD}<tbody>${[0, 1, 2].map(() => `<tr><td colspan="6"><span class="sk" style="width:${60 + Math.random() * 30}%"></span></td></tr>`).join("")}</tbody></table></section>`;
        await new Promise((r) => setTimeout(r, wait));
        wait = Math.min(6000, wait * 1.5);
      }
    }
    if (list === null || list === undefined) { el.innerHTML = ""; el.hidden = true; return; }
    let sc = scenariosOf(list);
    if (opts.patientId) sc = sc.slice().sort((a, b) => (b.patient_id === opts.patientId) - (a.patient_id === opts.patientId));
    if (!sc.length) { el.innerHTML = ""; el.hidden = true; return; }
    el.innerHTML = `<div class="trace" aria-live="polite" hidden></div>` +
      `<section class="try"><div class="hd"><h3 style="margin:0">Send a record</h3><span class="tiny faint" id="scenNote">${sc.length} prepared records</span></div>` +
      `<table class="scen-t">${HEAD}<tbody>${sc.map(scenRow).join("")}</tbody></table></section>`;
    const traceEl = el.querySelector(".trace");
    el.addEventListener("click", (e) => {
      const b = e.target.closest("button[data-sid]");
      if (!b || b.disabled) return;
      const s = sc.find((x) => String(x.id) === b.dataset.sid);
      run(el, traceEl, s, opts, async () => {
        // the server's list has moved on: take the current one
        sc = sc.filter((x) => x !== s);
        try {
          const fresh = scenariosOf(await optionalApi("/api/demo/scenarios"));
          if (fresh.length) sc = fresh;
        } catch (_) { /* keep the trimmed list */ }
        const tb = el.querySelector(".scen-t tbody");
        if (tb) tb.innerHTML = sc.map(scenRow).join("");
        const note = el.querySelector("#scenNote");
        if (note) note.textContent = `${sc.length} prepared records`;
      });
    });
  }

  function setButtons(el, on, sid) {
    el.querySelectorAll("button[data-sid]").forEach((b) => { b.disabled = !on; });
    el.querySelectorAll("tr[data-row]").forEach((tr) => tr.classList.toggle("running", !on && tr.dataset.row === sid));
  }
  function light(ids) { if (window.PipeLight) window.PipeLight(ids); }

  async function run(el, traceEl, s, opts, drop) {
    const me = ++RUN;
    setButtons(el, false, s.id);
    traceEl.hidden = false;
    traceEl.innerHTML = `<div class="top-l"><span class="faint">Sending…</span></div>`;
    const anchor = document.getElementById("hPipe") || traceEl;
    const r = anchor.getBoundingClientRect();
    if (r.top < 60 || r.top > window.innerHeight * 0.5) { anchor.scrollIntoView({ block: "start", behavior: REDUCED ? "auto" : "smooth" }); window.scrollBy(0, -110); }
    let sent;
    try {
      sent = await api("/api/demo/events", { method: "POST", headers: { "Content-Type": "application/json", Accept: "application/json" },
        body: JSON.stringify({ scenario_id: s.id }) });
    } catch (e) {
      if (e.status === 409 || e.status === 404) {
        // the prepared record is out of date or no longer listed: drop it, reload the list
        const tr = el.querySelector(`tr[data-row="${CSS.escape(String(s.id))}"]`);
        if (tr) tr.remove();
        traceEl.innerHTML = `<p class="small muted">That record is out of date; the list was refreshed.</p>`;
        await drop();
      } else traceEl.innerHTML = `<p class="err">Not sent: ${esc(e.message)}</p>`;
      setButtons(el, true);
      return;
    }
    light(["producer"]);
    const t0 = tms(sent.produced_at) || Date.now();
    const started = Date.now();
    const promised = Object.assign({ kind: s.kind }, s.expect || {});
    const record = sent.replaced && sent.record ? sent.record : s.record;
    let unlit = false;
    let last = null, finished = false, released = false, fails = 0, committedAt = null, drawn = null, errLine = "";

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
      const target = promised.kind === "model_question" && cid ? qs_.find((q) => q.criterion_id === cid) || null : null;
      const isAns = (q) => q.verdict || q.answered_at;
      const isApp = (q) => q.applied_at || q.outcome === "applied";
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
        answered: qs_.filter(isAns).length, applied: qs_.filter(isApp).length,
        askedAt: target ? tms(target.asked_at) : qs_.map((q) => tms(q.asked_at)).filter(Boolean).sort((a, b) => a - b)[0] || null,
        appliedAt: target ? (isApp(target) ? tms(target.applied_at) || tms(target.answered_at) : null) : firstT(isApp),
      };
    };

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
        evaluated: F.sel !== null ? `<b>${n(F.sel)}</b>${F.total ? ` of ${n(F.total)}` : ""} rules selected` +
          (F.evals !== null ? ` · <b>${n(F.evals)}</b> evaluations` : "") + (F.evMs !== null ? ` · <b>${n1(F.evMs)}</b> ms` : "") : "",
        committed: at.committed ? `<b>${n(F.changes)}</b> change${F.changes === 1 ? "" : "s"}` : "",
        asked: F.questions ? (T ? `${esc(critName(T.criterion_id))} · ` : "") + `<b>${n(F.questions)}</b> question${F.questions === 1 ? "" : "s"}` : "",
        applied: T && T.verdict ? `<b>${esc(verdictLabel(T.verdict))}</b>${stubTag(/^stub/i.test(T.model || ""))}`
          : F.applied ? `<b>${n(F.applied)}</b> applied` : "",
      };
      const noModel = at.committed && !F.questions;
      let reached = 0;
      const lit = [];
      const html = STAGES.map(([k, label, nodes], i) => {
        const t = at[k];
        const m = k === "asked" || k === "applied";
        if (t) {
          reached = i + 1;
          nodes.forEach((x) => lit.push(x));
          return `<div class="stg done${m ? " m" : ""}"><div class="nm">${label}</div><div class="ms">+${i === 0 ? "0 ms" : ms(Math.max(0, t - t0))}</div><div class="fact">${fact[k]}</div></div>`;
        }
        if (m && noModel) return `<div class="stg skip"><div class="nm">${label}</div><div class="ms">not needed</div></div>`;
        if (k === "applied" && at.asked) return `<div class="stg${finished ? " skip" : " now"}"><div class="nm">${label}</div><div class="ms faint">${finished ? "queued" : "waiting"}</div></div>`;
        const now = i === reached && !finished;
        return `<div class="stg${now ? " now" : ""}"><div class="nm${now ? "" : " faint"}">${label}</div><div class="ms faint">${now ? "waiting" : ""}</div></div>`;
      }).join("");
      if (me === RUN && !unlit) light(lit);
      const tot = num((tr.timings || {}).produced_to_committed_ms);
      const totalMs = at.applied && T ? at.applied - t0 : at.committed ? (tot !== null ? tot : at.committed - t0) : null;
      const cons = tr.consequence || {};
      const prom = Object.assign({}, promised, cons.promised || {});
      const happened = promised.kind === "model_question" ? (T && (T.applied_at || T.outcome === "applied") ? true : null) : cons.happened;
      const flips = (tr.status_changes || []).filter((c) => stateOf(c.from_status) && stateOf(c.from_status) !== stateOf(c.to_status) && c.nct_id !== s.nct_id).slice(0, 4);
      traceEl.innerHTML =
        `<div class="top-l"><span>${kindChip(s.kind || promised.kind)} ${idCopy(sent.event_id, String(sent.event_id).slice(0, 12))} ` +
        `<span class="faint">·</span> ${s.patient_id ? patientLink(s.patient_id, "#" + encodeURIComponent(s.nct_id || "")) : ""} ` +
        `<span class="faint">·</span> ${s.nct_id ? trialLink(s.nct_id) : ""} <span class="faint">·</span> <span class="small">${recordCell(record)}</span>` +
        `${sent.replaced ? ` <span class="faint tiny">(equivalent record)</span>` : ""}</span>` +
        `<span class="total">${totalMs !== null ? `<b>${ms(totalMs)}</b> <span class="faint">${at.applied && T ? "to answer" : "to commit"}</span>`
          : `<span class="elapsed">+${((Date.now() - started) / 1000).toFixed(1)} s</span>`}</span></div>` +
        `<div class="stages">${html}</div>` +
        (at.committed ? `<div class="outcome"><span class="faint">Expected</span>${effectChips(prom, promised.kind)}` +
          (happened === true ? `<span class="ok">✓ happened</span>` : happened === false ? `<span class="no">not seen</span>` : `<span class="faint">${T ? "waiting for the answer" : "checking"}</span>`) +
          (T && T.change ? ` <span class="faint">result</span> ${changeChips(T.change)}` : "") +
          (s.patient_id && s.nct_id ? `<a class="small" href="/patient?id=${encodeURIComponent(s.patient_id)}#${encodeURIComponent(s.nct_id)}">Open match</a>` : "") +
          (F.questions ? `<span class="small" style="margin-left:auto">${chip("model", `${n(F.answered)} of ${n(F.questions)} answered`)}</span>` : "") +
          `</div>` +
          (flips.length ? `<div class="tiny faint mt">Also changed: ${flips.map((c) => `${esc(c.nct_id)} → ${stateOf(c.to_status) === "candidate" ? "candidate" : "ruled out"}`).join(" · ")}</div>` : "") : "") +
        (errLine ? `<p class="err">${esc(errLine)}</p>` : "");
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
        // the controls come back as soon as the record is committed; answers keep arriving after that
        if (committed) release();
        const wantAnswer = promised.kind === "model_question";
        const waitedModel = committedAt && (Date.now() - committedAt) / 1000 > MODEL_WAIT_S;
        const age = (Date.now() - started) / 1000;
        if (!finished && ((committed && (!wantAnswer || (F && F.appliedAt) || waitedModel)) || age > GIVE_UP_S || fails >= 10)) {
          finished = true;
          release();
          setTimeout(() => { unlit = true; if (me === RUN) light([]); }, 6000);
          if (opts.onDone) opts.onDone(last, s);
        }
        const sig = JSON.stringify(last) + errLine + finished;
        if (sig !== drawn) { drawn = sig; draw(); }
        // after the promised effect, follow the count of answers for a few minutes at a slower pace
        if (finished && (age > FOLLOW_S || fails >= 10 || (F && F.questions && F.answered >= F.questions) || (F && !F.questions && committed))) again = false;
      } catch (e) {
        errLine = "Trace could not be shown: " + e.message;
        finished = true;
        release();
        try { draw(); } catch (e2) { traceEl.insertAdjacentHTML("beforeend", `<p class="err">${esc(errLine)}</p>`); }
        again = false;
      }
      if (again) setTimeout(poll, finished ? SLOW_MS : POLL_MS);
    };
    const ticker = setInterval(() => {
      if (finished || me !== RUN) { clearInterval(ticker); return; }
      const e = traceEl.querySelector(".elapsed");
      if (e) e.textContent = "+" + ((Date.now() - started) / 1000).toFixed(1) + " s";
    }, 100);
    try { draw(); } catch (e) { /* first frame without a trace */ }
    poll();
  }

  return { mount };
})();
