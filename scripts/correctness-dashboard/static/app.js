// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// View-only dashboard. Data arrives over Server-Sent Events (/api/stream),
// falling back to polling; nothing here can start or change a run.
"use strict";

const state = {
  overview: null,
  run: null,          // detail of the run in the URL
  runId: undefined,  // undefined until the first route() connects
  selected: null,     // selected TLA check id
  panel: null,        // "cex" | "log" | null
  cex: null,          // {id, data} or {id, error}
  logText: null,
  filter: "all",
  outputOpen: false,  // "Command and terminal output" expanded
  es: null,
  pollTimer: null,
};

const $ = (sel, root = document) => root.querySelector(sel);
const main = $("#main");

// --- formatting -----------------------------------------------------------------
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const nf = new Intl.NumberFormat();
const num = (n) => (n === null || n === undefined ? "–" : nf.format(n));
function compact(n) {
  if (n === null || n === undefined) return "–";
  if (n >= 1e9) return (n / 1e9).toFixed(1) + "B";
  if (n >= 1e6) return (n / 1e6).toFixed(1) + "M";
  if (n >= 1e4) return (n / 1e3).toFixed(0) + "k";
  return nf.format(n);
}
function dur(sec) {
  if (sec === null || sec === undefined || isNaN(sec)) return "–";
  sec = Math.max(0, sec);
  if (sec < 10) return sec.toFixed(1) + "s";
  if (sec < 60) return Math.round(sec) + "s";
  const m = Math.floor(sec / 60), s = Math.round(sec % 60);
  if (m < 60) return `${m}m ${String(s).padStart(2, "0")}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${String(m % 60).padStart(2, "0")}m`;
}
function when(t) {
  if (!t) return "–";
  const d = new Date(t * 1000);
  const today = new Date();
  const time = d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  return d.toDateString() === today.toDateString() ? time : `${d.toLocaleDateString([], { month: "short", day: "numeric" })} ${time}`;
}
// Elapsed times tick client-side; the server only pushes when data changes.
// Run-store values reach innerHTML only as numbers (num, dur, finite) or through esc().
const finite = (v) => (typeof v === "number" && isFinite(v) ? v : null);
const since = (start, end) => {
  start = finite(start); end = finite(end);
  if (start === null) return "–";
  return `<span class="tick" data-start="${start}" data-end="${end ?? ""}">${dur((end || Date.now() / 1000) - start)}</span>`;
};

const STATUS_WORD = {
  pending: "pending", running: "running", pass: "pass", caught: "caught (expected violation)",
  unexpected: "UNEXPECTED", skipped: "not run", passed: "passed", failed: "failed", cancelled: "cancelled",
  abandoned: "abandoned (runner gone)", error: "error", unknown: "unknown",
};
const GLYPH = { passed: "pass", failed: "unexpected", error: "unexpected", abandoned: "unexpected", cancelled: "skipped" };
const glyph = (s, cls = "glyph") => `<svg class="${cls}${s === "running" ? " spin" : ""}" aria-hidden="true"><use href="#g-${esc(GLYPH[s] || s)}"/></svg>`;
const pill = (s) => `<span class="pill s-${esc(s)}">${glyph(s)}${esc(STATUS_WORD[s] || s)}</span>`;

// --- data flow ----------------------------------------------------------------------
function setConn(kind, text) {
  const el = $("#conn");
  el.className = "conn " + kind;
  $(".txt", el).textContent = text;
}

function connect() {
  if (state.es) state.es.close();
  clearInterval(state.pollTimer);
  const url = "/api/stream" + (state.runId ? "?run=" + encodeURIComponent(state.runId) : "");
  // ?poll forces plain polling (old browsers, proxies that buffer event streams).
  if (!("EventSource" in window) || new URLSearchParams(location.search).has("poll")) return startPolling();
  const es = new EventSource(url);
  state.es = es;
  es.addEventListener("overview", (e) => { state.overview = JSON.parse(e.data); render(); });
  es.addEventListener("run", (e) => { state.run = JSON.parse(e.data); render(); });
  es.onopen = () => setConn("live", "live");
  es.onerror = () => setConn("down", "reconnecting");
}

function startPolling() {
  let last = "";
  const tick = async () => {
    const id = state.runId;
    try {
      const ov = await (await fetch("/api/runs")).text();
      const run = id ? await (await fetch("/api/runs/" + encodeURIComponent(id))).text() : "";
      setConn("live", "polling");
      if (id !== state.runId || ov + run === last) return;  // navigated away, or nothing new
      last = ov + run;
      state.overview = JSON.parse(ov);
      state.run = id ? JSON.parse(run) : null;
      render();
    } catch (err) { setConn("down", "offline"); }
  };
  tick();
  state.pollTimer = setInterval(tick, 3000);
}

function route() {
  const m = location.hash.match(/^#run=([^&]+)(?:&check=([^&]+))?/);
  const runId = m ? decodeURIComponent(m[1]) : null;
  const check = m && m[2] ? decodeURIComponent(m[2]) : null;
  if (runId !== state.runId) {
    state.runId = runId;
    state.run = null;
    selectCheck(check);
    connect();
    window.scrollTo(0, 0);
  } else if (check !== state.selected) {
    selectCheck(check);
  }
  render();
}

function selectCheck(check) {
  state.selected = check;
  state.panel = check ? "auto" : null;
  state.cex = null;
  state.logText = null;
}

// Re-rendering must not steal keyboard focus: remember the focused element's key.
function render() {
  const active = document.activeElement;
  const focusKey = active && active.dataset ? active.dataset.key : null;
  // Keep expanded <details> (full states in a counterexample) open across updates.
  const open = new Set([...main.querySelectorAll("details[data-key]")].filter((d) => d.open).map((d) => d.dataset.key));
  const html = state.runId ? renderRun() : renderOverview();
  main.innerHTML = html;
  open.forEach((k) => { const d = main.querySelector(`details[data-key="${CSS.escape(k)}"]`); if (d) d.open = true; });
  if (focusKey) {
    const again = main.querySelector(`[data-key="${CSS.escape(focusKey)}"]`);
    if (again) again.focus({ preventScroll: true });
  }
  afterRender();
}

// --- overview --------------------------------------------------------------------------
function progressBar(run) {
  const p = run.progress || {};
  const total = p.total || 0;
  if (!total) return `<div class="bar" aria-hidden="true"></div>`;
  const c = run.counts || {};
  let segs;
  if (run.kind === "tla") {
    segs = ["pass", "caught", "unexpected", "running"].map((k) => [k, c[k] || 0]);
  } else {
    const bad = (c.completed_finding || 0) + (c.replay_diverged || 0) + (c.harness_error || 0);
    segs = [["done", (p.done || 0) - bad], ["unexpected", bad], ["running", (c.recording || 0) + (c.replaying || 0)]];
  }
  return `<div class="bar" role="img" aria-label="${num(p.done)} of ${num(total)} done">${segs
    .filter(([, n]) => n > 0)
    .map(([k, n]) => `<span class="b-${k}" style="width:${(100 * n) / total}%"></span>`).join("")}</div>`;
}

function runCard(r) {
  const p = r.progress || {};
  const c = r.counts || {};
  let facts;
  if (r.kind === "tla") {
    facts = [`${num(p.done)} / ${num(p.total)} checks`, c.unexpected ? `<span class="s-unexpected">${num(c.unexpected)} unexpected</span>` : null,
      c.running ? `${num(c.running)} running` : null, r.status === "running" && r.stage ? `stage: ${esc(r.stage)}` : null];
  } else {
    const prm = r.params || {};
    facts = [`${num(p.done)} / ${num(p.total)} histories`, r.findings ? `<span class="s-unexpected">${num(r.findings)} findings</span>` : "0 findings",
      prm.workers ? `${num(prm.workers)} workers` : null];
  }
  return `<a class="runcard" href="#run=${encodeURIComponent(r.id)}" data-key="card-${esc(r.id)}">
    <div class="row1"><span class="title">${esc(r.title || r.id)}</span>${pill(r.status)}${r.sample ? `<span class="pill s-pending">sample data</span>` : ""}</div>
    <div class="id">${esc(r.id)}</div>
    ${progressBar(r)}
    <div class="row2"><span>started ${when(r.started)}</span><span>elapsed ${since(r.started, r.finished)}</span>${facts.filter(Boolean).map((f) => `<span>${f}</span>`).join("")}</div>
  </a>`;
}

function renderOverview() {
  $("#where").textContent = "";
  const ov = state.overview;
  if (!ov) return `<p class="muted">Loading…</p>`;
  const tla = ov.runs.filter((r) => r.kind === "tla");
  const sim = ov.runs.filter((r) => r.kind === "sim");
  const active = ov.runs.filter((r) => r.status === "running").length;
  const empty = (cmd) => `<div class="empty">No runs yet. Start one in a terminal on ${esc(ov.host)}:<code>${esc(cmd)}</code></div>`;
  return `<h1>Runs</h1>
    <p class="sub">${active ? `${active} running` : "Nothing running"} · ${ov.runs.length} recorded on ${esc(ov.host)}</p>
    <div class="cols">
      <section aria-labelledby="h-tla"><h2 id="h-tla">TLA+ model checking</h2>
        <div class="runlist">${tla.length ? tla.map(runCard).join("") : empty("cd zig && make correctness-run-tla TIER=fast")}</div></section>
      <section aria-labelledby="h-sim"><h2 id="h-sim">Simulation (VOPR)</h2>
        <div class="runlist">${sim.length ? sim.map(runCard).join("") : empty("cd zig && make correctness-run-sim SCENARIO=metadata SEEDS=200")}</div></section>
    </div>`;
}

// --- run page -----------------------------------------------------------------------------
function renderRun() {
  const r = state.run;
  if (!r) return `<a class="back" href="#/">All runs</a><p class="muted">Loading ${esc(state.runId)}…</p>`;
  if (r.error) return `<a class="back" href="#/">All runs</a><p>${esc(r.error)}</p>`;
  $("#where").textContent = r.title || r.id;
  const git = r.git || {};
  const bin = r.binary || null;
  const head = `<a class="back" href="#/" data-key="back">All runs</a>
    <div class="row1"><h1>${esc(r.title)} ${pill(r.status)}</h1></div>
    <p class="sub mono">${esc(r.id)} · <span title="git state of the checkout when the run started; it identifies the source tree, not the executable">checkout ${esc(git.branch || "")}@${esc(git.rev || "")}${git.dirty ? " (dirty)" : ""}</span>${bin && finite(bin.built) ? ` · vopr binary built ${when(bin.built)}` : ""} · started ${when(r.started)} · elapsed ${since(r.started, r.finished)}${Number.isInteger(r.exit_code) ? ` · exit ${num(r.exit_code)}` : ""}</p>
    ${bin && bin.older_than_commit ? `<p class="notice">The vopr binary is older than the checked-out commit (it was not rebuilt, e.g. <code>NO_BUILD=1</code>), so it may not contain that commit. These results are evidence for whatever source the binary was built from, not necessarily for <code>${esc(git.rev || "")}</code>.</p>` : ""}
    ${r.status === "failed" && (r.verdict_reasons || []).length ? `<p class="notice">Failed because: ${r.verdict_reasons.map(esc).join("; ")}</p>` : ""}
    ${r.sample ? `<p class="notice">Sample data: this run directory was recorded or assembled for demonstration, not produced by a live run.</p>` : ""}
    ${r.status === "abandoned" ? `<p class="notice">The runner process is gone but never recorded an end state (killed, or the machine restarted). Results below are whatever it wrote before that.</p>` : ""}`;
  const body = r.kind === "tla" ? renderTla(r) : renderSim(r);
  return head + body + `<details class="panel" style="margin-top:18px"><summary>Command and terminal output</summary>
    <p class="mono">${esc((r.command || []).join(" "))}</p><pre class="log" id="outlog">loading…</pre></details>`;
}

// TLA ----------------------------------------------------------------------------------------
const FILTERS = [["all", "All"], ["problems", "Unexpected"], ["running", "Running"], ["mutants", "Mutants"], ["positive", "Positive"]];

function shortLabel(c) {
  if (c.kind === "mutant") return c.section || c.id;
  return c.section === "positive" ? "model" : c.section || c.id;
}

function chip(c) {
  const sel = state.selected === c.id;
  const word = STATUS_WORD[c.status] || c.status;
  const extra = c.status === "unexpected" && c.reason ? `: ${c.reason}` : "";
  return `<button class="chip s-${esc(c.status)} kind-${esc(c.kind)}" data-check="${esc(c.id)}" data-key="chip-${esc(c.id)}"
    aria-expanded="${sel}" title="${esc(c.id)}: ${esc(word)}${esc(extra)}" aria-label="${esc(c.id)}: ${esc(word)}${esc(extra)}">${glyph(c.status)}<span class="lbl">${esc(shortLabel(c))}</span></button>`;
}

function keep(c) {
  switch (state.filter) {
    case "problems": return c.status === "unexpected";
    case "running": return c.status === "running";
    case "mutants": return c.kind === "mutant";
    case "positive": return c.kind !== "mutant";
    default: return true;
  }
}

function tile(k, v, opts = {}) {
  return `<div class="tile${opts.alert ? " alert" : ""}"><div class="k">${opts.glyph ? glyph(opts.glyph) : ""}${k}</div><div class="v">${v}</div></div>`;
}

function renderTla(r) {
  const d = r.tla;
  const c = d.counts, t = d.totals;
  const tiles = [
    tile("Checks done", `${num(t.done)} <small>/ ${num(t.planned)}</small>`),
    tile(`<span class="s-pass">Pass</span>`, num(c.pass || 0), { glyph: "pass" }),
    tile(`<span class="s-caught">Mutants caught</span>`, num(c.caught || 0), { glyph: "caught" }),
    tile(`<span class="s-unexpected">Unexpected</span>`, num(c.unexpected || 0), { glyph: "unexpected", alert: c.unexpected > 0 }),
    tile(`<span class="s-running">Running</span>`, num(c.running || 0), { glyph: "running" }),
    tile("Pending", num((c.pending || 0) + (c.skipped || 0))),
    tile("Distinct states", compact(t.distinct_states)),
    tile("TLC time (sum)", dur(t.check_seconds)),
  ].join("");
  let out = `${progressBar(r)}<div class="tiles">${tiles}</div>`;
  if (r.status === "running" && d.stage) out += `<p class="muted">Stage: <strong>${esc(d.stage)}</strong>${d.stage === "audit" || d.stage === "smoke" ? " (static audit and SANY parse run before any model checking)" : ""}</p>`;

  if (d.unexpected.length) {
    out += `<h2 class="s-unexpected">Unexpected results</h2><div class="panel"><table class="t"><tbody>${d.unexpected.map((u) =>
      `<tr><td>${glyph("unexpected")}</td><td><button class="btn" data-check="${esc(u.id)}" data-key="u-${esc(u.id)}">${esc(u.id)}</button></td><td>${esc(u.reason || "")}</td></tr>`).join("")}</tbody></table></div>`;
  }
  if (d.running.length) {
    out += `<h2>Running now</h2><div class="panel running-list">${d.running.map((x) => {
      const p = x.progress || {};
      const prog = p.distinct !== undefined
        ? `${compact(p.distinct)} distinct · queue ${compact(p.queue)} · depth ${num(p.depth)}${p.per_min ? ` · ${compact(Math.round(p.per_min / 60))} states/s` : ""}<span class="faint"> (TLC progress at ${esc((p.at || "").slice(11))})</span>`
        : `<span class="faint">${esc(p.phase || "no TLC progress line yet (TLC reports about once a minute)")}</span>`;
      return `<div class="running-item">${glyph("running")}<button class="btn mono" data-check="${esc(x.id)}" data-key="r-${esc(x.id)}">${esc(x.id)}</button><span>${since(x.started)}</span><span class="muted">${prog}</span></div>`;
    }).join("")}</div>`;
  }

  out += `<h2>Models and checks</h2>
    <div class="legend" aria-label="legend">${["pending", "running", "pass", "caught", "unexpected"].map((s) => `<span class="s-${s}">${glyph(s)}<span class="muted">${STATUS_WORD[s]}</span></span>`).join("")}
      <span class="muted">Bold chip = positive (model must pass); Bad* chips = mutants (must fail on their named property).</span></div>
    <div class="filters" role="group" aria-label="filter checks">${FILTERS.map(([k, l]) => `<button data-filter="${k}" data-key="f-${k}" aria-pressed="${state.filter === k}">${l}</button>`).join("")}</div>
    <div class="panel grid">`;
  let shown = 0;
  for (const row of d.grid) {
    const cs = row.checks.filter(keep);
    if (!cs.length) continue;
    shown++;
    const rc = {};
    row.checks.forEach((x) => (rc[x.status] = (rc[x.status] || 0) + 1));
    const done = (rc.pass || 0) + (rc.caught || 0) + (rc.unexpected || 0);
    const summary = `${done}/${row.checks.length} done${rc.unexpected ? `, <span class="s-unexpected">${rc.unexpected} unexpected</span>` : ""}`;
    out += `<div class="mrow"><div class="mname">${esc(row.model)}<span class="mcount">${summary}</span></div><div class="chips">${cs.map(chip).join("")}</div></div>`;
    if (state.selected && row.checks.some((x) => x.id === state.selected)) {
      out += renderCheckDetail(row.checks.find((x) => x.id === state.selected));
    }
  }
  if (!shown) out += `<p class="muted">No checks match this filter.</p>`;
  out += `</div>`;

  if (d.slowest.length) {
    const max = d.slowest[0].wall_seconds || 1;
    out += `<h2>Slowest checks</h2><div class="panel hbars">${d.slowest.map((s) =>
      `<span class="name" title="${esc(s.id)}">${esc(s.id)}</span><span class="track"><span class="fill" style="width:${(100 * s.wall_seconds) / max}%;display:block"></span></span><span class="num">${dur(s.wall_seconds)} · ${compact(s.distinct_states)} states</span>`).join("")}</div>`;
  }
  return out;
}

function renderCheckDetail(c) {
  if (!c) return "";
  if (state.panel === "auto") {
    // Opening a violation goes straight to its counterexample.
    state.panel = c.has_counterexample ? "cex" : null;
    if (state.panel) setTimeout(loadPanel, 0);
  }
  const rows = [
    ["Check", `<code>${esc(c.id)}</code>`],
    ["Status", `${pill(c.status)} ${c.reason ? esc(c.reason) : ""}`],
    ["Kind / tier", `${esc(c.kind)} / ${esc(c.tier)}`],
    c.kind === "mutant" ? ["Expected property", c.expected_property ? `<code>${esc(c.expected_property)}</code>` : "any named property (none pinned)"] : null,
    ["Distinct states", num(c.distinct_states)],
    ["States generated", num(c.states_generated)],
    ["Depth", num(c.depth)],
    ["Wall time", c.wall_seconds !== null && c.wall_seconds !== undefined ? dur(c.wall_seconds) : c.status === "running" ? since(c.started) : "–"],
    c.workers ? ["Workers", esc(c.workers)] : null,
  ].filter(Boolean);
  let html = `<div class="panel detail" id="detail" aria-live="polite"><dl class="kv">${rows.map(([k, v]) => `<dt>${k}</dt><dd>${v}</dd>`).join("")}</dl><div class="btns">
    ${c.has_counterexample ? `<button class="btn" data-panel="cex" data-key="p-cex">${state.panel === "cex" ? "Hide" : "Show"} counterexample</button>` : ""}
    ${c.has_log ? `<button class="btn" data-panel="log" data-key="p-log">${state.panel === "log" ? "Hide" : "Show"} TLC log tail</button>` : ""}
    <button class="btn" data-close="1" data-key="p-close">Close</button></div>`;
  if (state.panel === "log") html += `<pre class="log">${esc(state.logText ?? "loading…")}</pre>`;
  if (state.panel === "cex") html += renderCex();
  return html + `</div>`;
}

function renderCex() {
  const cx = state.cex;
  if (!cx || cx.id !== state.selected || cx.runId !== state.runId) return `<p class="muted">Loading counterexample…</p>`;
  if (cx.error) return `<p class="s-unexpected">${esc(cx.error)}</p>`;
  const d = cx.data;
  const steps = d.steps || [];
  const lastIdx = steps.length - 1;
  const items = steps.map((s, i) => {
    if (s.gap) return `<li class="step"><span class="n">…</span><span class="muted">${esc(s.action)}</span></li>`;
    if (s.stuttering) return `<li class="step"><span class="n">↺</span><span class="act">Stuttering</span> <span class="muted">${s.stutters_at ? `state ${num(s.stutters_at)} repeats` : "the last state repeats"} forever: no further step is taken</span></li>`;
    if (s.back_to) return `<li class="step"><span class="n">↺</span><span class="act">${esc(s.action)}</span> <span class="muted">loops back to state ${num(s.back_to)} (lasso: the behavior repeats forever)</span></li>`;
    const changes = s.initial ? "" : s.changed.length ? `<div class="changes">${s.changed.map((ch) => changeRows(ch)).join("")}</div>` : `<div class="muted">no variable changed (stuttering step)</div>`;
    const full = `<details class="full" data-key="full-${esc(state.selected)}-${i}"><summary>${s.initial ? "initial state" : "full state"} (${Object.keys(s.state).length} variables)</summary><div class="changes">${Object.entries(s.state).map(([k, v]) => `<span class="var">${esc(k)}</span><span class="val">${esc(v)}</span>`).join("")}</div></details>`;
    return `<li class="step${i === lastIdx ? " last" : ""}"><span class="n">${s.n === null || s.n === undefined ? "" : num(s.n)}</span><span class="act">${esc(s.action)}</span>${s.location ? `<span class="loc">${esc(s.location)}</span>` : ""}${changes}${full}</li>`;
  }).join("");
  const verdict = d.kind === "mutant"
    ? (d.violated === d.expected_property || !d.expected_property ? `Mutant caught: violated <code>${esc(d.violated)}</code>` : `Violated <code>${esc(d.violated)}</code>, expected <code>${esc(d.expected_property)}</code>`)
    : `Violated <code>${esc(d.violated)}</code>`;
  const loop = steps.find((s) => s.back_to);
  const stutter = steps.find((s) => s.stuttering);
  let how = "the last state violates the property";
  if (loop) {
    how = `the behavior loops back to state ${num(loop.back_to)} forever without satisfying the property (a lasso)`;
  } else if (stutter) {
    how = `the behavior stops changing after state ${stutter.stutters_at ? num(stutter.stutters_at) : "the last state"} and stutters there forever; that infinite behavior violates the property (no single state is a violation)`;
  }
  return `<div class="cex"><div class="cex-head"><strong>${verdict}</strong><span class="muted">${steps.filter((s) => s.n).length} states · changed variables shown per step; ${how}</span></div>
    ${d.errors && d.errors.length ? `<p class="muted mono">${d.errors.map(esc).join("<br>")}</p>` : ""}<ol class="steps">${items}</ol></div>`;
}

function changeRows(ch) {
  if (ch.paths && ch.paths.length) {
    return ch.paths.map((p) => `<span class="var">${esc(ch.var)}${p.path ? (p.path.startsWith("[") ? "" : ".") + esc(p.path) : ""}</span><span class="val"><del>${esc(p.before ?? "(absent)")}</del><span class="arrow">→</span><ins>${esc(p.after ?? "(absent)")}</ins></span>`).join("");
  }
  return `<span class="var">${esc(ch.var)}</span><span class="val"><del>${esc(ch.before ?? "")}</del><span class="arrow">→</span><ins>${esc(ch.after)}</ins></span>`;
}

// Sim -------------------------------------------------------------------------------------
function renderSim(r) {
  const d = r.sim;
  const prm = r.params || {};
  const c = d.counts;
  const findings = (c.completed_finding || 0) + (c.replay_diverged || 0) + (c.harness_error || 0) + d.errors.length;
  const camp = (d.summary && d.summary.campaign) || null;
  const tiles = [
    tile("Histories", `${num(d.done)} <small>/ ${num(d.total)}</small>`),
    tile(`<span class="s-pass">Clean</span>`, num((c.completed_clean || 0) + (c.completed_duplicate || 0)), { glyph: "pass" }),
    tile(`<span class="s-unexpected">Findings</span>`, num(findings), { glyph: "unexpected", alert: findings > 0 }),
    tile(`<span class="s-running">In flight</span>`, num((c.recording || 0) + (c.replaying || 0)), { glyph: "running" }),
    tile("Throughput", `${d.recent_per_min.toFixed(d.recent_per_min < 10 ? 1 : 0)} <small>histories/min</small>`),
    tile("Retained (novel)", num(d.retained_known)),
    tile("Transitions", camp ? compact(camp.transitions) : `${compact(d.transitions_known)} <small>in retained</small>`),
    tile("Faults injected", d.faults_uncounted
      ? `${compact(d.faults_known)} <small>in ${num(d.retained_known - d.faults_uncounted)} of ${num(d.retained_known)} retained; ${num(d.faults_uncounted)} too large to count</small>`
      : `${compact(d.faults_known)} <small>in retained</small>`),
  ].join("");
  let out = `${progressBar(r)}<div class="tiles">${tiles}</div>
    <p class="muted">Scenario <strong>${esc(prm.scenario)}</strong> · base seed <code>${esc(prm.seed)}</code> · ${esc(prm.workers)} workers · policy ${esc(prm.policy)} · transition budget ${prm.transitions ? num(prm.transitions) : "scenario default"}${prm.diagnostics ? "" : " · diagnostics deferred"} · ${num(c.completed_duplicate || 0)} histories added no new coverage (deduplicated)</p>`;

  if (r.status !== "running" && d.total && d.done < d.total) {
    out += `<p class="notice">The campaign ended after ${num(d.done)} of ${num(d.total)} histories.${(c.harness_error || 0) ? ` A harness error stops the worker that hit it; ${num(c.harness_error)} of ${num(prm.workers)} workers stopped this way.` : ""}${(c.interrupted || 0) ? ` ${num(c.interrupted)} histories were still recording or replaying when it stopped and never finished.` : ""}</p>`;
  }
  if (d.failures.length || d.errors.length) {
    out += `<h2 class="s-unexpected">Findings</h2><div class="panel scroll"><table class="t"><thead><tr><th>History</th><th>Seed</th><th>What failed</th><th>Replay</th></tr></thead><tbody>${d.failures.map((f) =>
      `<tr><td class="num">${num(f.history)}</td><td><code>0x${esc(f.seed)}</code></td><td>${f.phase === "replay_diverged" ? "<strong>exact replay diverged</strong>" : ""}${f.phase === "harness_error" ? `<strong>harness error</strong><div class="mono">${esc(f.error)}</div>` : ""}${(f.failures || []).map((x) => `<div>${esc(x.class)} ${x.property ? `<code>${esc(x.property)}</code>` : ""} <span class="muted">${esc(x.identity || "")}</span> <span class="faint mono">fp ${esc(x.fingerprint)}</span></div>`).join("") || (f.transitions !== null && f.transitions !== undefined ? `<span class="muted">${num(f.transitions)} transitions</span>` : "")}</td>
       <td>${f.replay.map((cmd, i) => `<div class="cmd"><code>${esc(cmd)}</code><button class="btn" data-copy="${esc(cmd)}" data-key="copy-${esc(f.history)}-${i}">Copy</button></div>`).join("") || (f.phase === "harness_error"
         ? `<span class="muted">No trace was written. A campaign history can be a mutation of earlier corpus entries, so its seed alone may not reproduce it; rerun the same campaign (command below) to reproduce.</span>`
         : `<span class="muted">trace not retained</span>`)}</td></tr>`).join("")}
      ${d.errors.map((e) => `<tr><td colspan="4" class="mono">${esc(e.line)}</td></tr>`).join("")}</tbody></table></div>`;
  }

  const fk = d.fault_kinds || [];
  const fmax = fk.length ? fk[0][1] : 1;
  out += `<div class="two"><section><h2>Throughput</h2><div class="panel">${throughputChart(d.throughput, r)}</div></section>
    <section><h2>Faults injected, by kind</h2><div class="panel">${fk.length ? `<div class="hbars">${fk.map(([k, n]) =>
      `<span class="name" title="${esc(k)}">${esc(k)}</span><span class="track"><span class="fill" style="width:${(100 * n) / fmax}%;display:block"></span></span><span class="num">${num(n)}</span>`).join("")}</div>
      <p class="faint">Counted from ${d.faults_uncounted ? `${num(d.retained_known - d.faults_uncounted)} of ` : ""}the ${num(d.retained_known)} retained histories (new coverage or a finding); the campaign deletes the others before they can be read.${d.faults_uncounted ? ` ${num(d.faults_uncounted)} retained traces were too large to scan for faults and are not included.` : ""}</p>`
      : d.faults_uncounted ? `<p class="muted">${num(d.faults_uncounted)} retained traces were too large to scan for faults; none counted.</p>` : `<p class="muted">No retained histories yet.</p>`}</div></section></div>`;

  if (r.status === "running" && d.in_flight.length) {
    out += `<h2>In flight</h2><div class="panel running-list">${d.in_flight.map((h) =>
      `<div class="running-item">${glyph("running")}<span class="mono">history ${num(h.history)}</span><code>0x${esc(h.seed)}</code><span class="muted">${esc(h.phase)}</span><span>${since(h.started || h.t)}</span></div>`).join("")}</div>`;
  }
  if (d.summary && (d.summary.properties || []).length) {
    out += `<h2>Properties</h2><div class="panel scroll"><table class="t"><thead><tr><th>Property</th><th>Status</th><th class="num">Evaluations</th><th>Ever true / false</th></tr></thead><tbody>${d.summary.properties.map((p) =>
      `<tr><td><code>${esc(p.name)}</code></td><td>${p.status === "fail" ? pill("unexpected") : p.status === "pass" ? pill("pass") : `<span class="muted">${esc(p.status)}</span>`}</td><td class="num">${num(p.evaluations)}</td><td>${esc(p.true)} / ${esc(p.false)}</td></tr>`).join("")}</tbody></table></div>`;
  }
  if (camp) {
    const keys = ["histories", "clean", "failed", "divergent", "harness_errors", "exact_replays", "retained", "states", "transition_kinds", "faults_reached", "workloads_reached", "spliced", "transitions"];
    out += `<h2>Campaign summary</h2><div class="panel"><dl class="kv">${keys.filter((k) => k in camp).map((k) => `<dt>${esc(k.replace(/_/g, " "))}</dt><dd>${num(camp[k])}</dd>`).join("")}</dl>
      <p class="muted">Artifacts: <code>${esc(camp.artifacts || "")}</code> (includes the campaign's own results.html)</p></div>`;
  }
  return out;
}

function throughputChart(tp, r) {
  const counts = tp.counts || [];
  if (!counts.length || counts.every((n) => n === 0)) return `<p class="muted">No completed histories yet.</p>`;
  const W = 720, H = 180, L = 40, B = 24, T = 10, R = 8;
  const perMin = counts.map((n) => (n * 60) / tp.bucket_seconds);
  const max = Math.max(...perMin, 1);
  const nice = niceMax(max);
  const bw = (W - L - R) / counts.length;
  const y = (v) => T + (H - T - B) * (1 - v / nice);
  const ticks = [0, nice / 2, nice];
  let svg = `<svg class="chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="Completed histories per minute over the run; peak ${max.toFixed(1)} per minute">`;
  svg += ticks.map((v) => `<line class="axis" x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}"/><text x="${L - 6}" y="${y(v) + 4}" text-anchor="end">${v >= 10 ? Math.round(v) : v.toFixed(1)}</text>`).join("");
  perMin.forEach((v, i) => {
    const x = L + i * bw;
    const h = H - B - y(v);
    const t0 = i * tp.bucket_seconds;
    const label = `${dur(t0)}–${dur(t0 + tp.bucket_seconds)}: ${counts[i]} histories (${v.toFixed(1)}/min)`;
    svg += `<g class="c"><rect class="hit" x="${x}" y="${T}" width="${bw}" height="${H - T - B}" data-tip="${esc(label)}"/>`;
    if (v > 0) svg += `<rect class="col" x="${x + Math.min(1, bw * 0.1)}" y="${y(v)}" width="${Math.max(1, bw - 2)}" height="${Math.max(1, h)}" rx="${Math.min(3, bw / 4)}" pointer-events="none"/>`;
    svg += `</g>`;
  });
  const span = counts.length * tp.bucket_seconds;
  svg += `<text x="${L}" y="${H - 6}">0</text><text x="${W - R}" y="${H - 6}" text-anchor="end">${dur(span)}</text>`;
  svg += `</svg><p class="faint">Histories completed per minute, in ${dur(tp.bucket_seconds)} buckets since the run started. Hover a column for exact counts.</p>`;
  return svg;
}

function niceMax(v) {
  const p = Math.pow(10, Math.floor(Math.log10(v)));
  for (const m of [1, 2, 2.5, 5, 10]) if (m * p >= v) return m * p;
  return 10 * p;
}

// --- interactions -----------------------------------------------------------------------
async function loadPanel() {
  if (!state.selected || !state.panel) return;
  const id = state.selected, runId = state.runId, panel = state.panel;
  // A response is used only if the same run, check, and panel are still showing;
  // a slow response for a check the user has left is dropped.
  const current = () => state.runId === runId && state.selected === id && state.panel === panel;
  const base = `/api/runs/${encodeURIComponent(runId)}/check/${encodeURIComponent(id)}`;
  try {
    if (panel === "cex" && (!state.cex || state.cex.id !== id || state.cex.runId !== runId)) {
      const res = await fetch(base + "/counterexample");
      const cex = res.ok ? { id, runId, data: await res.json() } : { id, runId, error: `could not load counterexample (${res.status})` };
      if (!current()) return;
      state.cex = cex;
      render();
    } else if (panel === "log" && state.logText === null) {
      const res = await fetch(base + "/log");
      const text = await res.text();
      if (!current()) return;
      state.logText = text;
      render();
    }
  } catch (err) {
    if (!current()) return;
    if (panel === "cex") state.cex = { id, runId, error: String(err) };
    else state.logText = String(err);
    render();
  }
}

function afterRender() {
  document.querySelectorAll(".tick").forEach(tickOne);
  const out = $("#outlog");
  if (out) {
    const det = out.closest("details");
    det.open = state.outputOpen;
    if (det.open) fetchOutput(out);
    det.addEventListener("toggle", () => { state.outputOpen = det.open; if (det.open) fetchOutput(out); });
  }
}

async function fetchOutput(el) {
  try {
    const res = await fetch(`/api/runs/${encodeURIComponent(state.runId)}/output`);
    el.textContent = await res.text();
    el.scrollTop = el.scrollHeight;
  } catch (err) { el.textContent = String(err); }
}

function tickOne(el) {
  const s = parseFloat(el.dataset.start);
  if (!s) return;
  const e = parseFloat(el.dataset.end) || Date.now() / 1000;
  el.textContent = dur(e - s);
}

main.addEventListener("click", (ev) => {
  const t = ev.target.closest("button, a");
  if (!t) return;
  if (t.dataset.check) {
    const id = t.dataset.check;
    const next = state.selected === id && t.classList.contains("chip") ? null : id;
    location.hash = `run=${encodeURIComponent(state.runId)}` + (next ? `&check=${encodeURIComponent(next)}` : "");
    if (next && !t.classList.contains("chip")) setTimeout(() => { const d = $("#detail"); if (d) d.scrollIntoView({ block: "nearest" }); }, 0);
  } else if (t.dataset.filter) {
    state.filter = t.dataset.filter;
    render();
  } else if (t.dataset.panel) {
    state.panel = state.panel === t.dataset.panel ? null : t.dataset.panel;
    if (state.panel === "log") state.logText = null;
    render();
    loadPanel();
  } else if (t.dataset.close) {
    location.hash = `run=${encodeURIComponent(state.runId)}`;
  } else if (t.dataset.copy !== undefined) {
    copyText(t.dataset.copy).then((ok) => { t.textContent = ok ? "Copied" : "Select and copy"; });
  }
});

async function copyText(text) {
  try { await navigator.clipboard.writeText(text); return true; } catch (err) { return false; }
}

// Chart tooltips (hover and keyboard-free touch: tap shows it too).
const tip = document.createElement("div");
tip.className = "tip";
tip.hidden = true;
document.body.appendChild(tip);
main.addEventListener("pointerover", (ev) => {
  const t = ev.target.closest("[data-tip]");
  if (!t) { tip.hidden = true; return; }
  tip.textContent = t.dataset.tip;
  tip.hidden = false;
});
main.addEventListener("pointermove", (ev) => {
  if (tip.hidden) return;
  const x = Math.min(ev.clientX + 12, window.innerWidth - tip.offsetWidth - 8);
  tip.style.left = Math.max(8, x) + "px";
  tip.style.top = ev.clientY - 34 + "px";
});
main.addEventListener("pointerleave", () => { tip.hidden = true; });

window.addEventListener("hashchange", route);
setInterval(() => document.querySelectorAll(".tick").forEach(tickOne), 1000);
route();
