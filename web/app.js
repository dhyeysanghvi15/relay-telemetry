"use strict";

// Everything on this page is derived from one selected frame and its trace.
// No random values or wall-clock timestamps are used to synthesize traffic.
const $ = id => document.getElementById(id);
const format = new Intl.NumberFormat("en-US");
const num = n => format.format(n);
const clock = t => [Math.floor(t / 60), t % 60].map(n => String(n).padStart(2, "0")).join(":");
const icon = id => `<svg aria-hidden="true" class="icon"><use href="#${id}"/></svg>`;
const tone = name => `var(--${name})`;
const compact = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 });
const escapeText = text => String(text).replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
const now = () => trace.frames[tick];
const end = () => trace.frames.length - 1;
const keys = [
  ["sent", "Source events", "blue"], ["accepted", "Stored events", "mint"],
  ["pending", "Backlog", "amber"], ["p95_ms", "p95 delivery lag", "violet"]
];
const views = {
  rate: [["in_rate", "Source", "blue"], ["out_rate", "Resolved", "mint"]],
  pending: [["pending", "Pending IDs", "amber"]],
  p95_ms: [["p95_ms", "p95 delivery lag", "violet"]]
};
// During schema drift every incoming ID still gets a receipt. Plot accepted
// events separately so the quarantined fraction is visible as a gap.
const schemaRates = [["in_rate", "Source", "blue"], ["stored_rate", "Stored", "mint"]];
const chartSeries = () => trace.id === "schema" && view === "rate" ? schemaRates : views[view];
const states = { info: "blue", warn: "amber", ok: "mint" };
const scenarioIDs = ["outage", "redelivery", "schema", "late"];
let traces, trace, tick, view = "rate", timer = null, shareStatus, urlUpdate;
let layout; // Cached pixel coordinates for pointer scrubbing.

function validate(data) {
  if (data.version !== 1 || !Array.isArray(data.scenarios) || !data.scenarios.length)
    throw Error("Unsupported trace format.");
  const fields = ["sent", "accepted", "pending", "quarantined", "late", "alerts", "duplicates", "p95_ms", "in_rate", "out_rate"];
  for (const s of data.scenarios) {
    if (!scenarioIDs.includes(s.id) || !s.frames?.length || !s.log?.length ||
        !Number.isInteger(s.incident) || !Number.isInteger(s.recovery) ||
        s.incident < 0 || s.recovery <= s.incident || s.recovery >= s.frames.length)
      throw Error("Incomplete scenario.");
    for (const [t, f] of s.frames.entries()) {
      if (f.tick !== t || fields.some(k => !Number.isSafeInteger(f[k]) || f[k] < 0))
        throw Error("Invalid telemetry at second " + t + ".");
      f.stored_rate = f.accepted - (s.frames[t - 1]?.accepted || 0);
    }
    if (s.log.some(e => !Object.hasOwn(states, e.level) || !Number.isInteger(e.tick) || !s.frames[e.tick]))
      throw Error("Invalid incident log.");
  }
  return data.scenarios;
}

function selectTrace(s, time) {
  stop();
  trace = s;
  $("description").textContent = trace.description;
  document.querySelectorAll("#scenarios button").forEach(btn => {
    btn.setAttribute("aria-pressed", btn.dataset.scenario === trace.id);
  });
  $("duration").textContent = clock(end());
  $("time").max = end();
  for (const id of ["incident", "recovery"]) {
    $(id).innerHTML = (id === "incident" ? "Incident" : "Recovery") + " <small>" + clock(trace[id]) + "</small>";
  }
  $("log").innerHTML = trace.log.map(entry =>
    `<button class="log-row" data-tick="${entry.tick}" style="--accent:${tone(states[entry.level])}">
       <span>${escapeText(entry.title)} <time>${clock(entry.tick)}</time></span>
       <small>${escapeText(entry.detail)}</small>
     </button>`).join("");
  $("tooltip").hidden = true;
  seek(time ?? Math.min(trace.recovery + 3, end() - 1));
}

function readState() {
  clearTimeout(urlUpdate);
  const params = new URLSearchParams(location.hash.slice(1));
  const scenario = traces.find(s => s.id === params.get("scenario")) || traces[0];
  view = Object.hasOwn(views, params.get("view")) ? params.get("view") : "rate";
  const t = params.has("t") && /^\d+$/.test(params.get("t")) ? Number(params.get("t")) : null;
  selectTrace(scenario, t);
}

function syncURL() {
  clearTimeout(urlUpdate);
  const params = new URLSearchParams({ scenario: trace.id, t: tick, view });
  history.replaceState(null, "", "#" + params);
}

function seek(t) {
  tick = Math.min(end(), Math.max(0, Math.round(t)));
  if (tick === end()) stop();
  $("clock").textContent = clock(tick);
  $("time").value = tick;
  $("time").setAttribute("aria-valuetext", tick + " seconds");
  $("time").style.setProperty("--pos", tick / end() * 100 + "%");
  playbackLabel();
  renderCards();
  drawChart();
  highlightEntry();
  reconcile();
}

function jump(t) {
  stop();
  seek(t);
  // Group rapid scrubbing updates to stay below browser History API limits.
  clearTimeout(urlUpdate);
  urlUpdate = setTimeout(syncURL, 80);
}

function playbackLabel() {
  const action = timer ? "Pause" : tick === end() ? "Replay" : "Play";
  const button = $("playback");
  button.title = action;
  button.setAttribute("aria-label", action);
  button.innerHTML = icon(timer ? "pause" : action === "Replay" ? "again" : "play");
}

function start() {
  if (tick === end()) seek(0);
  timer = setInterval(() => seek(tick + 1), 1000 / Number($("speed").value));
  playbackLabel();
}

function stop() {
  if (!timer) return;
  clearInterval(timer);
  timer = null;
  playbackLabel();
  syncURL();
}

function highlightEntry() {
  let current = 0;
  trace.log.forEach((e, i) => { if (e.tick <= tick) current = i; });
  const list = $("log");
  [...list.children].forEach((row, i) => {
    const active = i === current;
    const wasActive = row.getAttribute("aria-current") === "true";
    row.classList.toggle("future", trace.log[i].tick > tick);
    row.setAttribute("aria-current", active);
    // Scroll only the incident list, never move the page during playback.
    if (active && !wasActive) {
      const b = list.getBoundingClientRect(), r = row.getBoundingClientRect();
      if (r.bottom > b.bottom) list.scrollTop += r.bottom - b.bottom + 6;
      if (r.top < b.top) list.scrollTop -= b.top - r.top + 6;
    }
  });
}

// Never draw a zero for a missing observation. In particular, no lag can
// be measured in a second with no receipts. Close each area independently.
function paths(frames, key, x, y, baseline) {
  let line = "", area = "", open = false, start = 0, last = 0;
  const close = () => {
    if (open) area += `V${baseline}H${start}Z`;
    open = false;
  };
  for (const f of frames) {
    if (key === "p95_ms" && !f.out_rate) {
      close();
      continue;
    }
    last = x(f.tick);
    if (!open) start = last;
    const point = (open ? "L" : "M") + last + " " + y(f[key]);
    line += point;
    area += point;
    open = true;
  }
  close();
  return { line, area };
}

function renderCards() {
  $("kpis").innerHTML = keys.map(([key, label, color]) => {
    const n = now()[key], accent = tone(color);
    const lag = !now().out_rate ? "—" : n >= 1000 ? (n / 1000).toFixed(1) + " <small>s</small>" : num(n) + " <small>ms</small>";
    const value = key === "p95_ms" ? lag : num(n);
    const samples = trace.frames.slice(0, tick + 1);
    const max = Math.max(1, ...samples.map(f => f[key]));
    const path = paths(samples, key, t => (96 * t / (tick || 1)).toFixed(1), v => (38 - 34 * v / max).toFixed(1), 42);
    return `<div class="card" style="--accent:${accent}">
      <span>${label}</span><strong>${value}</strong>
      <svg viewBox="0 0 96 42" preserveAspectRatio="none" aria-hidden="true">
        <defs><linearGradient id="spark-${key}" x1="0" y1="0" x2="0" y2="1">
          <stop stop-color="${accent}" stop-opacity=".23"/><stop offset="1" stop-color="${accent}" stop-opacity="0"/>
        </linearGradient></defs>
        <path d="${path.area}" fill="url(#spark-${key})"/>
        <path d="${path.line}" fill="none" stroke="${accent}" stroke-width="1.7" stroke-linejoin="round" vector-effect="non-scaling-stroke"/>
      </svg>
    </div>`;
  }).join("");
}

function reconcile() {
  const f = now();
  const delta = f.sent - f.accepted - f.quarantined - f.pending;
  const status = $("status");
  status.classList.toggle("busy", Boolean(delta || f.pending));
  status.innerHTML = delta ? "Mismatch of " + num(Math.abs(delta)) + " IDs" :
    f.pending ? icon("late") + num(f.pending) + " pending" :
    f.sent ? icon("check") + "All IDs accounted for" : "Waiting for events";
  const parts = [["Stored", f.accepted, "mint"], ["Quarantined", f.quarantined, "violet"], ["Pending", f.pending, "amber"]];
  $("accounting").innerHTML = parts.map(([label, count, color], i) => {
    document.querySelectorAll(".bar i")[i].style.width = count / (f.sent || 1) * 100 + "%";
    return `<span class="key" style="--accent:${tone(color)}">${label} <b>${num(count)}</b></span>`;
  }).join("");
  $("details").innerHTML = [["Duplicates skipped", f.duplicates], ["Late arrivals", f.late], ["Admin grants", f.alerts]]
    .map(([label, count]) => `<span>${label}<b>${num(count)}</b></span>`).join("");
}

// Round the axis to readable steps without clipping peaks or showing fractional IDs.
function axisCeiling(max) {
  const magnitude = 10 ** Math.floor(Math.log10(Math.max(4, max) / 4));
  return [1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10].find(step => step * magnitude * 4 >= max) * magnitude * 4;
}

function measure(v) {
  if (view === "p95_ms" && v === 0) return "—";
  if (view === "rate") return num(v) + "/s";
  if (view === "p95_ms") return v >= 1000 ? (v / 1000).toFixed(1) + " s" : num(v) + " ms";
  return num(v);
}

function drawChart() {
  const svg = $("chart");
  const series = chartSeries();
  const w = svg.clientWidth, h = svg.clientHeight;
  if (!w || !h) return;
  const small = w < 475;
  const left = small ? 42 : 53, right = w - 19, top = 26, bottom = h - 28;
  const scale = axisCeiling(Math.max(...series.flatMap(([k]) => trace.frames.map(f => f[k]))));
  const x = t => +(left + (right - left) * t / end()).toFixed(2);
  const y = v => +(bottom - (bottom - top) * v / scale).toFixed(2);
  layout = { left, right };
  $("views").querySelectorAll("button").forEach(btn => btn.setAttribute("aria-pressed", btn.dataset.view === view));
  $("legend").innerHTML = series.map(([k, label, color]) =>
    `<span class="key" style="--accent:${tone(color)}">${label} <b>${measure(now()[k])}</b></span>`).join("") +
    '<span class="key fault-key">Fault</span>';
  svg.setAttribute("viewBox", `0 0 ${w} ${h}`);
  const faultStart = x(trace.incident), faultEnd = x(trace.recovery);
  const head = x(tick);
  const axes = [];
  for (let i = 0; i <= 4; i++) {
    const v = scale * i / 4;
    const label = view === "p95_ms" ? (v >= 1000 ? v / 1000 + "s" : v + "ms") : compact.format(v);
    axes.push(`<line x1="${left}" x2="${right}" y1="${y(v)}" y2="${y(v)}" stroke="#293342" stroke-dasharray="${i ? "3 4" : "0"}"/>
      <text x="${left - 10}" y="${y(v) + 4}" text-anchor="end">${label}</text>`);
  }
  for (let t = 0; t <= end(); t += small ? 15 : 10) {
    axes.push(`<text x="${x(t)}" y="${h - 7}" text-anchor="middle">${clock(t)}</text>`);
  }
  const plots = [], fills = [], points = [], gradients = [];
  for (const [key, , color] of [...series].reverse()) {
    const stroke = tone(color);
    const path = paths(trace.frames, key, x, y, bottom);
    const dash = key === "in_rate" ? 'stroke-dasharray="5 4"' : "";
    gradients.push(`<linearGradient id="area-${key}" x1="0" y1="0" x2="0" y2="1">
      <stop stop-color="${stroke}" stop-opacity=".27"/><stop offset="1" stop-color="${stroke}" stop-opacity=".02"/>
    </linearGradient>`);
    fills.push(`<path d="${path.area}" fill="url(#area-${key})"/>`);
    plots.push(`<path d="${path.line}" fill="none" stroke="${stroke}" stroke-width="${key === "in_rate" ? 1.8 : 2.4}" ${dash} stroke-linejoin="round"/>`);
    if (key === "p95_ms" && !now().out_rate) continue;
    points.push(`<circle cx="${head}" cy="${y(now()[key])}" r="4.5" fill="${stroke}" stroke="#0b1017" stroke-width="2"/>`);
  }
  const chip = Math.min(right - 12, Math.max(left + 12, head));
  svg.innerHTML = `<defs>
      <clipPath id="past"><rect width="${head}" height="${h}"/></clipPath>
      <clipPath id="future"><rect x="${head}" width="${w - head}" height="${h}"/></clipPath>
      <pattern id="fault" width="7" height="7" patternUnits="userSpaceOnUse" patternTransform="rotate(35)">
        <rect width="7" height="7" fill="#ffb454" opacity=".045"/>
        <path d="M0 0V7" stroke="#ffc071" opacity=".18" stroke-width="1.3"/>
      </pattern>
      ${gradients.join("")}
    </defs>
    ${axes.join("")}
    <rect x="${faultStart}" y="${top}" width="${faultEnd - faultStart}" height="${bottom - top}" fill="url(#fault)"/>
    <path d="M${faultStart} ${top}V${bottom} M${faultEnd} ${top}V${bottom}" stroke="#d7a369" opacity=".7" stroke-dasharray="4 3"/>
    <g clip-path="url(#future)" opacity=".3">${plots.join("")}</g>
    <g clip-path="url(#past)">${fills.join("")}${plots.join("")}</g>
    <path d="M${head} 22V${bottom}" stroke="#c7d7e7" opacity=".78"/>
    <rect x="${chip - 25}" y="2" width="50" height="20" rx="5" fill="#314257"/>
    <text x="${chip}" y="16" style="fill:#f2f7ff" text-anchor="middle">${clock(tick)}</text>
    ${points.join("")}`;
}

function pointerTime(e) {
  const offset = e.clientX - $("chart").getBoundingClientRect().left;
  const t = Math.round((offset - layout.left) * end() / (layout.right - layout.left));
  return Math.max(0, Math.min(end(), t));
}

function hover(e) {
  if (e.pointerType === "touch") {
    if (e.buttons === 1) jump(pointerTime(e));
    return;
  }
  const tip = $("tooltip"), plot = $("plot");
  const t = pointerTime(e);
  if (e.buttons === 1) jump(t);
  const rect = plot.getBoundingClientRect();
  const offset = e.clientX - rect.left;
  tip.innerHTML = `<b>${clock(t)}</b>` + chartSeries().map(([key, label]) =>
    `<div>${label}<b>${measure(trace.frames[t][key])}</b></div>`).join("");
  tip.hidden = false;
  tip.style.left = Math.max(0, (offset + tip.offsetWidth + 16 > rect.width ? offset - tip.offsetWidth - 10 : offset + 10)) + "px";
  tip.style.top = Math.max(0, Math.min(rect.height - tip.offsetHeight, e.clientY - rect.top - 25)) + "px";
}

async function share() {
  syncURL();
  const label = $("share").querySelector("span");
  clearTimeout(shareStatus);
  try {
    await navigator.clipboard.writeText(location.href);
    label.textContent = "Copied";
  } catch {
    window.prompt("Copy this replay link", location.href);
  }
  shareStatus = setTimeout(() => { label.textContent = "Share"; }, 2200);
}

function setup() {
  $("scenarios").innerHTML = traces.map(s =>
    `<button data-scenario="${s.id}" aria-pressed="false">${icon(s.id)}${escapeText(s.name)}</button>`).join("");
  $("scenarios").onclick = e => {
    const btn = e.target.closest("button");
    if (!btn || btn.dataset.scenario === trace.id) return;
    selectTrace(traces.find(s => s.id === btn.dataset.scenario));
    syncURL();
  };
  $("views").onclick = e => {
    const btn = e.target.closest("button");
    if (!btn) return;
    view = btn.dataset.view;
    drawChart();
    syncURL();
  };
  $("playback").onclick = () => timer ? stop() : start();
  $("time").oninput = e => jump(Number(e.target.value));
  $("speed").onchange = () => { if (timer) { stop(); start(); } };
  $("reset").onclick = () => jump(0);
  $("chart").onclick = e => jump(pointerTime(e));
  $("chart").onpointermove = hover;
  $("chart").onpointerleave = () => { $("tooltip").hidden = true; };
  $("share").onclick = share;
  $("log").onclick = e => {
    const row = e.target.closest("button");
    if (row) jump(Number(row.dataset.tick));
  };
  $("incident").onclick = () => jump(trace.incident);
  $("recovery").onclick = () => jump(trace.recovery);
  window.addEventListener("hashchange", readState);
  document.addEventListener("visibilitychange", () => { if (document.hidden) stop(); });
  $("loading").hidden = true;
  $("console").hidden = false;
  readState();
  new ResizeObserver(drawChart).observe($("plot"));
}

fetch("./traces.json")
  .then(response => {
    if (!response.ok) throw Error("Missing traces.json.");
    return response.json();
  })
  .then(data => { traces = validate(data); setup(); })
  .catch(error => {
    $("console").hidden = true;
    $("loading").hidden = false;
    $("loading").textContent = "Cannot load the replay. Serve this directory over HTTP with a valid traces.json. " + error.message;
    console.error(error);
  });
