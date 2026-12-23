// The demo page: three devices, the controls, the wire log and the Redis lens.
//
// Each device is a Pane with its own session (the server keys the cookie by
// ?device=...). A pane follows a run with EventSource, which reconnects by
// itself and sends Last-Event-ID; "Drop VPN" closes it and "Reconnect" opens
// a new one with ?after=<last entry ID>.
//
// Each SSE frame is one run event with no "event:" line. The page reads its
// type: TEXT_MESSAGE_CONTENT carries the report, TOOL_CALL_* and CUSTOM carry
// the steps, and RUN_FINISHED or RUN_ERROR ends the run.
//
// The chat shows the run's steps in the order the run holds them: each line
// of progress, and each tool call with what the cache did.  The planner's
// name is in the header chip, so the chat leaves that event out.
"use strict";

const $ = (sel, el = document) => el.querySelector(sel);
const esc = (s) =>
  String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);

let health = null;
let focus = "laptop";
const panes = {};

// -- HTTP -------------------------------------------------------------------

const withDevice = (path, device) => `${path}${path.includes("?") ? "&" : "?"}device=${device}`;

const SHOWN_HEADERS = [
  "x-redis-cache", "retry-after", "x-ratelimit-limit", "x-ratelimit-remaining",
  "x-ratelimit-reset", "ratelimit-policy", "ratelimit",
];

async function api(pane, method, path, body, { log = true } = {}) {
  const res = await fetch(withDevice(path, pane.device), {
    method,
    headers: body ? { "content-type": "application/json" } : {},
    body: body ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch { data = text; }
  if (log) {
    const headers = SHOWN_HEADERS.filter((h) => res.headers.has(h)).map((h) => `${h}: ${res.headers.get(h)}`);
    wire.add({ who: pane.device, method, path, status: `${res.status} ${res.statusText}`, code: res.status,
      blocks: [body ? JSON.stringify(body) : null, [...headers, ...(text ? ["", text] : [])].join("\n") || null] });
  }
  return { status: res.status, headers: res.headers, data };
}

// -- Wire log ---------------------------------------------------------------

const wire = {
  items: [],
  tools: new Set(), // tool calls already shown; each device reads the same run
  add(item) {
    item.at = new Date().toTimeString().slice(0, 8);
    this.items.unshift(item);
    this.items.length = Math.min(this.items.length, 14);
    this.draw();
    return item;
  },
  draw() {
    $("#wire").innerHTML = this.items.map((x) => {
      const s = `s${String(x.code)[0]}`;
      const icon = { s2: ICONS.good, s4: ICONS.critical, s5: ICONS.critical }[s] ?? "";
      return `
      <div class="exchange ${s}">
        <div class="exchange-head"><span class="ts">${x.at}</span><span class="who-tag">${esc(x.who)}</span><span class="method">${esc(x.method)}</span>
          <span>${esc(x.path)}</span><span class="status ${s}">${icon ? `<span class="status-icon">${icon}</span>` : ""}${esc(x.status)}</span></div>
        ${x.blocks.filter(Boolean).map((b) => `<pre>${esc(b)}</pre>`).join("")}
        ${x.frames && x.frames.length ? `<pre>${esc(x.frames.slice(-6).join("\n\n"))}</pre>` : ""}
      </div>`;
    }).join("");
  },
};

// -- Markdown subset --------------------------------------------------------

const MARK = "⁣";

function inline(s) {
  return esc(s)
    .replace(/`([^`]+)`/g, "<code>$1</code>")
    .replace(/\*\*([^*]+)\*\*/g, "<b>$1</b>")
    .replace(MARK, '<span class="badge pending" title="Text after this point came from the replay">⟲ resumed</span> ');
}

function markdown(text) {
  const out = [];
  let list = null;
  for (const line of text.split("\n")) {
    const ul = line.match(/^- (.*)/);
    const ol = line.match(/^\d+\. (.*)/);
    const kind = ul ? "ul" : ol ? "ol" : null;
    if (list && list !== kind) { out.push(`</${list}>`); list = null; }
    if (kind && !list) { out.push(`<${kind}>`); list = kind; }
    if (kind) out.push(`<li>${inline((ul || ol)[1])}</li>`);
    else if (line.trim()) out.push(`<p>${inline(line)}</p>`);
  }
  if (list) out.push(`</${list}>`);
  return out.join("");
}

const cmpId = (a, b) => {
  const [am, as] = a.split("-").map(Number);
  const [bm, bs] = b.split("-").map(Number);
  return am - bm || as - bs;
};

// The engineer's message ID. A retried start with the same one finds the same run.
const newMessageId = () =>
  "msg_" + [...crypto.getRandomValues(new Uint8Array(6))].map((b) => b.toString(16).padStart(2, "0")).join("");

const ICONS = { good: "✓", warning: "▲", serious: "◆", critical: "✕" };

// -- Tool calls --------------------------------------------------------------

const toolPath = (t) => `/api/tools/${t.name}?${new URLSearchParams(t.args)}`;

const question = (service) => `What is wrong with ${service}?`;

// -- A device ---------------------------------------------------------------

class Pane {
  constructor(device, handle, label, { phone = false, composer = true } = {}) {
    Object.assign(this, { device, handle, label, phone, composer, es: null, countdown: null });
    this.resetDevice();
    this.el = document.createElement("div");
    this.el.className = `device ${phone ? "phone" : "laptop"}`;
    this.el.addEventListener("click", () => setFocus(this.device));
    $("#panes").append(this.el);
  }

  // The state of a window opened for the first time.
  resetDevice() {
    this.closeStream();
    clearInterval(this.countdown);
    Object.assign(this, { signedIn: false, runId: null, conn: "idle",
      countdown: null, mode: null, spamCodes: null,
      ended: null }); // ended: { code, title, text } after a 401 or a sign-out
    this.resetRun();
  }

  get closed() { return this.el.classList.contains("hidden"); }

  open() {
    this.el.classList.remove("hidden");
    this.render();
    setFocus(this.device);
  }

  // Resets the flow that opened this window: the run this device started
  // ends, the device signs out, and the window opens fresh next time.
  async close() {
    const run = this.composer && this.running ? this.runId : null;
    this.closeStream();
    this.el.classList.add("hidden");
    if (run) await api(this, "POST", `/api/runs/${run}/cancel`);
    if (this.signedIn) await api(this, "DELETE", "/api/session");
    this.resetDevice();
    this.render();
    if (focus === this.device) {
      const next = Object.values(panes).find((p) => !p.closed);
      if (next) setFocus(next.device);
      else showLens("No data. Every window is closed.");
    }
  }

  resetRun(question = null) {
    Object.assign(this, { question, steps: [], text: "", terminal: null,
      lastId: null, resumeAt: null, banner: null, running: false, received: 0, repeats: 0 });
  }

  // -- sessions --

  async signIn(handle = this.handle) {
    const r = await api(this, "POST", "/api/session", { handle });
    if (r.status !== 200) return this.say("critical", "Sign-in failed", r.data?.detail ?? String(r.status));
    Object.assign(this, { handle, signedIn: true, ended: null, banner: null });
    await this.discover({ log: true });
    this.render();
  }

  signedOut(title, text, code = 401) {
    this.closeStream();
    clearInterval(this.countdown);
    Object.assign(this, { signedIn: false, ended: { code, title, text }, running: false, countdown: null, banner: null });
    this.render();
  }

  async signOutEverywhere() {
    const r = await api(this, "DELETE", "/api/sessions");
    if (r.status === 200) {
      this.signedOut(`Signed out on ${r.data.revoked} devices`, `Every session for ${this.handle} is gone from Redis.`, "✓");
    } else if (r.status === 401) {
      this.signedOut("Not signed in", "Sign in first.");
    }
  }

  // Finds a run in progress: after a reload, or on a second device.  Also how
  // a revoked device learns that its session ended.
  async discover({ log = false } = {}) {
    const r = await api(this, "GET", "/api/triage/runs/active", null, { log });
    if (this.closed) return; // closed while the request was in flight
    if (r.status === 401) {
      if (this.signedIn) this.signedOut("Your session ended", "This device got a 401. Sign in again to follow your runs.");
      return;
    }
    if (r.status !== 200) return;
    const wasSignedIn = this.signedIn;
    this.signedIn = true;
    const id = r.data?.run_id;
    if (id && id !== this.runId) {
      this.resetRun("(following the active run)");
      Object.assign(this, { runId: id, running: true });
      this.follow(null);
    } else if (!wasSignedIn) {
      this.render();
    }
  }

  // With no run in progress, a device shows the engineer's last run, which
  // Redis keeps for 2 minutes after it ends.  With none, it says what to do.
  async showLast() {
    const r = await api(this, "GET", "/api/triage/runs/active", null, { log: false });
    const last = r.status === 200 && !r.data.run_id ? r.data.last_run_id : null;
    if (this.runId || this.closed) return; // a run started meanwhile
    if (!last) {
      return this.say("warning", "No run to show",
        "Press 1 Send on the laptop. This device then picks up the run within 4 seconds.");
    }
    this.resetRun("(your last run)");
    Object.assign(this, { runId: last, running: true });
    this.banner = { kind: "good", title: "No run in progress",
      text: "This is your last answer, read again from Redis, where it stays for 2 minutes. Press 1 Send on the laptop, and this device follows the new run." };
    this.follow(null);
  }

  // -- runs --

  async send(service = this.service(), prompt = this.prompt()) {
    this.spamCodes = null;
    const r = await api(this, "POST", "/api/triage/runs", { message_id: newMessageId(), service, prompt });
    if (r.status === 202) {
      this.closeStream();
      this.resetRun(prompt);
      Object.assign(this, { runId: r.data.run_id, running: true });
      this.follow(null);
    } else if (r.status === 429) {
      this.startCountdown(Number(r.headers.get("retry-after") || 60));
    } else if (r.status === 409) {
      this.say("warning", "A run is already active (409)", "Stop it, or wait for it to finish.");
    } else if (r.status === 401) {
      this.signedOut("Your session ended", "Sign in again to start a run.");
    } else {
      this.say("critical", `Could not start (${r.status})`, String(r.data?.detail ?? ""));
    }
    this.render();
    return r.status;
  }

  async spam() {
    const codes = [];
    for (let i = 0; i < 6; i++) codes.push(await this.send());
    this.spamCodes = codes.join(", ");
    if (!this.countdown) this.say("warning", "Six starts in a row", `Answers: ${this.spamCodes}.`);
  }

  // -- reading --

  follow(after) {
    this.closeStream();
    const path = `/api/runs/${this.runId}/events${after ? `?after=${after}` : ""}`;
    const url = withDevice(path, this.device);
    const es = new EventSource(url);
    const log = wire.add({ who: this.device, method: "SSE", path, status: "open", code: 200,
      blocks: [after ? `after=${after}` : null], frames: [] });
    this.es = es;
    this.conn = "connecting";
    es.onopen = () => { this.conn = "live"; this.render(); };
    es.onmessage = (e) => this.onEvent(e, log);
    es.addEventListener("error", () => {
      if (es.readyState === EventSource.CLOSED) this.probe(url);
      else { this.conn = "reconnecting"; this.render(); }
    });
    this.render();
  }

  onEvent(e, log) {
    const ev = JSON.parse(e.data);
    const lost = ev.type === "RUN_ERROR" && ev.code === "lost";
    // A reader reports a lost producer itself. Redis does not store that
    // event, so it has no ID, and EventSource repeats the last one.
    const id = lost ? null : e.lastEventId || null;
    if (id && this.lastId && cmpId(id, this.lastId) <= 0) { this.repeats++; return; }
    if (id) this.lastId = id;
    this.received++;
    log.frames.push(`${id ? `id: ${id}\n` : ""}data: ${e.data}`);
    wire.draw();
    const step = (id) => this.steps.find((s) => s.tool && s.tool.id === id);
    switch (ev.type) {
      case "TEXT_MESSAGE_CONTENT": this.text += ev.delta; break;
      case "TOOL_CALL_START": this.steps.push({ tool: { id: ev.toolCallId, name: ev.toolCallName } }); break;
      case "TOOL_CALL_ARGS": { const s = step(ev.toolCallId); if (s) s.tool.args = JSON.parse(ev.delta); break; }
      case "TOOL_CALL_RESULT": this.toolResult({ id: ev.toolCallId, ...JSON.parse(ev.content) }); break;
      case "CUSTOM": if (ev.name === "progress") this.steps.push({ status: ev.value }); break;
      // A pause, not an end: the stream stays open for the rest of the run.
      case "RUN_INTERRUPTED": this.say("warning", "Waiting for input", ev.interrupts[0]?.message ?? "The agent stopped to wait for input."); break;
      case "RUN_RESUMED": this.banner = null; break;
      case "RUN_FINISHED": this.finish(ev.outcome.type); break;
      case "RUN_ERROR": this.finish("error", ev); break;
    }
    if (this.banner?.resume) this.banner.text = `${this.received} entries since then, ${this.repeats} repeated.`;
    this.render();
  }

  // A result completes the step its call opened; the two share an ID.  The
  // agent makes the call inside the server, so the browser never sees the
  // request: the wire log shows it once, from the run's events.
  toolResult(result) {
    const step = this.steps.find((s) => s.tool && s.tool.id === result.id);
    if (step) Object.assign(step.tool, result);
    else this.steps.push({ tool: { ...result } });
    const tool = step ? step.tool : result;
    if (!tool.name || wire.tools.has(result.id)) return;
    wire.tools.add(result.id);
    wire.add({ who: "agent", method: "GET", path: toolPath(tool), status: "200 OK", code: 200,
      blocks: [`x-redis-cache: ${result.cache}\n\n${result.ms.toLocaleString("en-US")} ms`] });
  }

  // RUN_FINISHED or RUN_ERROR ends the run; an error's code says why.  A
  // refused run says why in its message: two starts at the same instant
  // both pass the route, and the producer of one refuses.  The next
  // discover() brings the pane back to the run that goes on.
  finish(outcome, error = {}) {
    this.closeStream();
    this.running = false;
    const said = (error.message ?? "").trim();
    this.terminal = {
      success: { kind: "good", text: "Done" },
      cancelled: { kind: "warning", text: "Stopped. The answer above is incomplete." },
      error: error.code === "lost"
        ? { kind: "critical", text: "The agent stopped unexpectedly. Ask again to start a new run." }
        : error.code === "rejected"
          ? { kind: "warning", text: said ? `Refused: ${said}.` : "The agent refused the run." }
          : { kind: "critical", text: `The run failed (${error.code}).` },
    }[outcome];
  }

  // EventSource hides the status of a refused connection, so ask for it.
  async probe(url) {
    this.closeStream();
    const ctrl = new AbortController();
    let status = 0;
    try {
      status = (await fetch(url, { signal: ctrl.signal })).status;
    } catch { /* offline */ }
    ctrl.abort();
    this.running = false;
    // A reconnect past the final entry: the run is over, nothing more will come.
    if (status === 204) return this.say("good", "The run has ended", "Nothing more to read.");
    if (status === 401) return this.signedOut("Your session ended", "This device got a 401. Sign in again to follow your runs.");
    if (status === 404) return this.say("critical", "Run not found (404)", "It has expired, or it is not yours. Finished answers stay for 2 minutes. Ask again to start a new run.");
    if (status === 409) return this.say("critical", "Cursor ahead of the run (409)", "The saved position is past anything this run holds, for example after a Redis failover. Ask again to start a new run.");
    if (status === 422) return this.say("critical", "Invalid cursor (422)", "The saved position is not a valid entry ID.");
    if (status === 503) return this.say("serious", "Too many live readers (503)", "Press Reconnect in a few seconds.");
    this.conn = "down";
    this.say("serious", "Connection lost", "Press Reconnect to resume.");
  }

  drop() {
    if (!this.es) return this.say("warning", "Nothing to drop", "This device is not following a run.");
    this.closeStream();
    this.conn = "down";
    this.say("serious", "Connection lost",
      `The run goes on in Redis. The last entry read was ${this.lastId ?? "none"}. Watch XLEN grow in the Telemetry pane.`);
  }

  reconnect() {
    if (!this.runId) return this.say("warning", "Nothing to resume", "Start a run first.");
    if (this.es) return this.say("warning", "Already connected", "Drop the VPN first.");
    Object.assign(this, { resumeAt: this.text.length, received: 0, repeats: 0, running: true });
    this.banner = { kind: "good", resume: true, title: `Resumed after ${this.lastId}`, text: "Waiting for entries…" };
    this.follow(this.lastId);
  }

  closeStream() {
    if (this.es) this.es.close();
    this.es = null;
    if (this.conn !== "down") this.conn = "idle";
  }

  // -- UI --

  say(kind, title, text) {
    this.banner = { kind, title, text };
    this.render();
  }

  startCountdown(seconds) {
    clearInterval(this.countdown);
    let left = seconds;
    const tick = () => {
      if (left <= 0) {
        clearInterval(this.countdown);
        this.countdown = null;
        this.banner = null;
      } else {
        const answers = this.spamCodes
          ? ` Answers: ${this.spamCodes}. Busy starts get 409, and each still counts against the quota.`
          : "";
        this.banner = { kind: "warning", title: "Run limit reached (429)", text: `You can start the next run in ${left} s.${answers}` };
      }
      left--;
      this.render();
    };
    this.countdown = setInterval(tick, 1000);
    tick();
  }

  service() { return $("select", this.el)?.value ?? "checkout"; }
  prompt() { return $("input.prompt", this.el)?.value || question(this.service()); }

  // The question follows the service until the engineer writes their own.
  // The scripted planner does not read it, so there it always follows.
  serviceChanged() {
    const input = $("input.prompt", this.el);
    if (input.readOnly || !this.ownQuestion) input.value = question(this.service());
  }

  // The sign-in form and the composer are built once per mode and then only
  // updated, so a re-render on every delta never resets what the user types.
  render() {
    const mode = this.signedIn ? "chat" : "signin";
    if (this.mode !== mode || (mode === "signin" && this.endedShown !== this.ended)) {
      this.mode = mode;
      this.endedShown = this.ended;
      this.el.innerHTML = `<div class="bar-slot"></div><div class="banner-slot"></div>${mode === "chat"
        ? `<div class="chat"></div>${this.composer ? this.composerHtml() : ""}`
        : this.signinHtml()}`;
      const form = $("form.signin", this.el);
      if (form) form.onsubmit = (ev) => { ev.preventDefault(); this.signIn($("input.handle", this.el).value); };
      const send = $("button.send", this.el);
      if (send) {
        send.onclick = () => this.send();
        $("select", this.el).onchange = () => this.serviceChanged();
        $("input.prompt", this.el).oninput = () => { this.ownQuestion = true; };
        this.ownQuestion = false;
        this.serviceChanged();
      }
    }
    const conn = {
      live: '<span class="conn live">● live</span>',
      connecting: '<span class="conn idle">◌ connecting</span>',
      reconnecting: '<span class="conn down">◌ reconnecting</span>',
      down: '<span class="conn down">○ offline</span>',
      idle: '<span class="conn idle">○ idle</span>',
    }[this.conn];
    const close = `<button class="light close" title="Close" aria-label="Close ${esc(this.label)}"></button>`;
    $(".bar-slot", this.el).innerHTML = this.phone
      ? `<div class="device-bar"><span class="lights">${close}</span><span>${esc(this.label)}</span>${conn}</div>`
      : `<div class="device-bar"><span class="lights">${close}<span class="light"></span><span class="light"></span></span><span class="url">${esc(location.host)}</span><span>${esc(this.label)}</span>${conn}</div>`;
    $(".light.close", this.el).onclick = (ev) => { ev.stopPropagation(); this.close(); };
    const b = this.banner;
    $(".banner-slot", this.el).innerHTML = b
      ? `<div class="banner ${b.kind}"><span class="status-icon">${ICONS[b.kind]}</span><div><b>${esc(b.title)}</b>${esc(b.text)}</div></div>`
      : "";
    this.el.classList.toggle("focused", focus === this.device);
    if (mode !== "chat") return;
    const chat = $(".chat", this.el);
    chat.innerHTML = this.chatHtml();
    chat.scrollTop = chat.scrollHeight;
    if (!this.composer) return;
    const off = health && !health.features.streams.available;
    $("button.send", this.el).disabled = Boolean(this.running || this.countdown || off);
  }

  signinHtml() {
    const e = this.ended;
    return `<form class="signin">
      ${e ? `<div class="empty"><div><div class="code">${esc(e.code)}</div><h3>${esc(e.title)}</h3><p>${esc(e.text)}</p></div></div>`
          : `<h3>Sign in to Triage</h3><p>Pick a handle. There is no password; this is a demo.</p>`}
      <label>Handle</label><input class="field handle" value="${esc(this.handle)}" pattern="[a-z][a-z0-9_\\-]{0,31}" required>
      <button class="btn primary">Sign in</button></form>`;
  }

  composerHtml() {
    const services = Object.keys(health?.services ?? { checkout: {} });
    const scripted = health?.planner === "scripted";
    return `<div class="composer">
      <div class="composer-row">
        <label class="labelled"><span>Service to investigate</span>
          <select class="field">${services.map((name) =>
            `<option value="${esc(name)}">${esc(name)} service</option>`).join("")}</select></label>
        <label class="labelled grow"><span>${scripted ? "Question (set by the service)" : "Question"}</span>
          <input class="field prompt" maxlength="500"${scripted ? " readonly" : ""}></label>
        <button class="btn primary send">Send</button>
      </div>
      <p class="composer-note"><span class="notice-icon" aria-hidden="true">i</span><span>Pick a service and press Send. The agent calls two tools, <b>metrics</b> and <b>deploys</b>, then streams a report. Each tool call appears in the chat with what the cache did.</span></p></div>`;
  }

  toolHtml(t) {
    const done = t.cache !== undefined;
    const hit = t.cache === "HIT";
    return `<div class="tool-line${done ? (hit ? " hit" : " miss") : ""}">
      <div class="tool-head"><span class="tool-kicker">Tool call</span><span class="name">${esc(t.name)}</span>
        <code>GET ${esc(toolPath(t))}</code></div>
      <div class="tool-result">${done
        ? `<span class="badge ${hit ? "hit" : "miss"}">cache ${hit ? "✓ " : ""}${esc(t.cache)}</span><span class="ms">${t.ms.toLocaleString("en-US")} ms</span>`
        : `<span class="spinner"></span><span>Waiting for the answer…</span>`}</div></div>`;
  }

  chatHtml() {
    if (!this.question) return "";
    const parts = [`<div class="bubble-user">${esc(this.question)}</div>`];
    for (const s of this.steps) {
      if (s.tool) parts.push(this.toolHtml(s.tool));
      else parts.push(`<div class="status-line">· ${esc(s.status)}</div>`);
    }
    let text = this.text;
    if (this.resumeAt !== null && this.resumeAt < text.length) text = text.slice(0, this.resumeAt) + MARK + text.slice(this.resumeAt);
    let html = markdown(text);
    if (this.running && this.conn === "live") html = html.replace(/(<\/(p|li)>)(?!.*<\/(p|li)>)/s, '<span class="cursor"></span>$1');
    if (html) parts.push(`<div class="answer">${html}</div>`);
    const t = this.terminal;
    if (t) parts.push(`<div class="terminal ${t.kind}"><span class="status-icon">${ICONS[t.kind]}</span>${esc(t.text)}</div>`);
    return parts.join("");
  }
}

// -- Lens -------------------------------------------------------------------

function setFocus(device) {
  focus = device;
  Object.values(panes).forEach((p) => p.el.classList.toggle("focused", p.device === device));
  $("#lens-device").textContent = device;
  refreshLens();
}

function showLens(text) {
  $("#lens-subject").textContent = "—";
  $("#lens").innerHTML = `<p class="obs-empty">${esc(text)}</p>`;
}

// XLEN per run, one sample per refresh, for the sparkline.
const xlenHistory = {};
// The style and icon of each value of the status hash's "state" field.
const RUN_STATUS = {
  running: ["running", "●"],
  success: ["good", ICONS.good],
  interrupted: ["warning", ICONS.warning],
  cancelled: ["warning", ICONS.warning],
  error: ["critical", ICONS.critical],
};

function spark(values) {
  if (values.length < 2) return "";
  const max = Math.max(...values, 1);
  const pts = values.map((v, i) => [(100 * i) / (values.length - 1), 24 - (22 * v) / max + 1]);
  const line = pts.map(([x, y], i) => `${i ? "L" : "M"}${x.toFixed(1)},${y.toFixed(1)}`).join("");
  return `<svg class="spark" viewBox="0 0 100 26" preserveAspectRatio="none" role="img">
    <title>XLEN over the last ${values.length} refreshes: ${values[0]} to ${values.at(-1)}</title>
    <path class="area" d="${line}L100,26L0,26Z"/><path class="line" d="${line}" vector-effect="non-scaling-stroke"/></svg>`;
}

function stat(name, v, history) {
  let kind = "", value, unit = "", sub = "", text = false;
  if (v === null) value = "—";
  else if (name === "TTL") [value, unit] = [v.toLocaleString("en-US"), "s"];
  else if (name.endsWith(" TTL") && typeof v === "number") [value, unit] = [v.toLocaleString("en-US"), "s"];
  else if (typeof v === "number") value = v.toLocaleString("en-US");
  else if (/ s of /.test(v)) {
    const [n, of] = v.split(" s of ");
    [value, unit, sub] = [n, "s", `of ${of} s`];
  }
  else [value, text] = [v, true];
  let icon = "";
  if (name === "state" && RUN_STATUS[v]) [kind, icon] = RUN_STATUS[v];
  if (text && v.length > 10) kind += " wide";
  return `<div class="stat ${kind}"><div class="stat-label">${esc(name)}</div>
    <div class="stat-value${text ? " text" : ""}">${icon ? `<span class="status-icon">${icon}</span>` : ""}${esc(value)}${unit ? `<span class="stat-unit">${unit}</span>` : ""}</div>
    ${sub ? `<div class="stat-sub">${esc(sub)}</div>` : ""}${name === "XLEN" && history ? spark(history) : ""}</div>`;
}

const PREFIX = "rf:";
const title = (name) => name.startsWith(PREFIX)
  ? `<span class="prefix">${PREFIX}</span>${esc(name.slice(PREFIX.length))}` : esc(name);

function panel(k, history) {
  return `<section class="panel${k.fields ? "" : " gone"}">
    <div class="panel-head"><span class="panel-title">${title(k.name)}</span><span class="panel-type">${esc(k.type)}</span></div>
    ${k.fields
      ? `<div class="stats">${Object.entries(k.fields).map(([n, v]) => stat(n, v, history)).join("")}</div>`
      : `<p class="obs-empty">No data · key expired</p>`}</section>`;
}

function gauge(m) {
  const share = m.used / m.limit;
  const kind = share >= 1 ? "critical" : share >= 0.6 ? "warning" : "good";
  const icon = kind === "good" ? "" : `<span class="status-icon">${ICONS[kind]}</span>`;
  return `<div class="gauge ${kind}"><div class="gauge-label"><span>${esc(m.label)}</span>
      <span class="v">${icon}${m.used} / ${m.limit}${m.ttl != null ? ` · TTL ${m.ttl.toLocaleString("en-US")} s` : ""}</span></div>
    <div class="gauge-track"><div class="gauge-fill" style="width:${100 * Math.min(share, 1)}%"></div></div></div>`;
}

// One group of the Telemetry pane: a heading, then its panels, or a line
// that says why there are none.
const group = (name, panels, empty) =>
  `<div class="lens-group">${esc(name)}</div>${panels.join("") || `<p class="obs-empty">${esc(empty)}</p>`}`;

async function refreshLens() {
  const pane = panes[focus];
  if (!pane || pane.closed) return;
  const path = `/api/lens${pane.runId ? `?run_id=${pane.runId}` : ""}`;
  const r = await api(pane, "GET", path, null, { log: false }).catch(() => null);
  if (!r || pane.closed || focus !== pane.device) return;
  const dot = $("#lens-refresh");
  dot.classList.add("tick");
  setTimeout(() => dot.classList.remove("tick"), 300);
  if (r.status !== 200) {
    return showLens(`No data. ${r.status === 401 ? "Not signed in on this device." : `Telemetry unavailable (${r.status}).`}`);
  }
  $("#lens-subject").textContent = r.data.subject;
  let history = null;
  const id = r.data.run_id;
  const xlen = r.data.run.find((k) => k.type === "Stream")?.fields?.XLEN;
  if (id && xlen != null) {
    history = xlenHistory[id] ??= [];
    history.push(xlen);
    if (history.length > 60) history.shift();
  }
  const cache = r.data.cache;
  // One panel for each key, under its full name.
  $("#lens").innerHTML = [
    group("SSE & runs", r.data.run.map((k) => panel(k, history)), "No run yet. Press 1 Send to start one."),
    group("Cache", cache.entries.map((e) => `<section class="panel">
      <div class="panel-head"><span class="panel-title">${title(e.key)}</span><span class="panel-type">String</span></div>
      <div class="stats">${stat("expires in", `${e.ttl} s of ${cache.ttl}`)}${stat("next call", "HIT")}</div></section>`),
      `No entries. The next tool call is a MISS, and stores its answer for ${cache.ttl} s.`),
    group("Session", r.data.session.map((k) => panel(k)), "No session."),
    group("Rate limiting", r.data.meters.map((m) => `<section class="panel">
      <div class="panel-head"><span class="panel-title">${title(m.key)}</span><span class="panel-type">counter</span></div>
      <div class="gauges">${gauge(m)}</div></section>`), "No counters."),
  ].join("");
}

// -- Controls ---------------------------------------------------------------

const laptop = () => panes.laptop;

// A laptop control on a closed laptop only opens it, at the sign-in form.
const onLaptop = (fn) => () => (laptop().closed ? laptop().open() : fn(laptop()));

async function show(device) {
  const pane = panes[device];
  pane.open();
  if (!pane.signedIn) await pane.signIn();
  return pane;
}

// Each control says what it does, what that shows, and what to press next.
// The page shows the three in a tooltip.
const CONTROLS = [
  { step: "1", label: "Send", run: onLaptop((p) => p.send()),
    does: "Sends the question on Alex's laptop. The agent calls its two tools, then streams a report for about 20 seconds.",
    shows: "A run of Resumable Streams. The agent writes the answer to a Redis Stream, and the laptop reads it over SSE. On a first run, both tool calls are a cache MISS.",
    next: "While the report streams, press 2 Drop VPN." },
  { step: "2", label: "Drop VPN", run: onLaptop((p) => p.drop()),
    does: "Cuts the laptop's connection to the run, as a lost network does. The agent goes on working.",
    shows: "The run lives in Redis, not in the connection. XLEN keeps growing in the Telemetry pane while the laptop is offline.",
    next: "Wait a few seconds, then press 2 Reconnect." },
  { step: "2", label: "Reconnect", run: onLaptop((p) => p.reconnect()),
    does: "Connects the laptop again, and asks for every entry after the last one it read.",
    shows: "A resumable stream. The answer goes on with no text lost and none repeated; a \"resumed\" mark shows where.",
    next: "Press 1 Send to start a new run. While it streams, press 3 Open on phone." },
  { step: "3", label: "Open on phone", run: async () => {
    panes.phone.handle = laptop().handle;
    const phone = await show("phone");
    if (!phone.runId) await phone.showLast();
  },
    does: "Opens Alex's phone and signs it in as the same engineer. The phone finds the run in progress and reads it from the start.",
    shows: "Sessions and runs live in Redis, so a second device gets the whole answer, not only the part written after it joined.",
    next: "Press 4 Be Sam." },
  { step: "4", label: "Be Sam", run: async () => (await show("sam")).send(laptop().service(), laptop().prompt()),
    does: "Opens a window for a second engineer, Sam, who asks the laptop's question about the same service.",
    shows: "A shared cache. Sam's tool calls are a HIT, because Alex's run stored the answers less than 5 minutes ago. Sam's session, quota and run are Sam's own.",
    next: "Press 5 Ask again ×6." },
  { step: "5", label: "Ask again ×6", run: onLaptop((p) => p.spam()),
    does: "Sends six starts in a row from Alex's laptop.",
    shows: "Rate limiting: five starts a minute for each engineer. A start during an active run gets 409 and still counts. A start over the limit gets 429 and a countdown.",
    next: "Press 6 Sign out everywhere." },
  { step: "6", label: "Sign out everywhere", run: onLaptop((p) => p.signOutEverywhere()),
    does: "Revokes every session of the laptop's engineer, on all devices.",
    shows: "Sessions in Redis. One request signs out the laptop and the phone; the phone gets a 401 within 4 seconds. Sam stays signed in.",
    next: "Sign in again to replay the story. A window's red button resets that window." },
];

function renderControls() {
  $("#controls").innerHTML = CONTROLS.map((c, i) => `
    <button class="control" data-i="${i}" aria-describedby="tip-${i}">
      <span class="step">${c.step}</span>${esc(c.label)}
      <span class="tip" role="tooltip" id="tip-${i}">
        <span class="tip-row"><b>Does</b><span>${esc(c.does)}</span></span>
        <span class="tip-row"><b>Shows</b><span>${esc(c.shows)}</span></span>
        <span class="tip-row next"><b>Next</b><span>${esc(c.next)}</span></span>
      </span></button>`).join("");
  document.querySelectorAll(".control").forEach((b) => {
    // A pressed control hides its tooltip until the pointer leaves, so the
    // tooltip does not cover the chat the press has just changed.
    b.onclick = () => { b.classList.add("pressed"); CONTROLS[Number(b.dataset.i)].run(); };
    b.onmouseleave = () => b.classList.remove("pressed");
  });
}

// -- Start ------------------------------------------------------------------

async function boot() {
  panes.laptop = new Pane("laptop", "alex", "Alex's laptop");
  panes.phone = new Pane("phone", "alex", "Alex's phone", { phone: true, composer: false });
  panes.sam = new Pane("sam", "sam", "Sam's laptop");
  panes.phone.el.classList.add("hidden");
  panes.sam.el.classList.add("hidden");

  health = await (await fetch("/api/health")).json();
  // The chip's tooltip says what to expect of this planner.
  const expect = health.planner === "scripted"
    ? ["This app is running in scripted mode: its answers are written in advance.",
       "The mode shows how the app works without a connection to a real LLM.",
       "The cost is that each service always gets the same report, whatever you ask."]
    : ["A model reads your question, calls the tools, and writes the report.",
       "The same question can get a differently worded report on each run."];
  $("#planner-chip").innerHTML = `planner: ${esc(health.planner)}
    <span class="tip" role="tooltip" id="planner-tip">${expect.map((line) => `<span>${esc(line)}</span>`).join("")}</span>`;
  // One chip for each service; its tooltip gives the service's state.
  $("#service-chips").innerHTML = Object.entries(health.services).map(([name, s], i) => {
    const state = s.alert
      ? [`${s.severity === "critical" ? "Critical alert" : "Warning"}: ${s.alert}.`, `Firing since ${s.since}.`]
      : ["No alert. The service is healthy."];
    return `<span class="chip service-chip ${esc(s.severity)}" tabindex="0" aria-describedby="service-tip-${i}">
      <span class="status-icon" aria-hidden="true">${s.alert ? "▲" : ICONS.good}</span>${esc(name)}
      <span class="tip" role="tooltip" id="service-tip-${i}">${state.map((line) => `<span>${esc(line)}</span>`).join("")}</span></span>`;
  }).join("");
  renderControls();
  Object.values(panes).forEach((p) => p.render());
  if (!health.features.streams.available) {
    laptop().say("critical", "Chat is off on this server", health.features.streams.reason);
  }
  setFocus("laptop");
  await laptop().discover({ log: true });

  // Each signed-in device checks its session every few seconds: a revoked
  // phone learns of it here, and a second device finds the active run.
  setInterval(() => Object.values(panes).forEach((p) => {
    if (p.signedIn && !p.closed) p.discover();
  }), 4000);
  setInterval(refreshLens, 2000);
}

boot();
