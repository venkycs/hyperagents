// Load generator for bench_board.py. Plain Node (no dependencies): it talks to a board over HTTP and drives
// the router's real, built EventStore (old: MySQL; new: the board's /router API) through one adapter.
// Usage: node driver.mjs <config.json>   (the config holds the secrets; the result is written to config.out)
import fs from "node:fs";
import crypto from "node:crypto";
import { performance } from "node:perf_hooks";
import { pathToFileURL } from "node:url";

const cfg = JSON.parse(fs.readFileSync(process.argv[2], "utf8"));
const BASE = cfg.base.replace(/\/+$/, "");
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const expo = (mean) => -Math.log(1 - Math.random()) * mean;

// ---------------------------------------------------------------- measurement
const ops = new Map();           // name -> {lat: number[], errors, bytes, samples: string[]}
let measuring = false;
let measureStart = 0;
function op(name) {
  let o = ops.get(name);
  if (!o) ops.set(name, (o = { lat: [], errors: 0, bytes: 0, samples: [], warm: 0 }));
  return o;
}
function record(name, t0, ok, info) {
  const o = op(name);
  if (t0 < measureStart || !measuring) { o.warm += 1; return; }
  if (ok) { o.lat.push(performance.now() - t0); if (typeof info === "number") o.bytes += info; }
  else { o.errors += 1; if (o.samples.length < 5) o.samples.push(String(info).slice(0, 200)); }
}
function pct(sorted, p) {
  if (!sorted.length) return null;
  return sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))];
}
function summarize(wallS) {
  const out = {};
  for (const [name, o] of ops) {
    const s = Float64Array.from(o.lat).sort();
    out[name] = {
      n: s.length, errors: o.errors, per_s: s.length / wallS,
      p50: pct(s, 50), p95: pct(s, 95), p99: pct(s, 99),
      mean: s.length ? s.reduce((a, b) => a + b, 0) / s.length : null, max: s.length ? s[s.length - 1] : null,
      avg_bytes: s.length ? o.bytes / s.length : null, error_samples: o.samples, warmup_ops: o.warm,
    };
  }
  return out;
}

// ---------------------------------------------------------------- board HTTP
async function http(method, path, { json, headers = {} } = {}) {
  const res = await fetch(BASE + path, {
    method,
    headers: { ...(json !== undefined ? { "Content-Type": "application/json" } : {}), ...headers },
    body: json !== undefined ? JSON.stringify(json) : undefined,
    signal: AbortSignal.timeout(60_000),
  });
  const text = await res.text();
  if (!res.ok) throw new Error(`${method} ${path.split("?")[0]} -> ${res.status} ${text.slice(0, 150)}`);
  return { body: text ? JSON.parse(text) : {}, bytes: text.length };
}
const q = encodeURIComponent;
const mark = (s) => process.stdout.write(s + "\n"); // the orchestrator samples the containers' CPU at these
const NOTE_TYPES = ["FACT", "OBSERVED", "FAIL"];
let noteSeq = 0;
const runId = crypto.randomBytes(4).toString("hex");

function noteBody(agent, i, detailBytes) {
  const n = noteSeq++;
  const body = {
    thread_id: agent, type: NOTE_TYPES[n % NOTE_TYPES.length],
    content: `note ${runId}-${n} ${n % 10 === 0 ? "widget" : "gadget"} found in module ${n % 97}, see log`.slice(0, 100),
  };
  if (detailBytes > 0) body.detail = cfg.detail_kind === "random"
    ? crypto.randomBytes(Math.ceil((detailBytes * 3) / 4)).toString("base64").slice(0, detailBytes) : makeDetail(detailBytes);
  return body;
}

// Log-like text from a fixed vocabulary, different for every note (a content-addressed store must not see two equal
// details). Not random bytes: real details are test output, diffs and logs, and random base64 is the worst case for
// any engine that compresses or indexes text.
const SYL = ["ka", "to", "ri", "me", "su", "ne", "lo", "pa", "vi", "da", "gu", "xe", "bo", "fi", "za", "ho"];
const VOCAB = Array.from({ length: 600 }, (_, i) => SYL[i % 16] + SYL[(i >> 4) % 16] + SYL[(i * 7 + 3) % 16] + (i % 5 === 0 ? "_" + (i % 37) : ""));
function makeDetail(bytes) {
  const out = [`detail ${runId}-${noteSeq}-${crypto.randomBytes(4).toString("hex")}`];
  let len = out[0].length;
  while (len < bytes) {
    let line = `${new Date().toISOString()} ${["INFO", "DEBUG", "WARN"][(Math.random() * 3) | 0]} `;
    for (let k = 0; k < 10; k++) line += VOCAB[(Math.random() * VOCAB.length) | 0] + (Math.random() < 0.15 ? "=" + ((Math.random() * 5000) | 0) : "") + " ";
    out.push(line); len += line.length + 1;
  }
  return out.join("\n").slice(0, bytes);
}

// A note post that checks the answer. Returns the label (G<n>) it was given.
async function postNote(board, agent, detailBytes, name = "note") {
  const t0 = performance.now();
  try {
    const body = noteBody(agent, 0, detailBytes);
    const { body: r, bytes } = await http("POST", `/board/${q(board)}/note`, { json: body });
    if (r.status !== "admitted" || !r.gist_id) throw new Error(`not admitted: ${JSON.stringify(r)}`);
    admitted += 1;
    record(name, t0, true, bytes);
    return { label: r.label, detail: body.detail };
  } catch (e) { record(name, t0, false, e.message); return null; }
}
let admitted = 0;

// ---------------------------------------------------------------- the router's store, old and new
const notes = { retries: 0 };
async function makeStore() {
  const warn = () => { notes.retries += 1; };
  if (cfg.version === "old") {
    const { EventStore } = await import(pathToFileURL(cfg.router_dist + "/state.js").href);
    const s = new EventStore(cfg.mysql_uri, undefined, warn);
    return {
      ingest: (u) => s.ingest(u), next: (a) => s.nextPendingBatch(a, 32),
      sending: (a, ids, b) => s.markBatchSending(ids, b), shown: (a, ids) => s.claimShown(a, ids, Date.now()),
      sent: (a, b) => s.markBatchSent(b, Date.now()), sweep: (a) => s.claimRetryReady(a), close: () => s.close(),
    };
  }
  const { EventStore } = await import(pathToFileURL(cfg.router_dist + "/state.js").href);
  const s = new EventStore(BASE, cfg.secret, undefined, warn);
  return {
    ingest: (u) => s.ingest(u), next: (a) => s.nextPendingBatch(a, 32),
    sending: (a, ids, b) => s.markBatchSending(a, ids, b), shown: (a, ids) => s.claimShown(a, ids),
    sent: (a, b) => s.markBatchSent(a, b, Date.now()), sweep: (a) => s.claimRetryReady(a), close: async () => {},
  };
}
let evSeq = 0;
const cycleCheck = { ingested: 0, wrong: 0, wrong_samples: [] };
const perAgentCycles = new Map();
function wrong(msg) { cycleCheck.wrong += 1; if (cycleCheck.wrong_samples.length < 5) cycleCheck.wrong_samples.push(msg); }

// One delivery as the dispatcher does it: ingest, next batch, sending, claimShown, sent.
async function eventCycle(store, agent, prefix = "") {
  const tAll = performance.now();
  const uem = {
    event_id: `${runId}:${agent}:${evSeq++}`, source: "gitea", target_agent: agent, kind: "issue_comment",
    observed_at: Date.now(), summary: `${agent} was mentioned in an issue comment`,
    raw: { repo: "team/project", number: 42, author: "peer", body: "x".repeat(400) },
  };
  let id, ok = true;
  const step = async (name, fn) => {
    const t0 = performance.now();
    try { const r = await fn(); record(prefix + name, t0, true); return r; }
    catch (e) { record(prefix + name, t0, false, e.message); ok = false; return undefined; }
  };
  id = await step("ingest", () => store.ingest(uem));
  if (id === undefined) return false;
  if (id === null || id === undefined) { wrong(`ingest of a new event returned ${id}`); return false; }
  cycleCheck.ingested += 1;
  perAgentCycles.set(agent, (perAgentCycles.get(agent) ?? 0) + 1);
  const batch = await step("next_batch", () => store.next(agent));
  if (!batch) return false;
  if (!batch.some((r) => r.id === id)) wrong(`next_batch lacks the ingested event ${id} (${batch.map((r) => r.id)})`);
  const batchId = crypto.randomUUID();
  const claimed = await step("mark_sending", () => store.sending(agent, [id], batchId));
  if (claimed !== undefined && claimed !== 1) wrong(`mark_sending claimed ${claimed}`);
  const shown = await step("claim_shown", () => store.shown(agent, [id]));
  if (shown && shown.size) wrong(`claim_shown retired an event that was never shown`);
  await step("mark_sent", () => store.sent(agent, batchId));
  record(prefix + "cycle", tAll, ok);
  return ok;
}

// ---------------------------------------------------------------- phases
async function runClosedLoop(n, stepFn) {
  const end = { t: Infinity };
  // A slow cell is given longer (up to 3 windows) until it has min_ops completed requests to take percentiles of.
  const done = () => { let n = 0; for (const o of ops.values()) n = Math.max(n, o.lat.length); return n; };
  const worker = async (i) => {
    for (;;) {
      const now = performance.now();
      if (now >= end.t && (done() >= (cfg.min_ops || 30) || now >= end.t + 2 * cfg.window_s * 1000)) return;
      await stepFn(i);
    }
  };
  const t0 = performance.now();
  measureStart = t0 + cfg.warmup_s * 1000;
  const cpu0 = { v: null };
  const timers = [];
  timers.push(setTimeout(() => { measuring = true; cpu0.v = [process.cpuUsage(), performance.now()]; mark("T0"); }, cfg.warmup_s * 1000));
  end.t = measureStart + cfg.window_s * 1000;
  await Promise.all(Array.from({ length: n }, (_, i) => worker(i)));
  const wall = (performance.now() - cpu0.v[1]) / 1000;
  const cpu = process.cpuUsage(cpu0.v[0]);
  measuring = false; mark("T1"); timers.forEach(clearTimeout);
  return { wall, gen_cpu_cores: (cpu.user + cpu.system) / 1e6 / wall };
}

async function modeNotes() {
  const agents = cfg.agents; const board = cfg.board;
  const kept = []; // one large note to read back
  const r = await runClosedLoop(cfg.concurrency, async (i) => {
    const res = await postNote(board, agents[i % agents.length], cfg.detail_bytes);
    if (res && cfg.detail_bytes > 0 && kept.length < 1) kept.push(res);
  });
  let detail_check = null;
  if (kept.length) {
    const { body } = await http("GET", `/board/${q(board)}/unfold?viewer=${q(agents[0])}&labels=${q(kept[0].label)}`);
    detail_check = { label: kept[0].label, ok: typeof body.rendered === "string" && body.rendered.includes(kept[0].detail) };
  }
  return { ...r, admitted, ops: summarize(r.wall), detail_check };
}

async function modeSeed() {
  // Fill a board to a size, as fast as the board takes it. Every 20th note has a 2 KB detail.
  const agents = cfg.agents; const board = cfg.board;
  let next = 0, failed = 0; const t0 = performance.now(); measuring = true; measureStart = 0;
  await Promise.all(Array.from({ length: cfg.concurrency }, async (_, w) => {
    while (next < cfg.count) {
      const i = next++;
      const ok = await postNote(board, agents[(i + w) % agents.length], i % 20 === 0 ? 2048 : 0, "seed_note");
      if (!ok) failed += 1;
    }
  }));
  const wall = (performance.now() - t0) / 1000;
  return { wall, requested: cfg.count, admitted, failed, per_s: admitted / wall, ops: summarize(wall) };
}

async function modeReads() {
  const { endpoint, board, agents } = cfg;
  if (endpoint === "pending_clear" || endpoint === "snapshot") {
    for (const a of agents) await http("GET", `/snapshot?viewer=${q(a)}&boards=${q(board)}`); // cursors caught up
  }
  let unexpected = 0, badTotal = 0;
  const url = {
    pending_clear: (a) => `/pending/${q(a)}`,
    snapshot: (a) => `/snapshot?viewer=${q(a)}&boards=${q(board)}`,
    snapshot_fresh: (a) => `/snapshot?viewer=${q(a)}&boards=${q(board)}&fresh=true`,
    read: (a) => `/board/${q(board)}/read?viewer=${q(a)}`,
    grep: (a) => `/board/${q(board)}/grep?viewer=${q(a)}&words=widget&limit=500`,
  }[endpoint];
  const r = await runClosedLoop(cfg.concurrency, async (i) => {
    const a = agents[i % agents.length]; const t0 = performance.now();
    try {
      const { body, bytes } = await http("GET", url(a));
      if (endpoint === "pending_clear" && body.notices.length) unexpected += 1;
      if (endpoint === "grep" && cfg.expect_total != null && (body.total !== cfg.expect_total || body.returned !== Math.min(500, cfg.expect_total))) badTotal += 1;
      record(endpoint, t0, true, bytes);
    } catch (e) { record(endpoint, t0, false, e.message); }
  });
  return { ...r, unexpected_notices: unexpected, wrong_grep_total: badTotal, ops: summarize(r.wall) };
}

async function modeRouter() {
  const stores = await Promise.all(Array.from({ length: cfg.agents_n }, makeStore));
  const agents = Array.from({ length: cfg.agents_n }, (_, i) => `rt${i}`);
  const r = await runClosedLoop(cfg.agents_n, (i) => eventCycle(stores[i], agents[i]));
  // A repeated event is told apart: the same dedup key again must be refused.
  const dup = { event_id: `${runId}:dup:0`, source: "gitea", target_agent: agents[0], kind: "x", raw: {} };
  const first = await stores[0].ingest(dup), second = await stores[0].ingest(dup);
  if (!(first > 0 && second === null)) wrong(`duplicate ingest answered ${first} then ${second}`);
  if (first > 0) { // and the event is delivered, so that nothing is left pending
    const b = await stores[0].next(agents[0]); const bid = crypto.randomUUID();
    if (!b.some((r) => r.id === first)) wrong("the duplicate test's event is not pending");
    await stores[0].sending(agents[0], [first], bid); await stores[0].sent(agents[0], bid);
    perAgentCycles.set(agents[0], (perAgentCycles.get(agents[0]) ?? 0) + 1);
  }
  await Promise.all(stores.map((s) => s.close()));
  return { ...r, ...cycleCheck, store_retries: notes.retries, per_agent: Object.fromEntries(perAgentCycles), ops: summarize(r.wall) };
}

async function modeIdle() {
  // The dispatcher's idle loop: nextPendingBatch, then 1 s, for every agent (core/mini-router/src/dispatcher.ts).
  const stores = await Promise.all(Array.from({ length: cfg.agents_n }, makeStore));
  const agents = Array.from({ length: cfg.agents_n }, (_, i) => `rt${i}`);
  await Promise.all(stores.map((s, i) => s.next(agents[i]))); // each store's first call opens its connections
  const t0 = performance.now(); measureStart = t0 + cfg.warmup_s * 1000;
  const endT = measureStart + cfg.window_s * 1000;
  const cpu0 = process.cpuUsage(); let cpuAt = null;
  setTimeout(() => { measuring = true; cpuAt = [process.cpuUsage(), performance.now()]; mark("T0"); }, cfg.warmup_s * 1000);
  await Promise.all(agents.map(async (a, i) => {
    await sleep(Math.random() * 1000);
    while (performance.now() < endT) {
      const t = performance.now();
      try { const b = await stores[i].next(a); if (b.length) wrong("idle poll found an event"); record("idle_poll", t, true); }
      catch (e) { record("idle_poll", t, false, e.message); }
      await sleep(1000);
    }
  }));
  const wall = (performance.now() - cpuAt[1]) / 1000;
  const cpu = process.cpuUsage(cpuAt[0]); measuring = false; mark("T1"); void cpu0;
  await Promise.all(stores.map((s) => s.close()));
  return { wall, gen_cpu_cores: (cpu.user + cpu.system) / 1e6 / wall, ...cycleCheck, store_retries: notes.retries, ops: summarize(wall) };
}

async function modeMixed() {
  // What a team does, per worker (rates from the code; see README): the dispatcher polls every 1 s plus the time of
  // the call; the retry sweeper runs every 30 s; /pending follows every tool call; the rest is paced by the model.
  const m = cfg.mix; const sc = m.human_scale || 1;
  const n = cfg.workers; const stores = await Promise.all(Array.from({ length: n }, makeStore));
  const board = cfg.board; const agents = Array.from({ length: n }, (_, i) => `${cfg.agent_prefix}${i}`);
  await Promise.all(stores.map((s, i) => s.next(agents[i])));
  const endT = performance.now() + (cfg.warmup_s + cfg.window_s) * 1000;
  measureStart = performance.now() + cfg.warmup_s * 1000;
  let cpuAt = null;
  setTimeout(() => { measuring = true; cpuAt = [process.cpuUsage(), performance.now()]; mark("T0"); }, cfg.warmup_s * 1000);
  let news = 0, shownAcks = 0;
  const nap = (ms) => sleep(Math.max(0, Math.min(ms, endT - performance.now())));
  const poisson = async (meanMs, fn) => {
    for (;;) { await nap(expo(meanMs)); if (performance.now() >= endT) return; await fn(); }
  };
  const timed = async (name, fn) => { const t = performance.now(); try { const b = await fn(); record(name, t, true, b); } catch (e) { record(name, t, false, e.message); } };
  const worker = async (i) => {
    const a = agents[i], s = stores[i];
    await http("GET", `/snapshot?viewer=${q(a)}&boards=${q(board)}`).catch(() => {}); // starts caught up, as after a turn start
    await Promise.all([
      (async () => { await sleep(Math.random() * 1000); while (performance.now() < endT) { await timed("router_poll", async () => { await s.next(a); }); await sleep(1000); } })(),
      (async () => { await nap(Math.random() * m.sweep_ms); while (performance.now() < endT) { await timed("retry_sweep", async () => { await s.sweep(a); }); await nap(m.sweep_ms); } })(),
      poisson(m.tool_call_ms / sc, async () => {
        const t = performance.now();
        try {
          const { body, bytes } = await http("GET", `/pending/${q(a)}`); record("pending", t, true, bytes);
          if (body.notices.length) {
            news += 1;
            await timed("shown", async () => { await http("POST", `/shown/${q(a)}`, { json: { ids: body.notices.map((x) => x.id), lease_token: body.lease_token } }); shownAcks += 1; });
          }
        } catch (e) { record("pending", t, false, e.message); }
      }),
      poisson(m.note_ms / sc, async () => { await postNote(board, a, Math.random() < m.detail_share ? m.detail_bytes : 0); }),
      poisson(m.turn_ms / sc, async () => {
        await timed("snapshot", async () => (await http("GET", `/snapshot?viewer=${q(a)}&boards=${q(board)}`)).bytes);
        await eventCycle(s, a, "turn_");
      }),
      poisson(m.grep_ms / sc, async () => { await timed("grep", async () => (await http("GET", `/board/${q(board)}/grep?viewer=${q(a)}&words=widget&limit=500`)).bytes); }),
      poisson(m.read_ms / sc, async () => { await timed("read", async () => (await http("GET", `/board/${q(board)}/read?viewer=${q(a)}`)).bytes); }),
    ]);
  };
  await Promise.all(agents.map((_, i) => worker(i)));
  const wall = (performance.now() - cpuAt[1]) / 1000;
  const cpu = process.cpuUsage(cpuAt[0]); measuring = false; mark("T1");
  await Promise.all(stores.map((s) => s.close()));
  return { wall, gen_cpu_cores: (cpu.user + cpu.system) / 1e6 / wall, admitted, news, shown_acks: shownAcks, ...cycleCheck,
    store_retries: notes.retries, per_agent: Object.fromEntries(perAgentCycles), ops: summarize(wall) };
}

// ---------------------------------------------------------------- run
const modes = { notes: modeNotes, seed: modeSeed, reads: modeReads, router: modeRouter, idle: modeIdle, mixed: modeMixed };
try {
  const result = await modes[cfg.mode]();
  fs.writeFileSync(cfg.out, JSON.stringify({ ok: true, mode: cfg.mode, run_id: runId, ...result }));
  process.exit(0);
} catch (e) {
  fs.writeFileSync(cfg.out, JSON.stringify({ ok: false, mode: cfg.mode, error: String(e && e.stack || e) }));
  process.exit(1);
}
