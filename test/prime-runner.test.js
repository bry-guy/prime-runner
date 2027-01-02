import test from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import YAML from "yaml";
import { TimeoutError } from "absurd-sdk";
import { createPrimesStore, parseWorkflowSpec } from "../src/primes.js";
import { assertSafeShellTemplate, evaluateWhen, parseDurationSeconds, renderShellTemplate, renderTemplate, shellQuote } from "../src/template.js";
import { drainWorkerFollowUps, FOLLOW_UP_WORKFLOW } from "../src/follow-ups.js";
import { createConsolidationDebouncer, executeWorkflow, stripMachineJsonBlocks } from "../src/workflow.js";
import { createDiscordNotifier, formatRunUrl, parseApprovalCommand, parsePrimeApprovalReply, splitMessage, truncateDiscordReport } from "../src/discord.js";
import { createWorkspacedClient } from "../src/workspaced.js";
import { createApp } from "../src/server.js";

function makeMockCtx({ checkpoints = new Map(), events = new Map(), timeoutEvents = new Set() } = {}) {
  const sleeps = [];
  const heartbeats = [];
  let awaitCalls = 0;
  return {
    taskID: "task-1",
    sleeps,
    heartbeats,
    get awaitCalls() { return awaitCalls; },
    async heartbeat(sec) { heartbeats.push(sec); },
    async step(name, fn) {
      if (checkpoints.has(name)) return checkpoints.get(name);
      const val = await fn();
      checkpoints.set(name, val);
      return val;
    },
    async beginStep(name) {
      if (checkpoints.has(name)) return { name, checkpointName: name, done: true, state: checkpoints.get(name) };
      return { name, checkpointName: name, done: false };
    },
    async completeStep(handle, value) {
      checkpoints.set(handle.checkpointName, value);
      return value;
    },
    async sleepFor(name, sec) {
      if (checkpoints.has(name)) return;
      sleeps.push([name, sec]);
      checkpoints.set(name, true);
    },
    async awaitEvent(eventName) {
      awaitCalls += 1;
      if (timeoutEvents.has(eventName)) throw new TimeoutError("event timed out");
      if (events.has(eventName)) return events.get(eventName);
      const err = new Error("suspended");
      err.name = "SuspendTask";
      throw err;
    },
  };
}

function makeMemoryStore() {
  const runs = new Map();
  const approvals = new Map();
  return {
    runs,
    approvals,
    async recordRun(r) { runs.set(r.runId, { run_id: r.runId, task_id: r.taskId, prime: r.prime, workflow: r.workflow, kind: r.kind, status: "queued", input: r.input || {}, steps: {}, approvals: [] }); },
    async updateRun(runId, patch) {
      const cur = runs.get(runId) || { run_id: runId, steps: {}, approvals: [] };
      if (patch.status) cur.status = patch.status;
      if (patch.steps) cur.steps = patch.steps;
      if (patch.result) cur.result = patch.result;
      if (patch.error) cur.error = patch.error;
      runs.set(runId, cur);
    },
    async recordApproval(a) { approvals.set(`${a.runId}:${a.stepId}`, { run_id: a.runId, step_id: a.stepId, event_name: a.eventName, prompt: a.prompt, status: "pending" }); },
    async resolveApproval(runId, stepId, patch) {
      const a = approvals.get(`${runId}:${stepId}`);
      if (a) Object.assign(a, { status: patch.status, decided_by: patch.decidedBy, note: patch.note });
    },
    async listRuns({ prime } = {}) { return [...runs.values()].filter(r => !prime || r.prime === prime); },
    async getRun(runId) { return runs.get(runId) || null; },
    async pendingApproval(runId) {
      return [...approvals.values()].find(a => a.run_id === runId && a.status === "pending") || null;
    },
  };
}

test("template rendering, safe when expressions, and duration parser", () => {
  const scope = { input: { service: "qbittorrent" }, steps: { diagnose: { ok: true, reply: "OOMKilled pod" } } };
  assert.equal(renderTemplate("Fix {{ input.service }}: {{ steps.diagnose.reply }}", scope), "Fix qbittorrent: OOMKilled pod");
  assert.equal(renderTemplate("{{ input.__proto__ }}", scope), "");
  assert.equal(evaluateWhen("steps.diagnose.ok", scope), true);
  assert.equal(evaluateWhen("!steps.diagnose.ok", scope), false);
  assert.equal(evaluateWhen('steps.diagnose.reply contains "OOMKilled"', scope), true);
  assert.equal(evaluateWhen('input.service == "qbittorrent"', scope), true);
  assert.equal(parseDurationSeconds("5m"), 300);
  assert.equal(parseDurationSeconds("2h"), 7200);
  assert.equal(parseDurationSeconds(45), 45);
});

test("primes store loads both nested directories and flat ConfigMap __ keys", () => {
  const dir = mkdtempSync(path.join(tmpdir(), "pr-primes-"));
  try {
    mkdirSync(path.join(dir, "labrat", "workflows"), { recursive: true });
    writeFileSync(path.join(dir, "labrat", "prime.yaml"), YAML.stringify({
      name: "labrat",
      model: "anthropic/claude-opus-5-5",
      schedule: "0 8,20 * * *",
      timeZone: "America/Los_Angeles",
      roles: ["infra/infra-proposer"],
    }));
    writeFileSync(path.join(dir, "labrat", "brief.md"), "Check cluster.\n");
    writeFileSync(path.join(dir, "labrat", "workflows", "fix-service.yaml"), YAML.stringify({
      name: "fix-service",
      dedupe: "fix:{{ input.service }}",
      steps: [{ id: "diagnose", type: "agent", prompt: "Inspect {{ input.service }}" }],
    }));

    // Flat ConfigMap prime
    writeFileSync(path.join(dir, "watcher__prime.yaml"), YAML.stringify({ name: "watcher", memory: false }));
    writeFileSync(path.join(dir, "watcher__brief.md"), "Watch.\n");
    writeFileSync(path.join(dir, "watcher__workflows__ping.yaml"), YAML.stringify({
      steps: [{ id: "check", type: "run", command: "true" }],
    }));

    const store = createPrimesStore(dir, { checkMs: 0 });
    const all = store.all();
    assert.equal(all.labrat.workflows["fix-service"].dedupe, "fix:{{ input.service }}");
    assert.equal(all.labrat.brief, "Check cluster.\n");
    assert.equal(all.watcher.memory, false);
    assert.equal(all.watcher.workflows.ping.steps[0].type, "run");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("workflow executes diagnose -> ask -> role -> wait -> verify -> consolidate and checkpoints across replay", async () => {
  const dir = mkdtempSync(path.join(tmpdir(), "pr-wf-"));
  try {
    mkdirSync(path.join(dir, "labrat", "workflows"), { recursive: true });
    writeFileSync(path.join(dir, "labrat", "prime.yaml"), YAML.stringify({
      name: "labrat",
      model: "anthropic/claude-opus-5-5",
      roles: ["infra/infra-proposer"],
    }));
    writeFileSync(path.join(dir, "labrat", "workflows", "fix-service.yaml"), YAML.stringify({
      name: "fix-service",
      steps: [
        { id: "diagnose", type: "agent", prompt: "Diagnose {{ input.service }}" },
        { id: "approve", type: "ask", prompt: "Approve PR for {{ input.service }}? {{ steps.diagnose.reply }}", timeout: "1h" },
        { id: "propose", type: "role", role: "infra/infra-proposer", prompt: "Fix {{ input.service }}" },
        { id: "wait_sync", type: "wait", command: "kubectl get deploy {{ input.service }}", interval: "30s", maxAttempts: 3 },
        { id: "verify", type: "agent", prompt: "Verify {{ input.service }} and write memory_note" },
        { id: "consolidate", type: "consolidate" },
      ],
    }));
    const primes = createPrimesStore(dir, { checkMs: 0 });
    const store = makeMemoryStore();
    await store.recordRun({ runId: "run_1", taskId: "task-1", prime: "labrat", workflow: "fix-service", kind: "workflow" });

    const calls = [];
    let waitCount = 0;
    const workspaced = {
      async runAgentTurn(args) { calls.push(["agent", args.prompt]); return { ok: true, reply: `done:${args.prompt}` }; },
      async runRoleTurn(args) { calls.push(["role", args.role, args.prompt]); return { ok: true, reply: "PR #99 opened" }; },
      async runCommand(args) {
        waitCount += 1;
        calls.push(["run", args.command, waitCount]);
        return { ok: waitCount >= 2, exitCode: waitCount >= 2 ? 0 : 1, output: waitCount >= 2 ? "Synced" : "Progressing" };
      },
      async consolidateMemory(name) { calls.push(["consolidate", name]); return { consolidated: 1, committed: true }; },
    };
    const notifications = [];
    const notifier = {
      async sendApproval(a) { notifications.push(a); },
      async sendReport(r) { notifications.push(r); },
    };

    const checkpoints = new Map();
    const events = new Map();

    // First attempt suspends at `ask`.
    const ctx1 = makeMockCtx({ checkpoints, events });
    await assert.rejects(
      () => executeWorkflow({ runId: "run_1", prime: "labrat", workflow: "fix-service", input: { service: "qbittorrent" } }, ctx1, { primes, workspaced, store, notifier }),
      err => err.name === "SuspendTask",
    );
    assert.equal(notifications.length, 1);
    assert.equal(store.runs.get("run_1").status, "waiting_approval");
    assert.equal(calls.filter(c => c[0] === "agent").length, 1);

    // Emit approval and replay with same checkpoints: diagnose must NOT re-run!
    events.set("approval:run_1:approve", { approved: true, by: "bryan", note: "lgtm" });
    const ctx2 = makeMockCtx({ checkpoints, events });
    const res = await executeWorkflow({ runId: "run_1", prime: "labrat", workflow: "fix-service", input: { service: "qbittorrent" } }, ctx2, { primes, workspaced, store, notifier });

    assert.equal(res.status, "completed");
    assert.equal(calls.filter(c => c[0] === "agent").length, 2, "diagnose cached, verify ran once");
    assert.deepEqual(calls.find(c => c[0] === "role"), ["role", "infra/infra-proposer", "Fix qbittorrent"]);
    assert.deepEqual(ctx2.sleeps, [["wait_sync:sleep:1", 30]]);
    assert.ok(calls.some(c => c[0] === "consolidate" && c[1] === "labrat"));
    assert.equal(store.runs.get("run_1").status, "completed");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("ask timeout is checkpointed once via beginStep/completeStep and never re-arms on later sleep (Absurd #96)", async () => {
  const dir = mkdtempSync(path.join(tmpdir(), "pr-96-"));
  try {
    mkdirSync(path.join(dir, "labrat", "workflows"), { recursive: true });
    writeFileSync(path.join(dir, "labrat", "prime.yaml"), YAML.stringify({ name: "labrat" }));
    writeFileSync(path.join(dir, "labrat", "workflows", "timeout-flow.yaml"), YAML.stringify({
      name: "timeout-flow",
      steps: [
        { id: "approve", type: "ask", prompt: "Proceed?", timeout: "10s", abortOnReject: false },
        { id: "cooldown", type: "sleep", duration: "15s" },
        { id: "after", type: "run", command: "echo done" },
      ],
    }));
    const primes = createPrimesStore(dir, { checkMs: 0 });
    const store = makeMemoryStore();
    await store.recordRun({ runId: "run_96", taskId: "task-1", prime: "labrat", workflow: "timeout-flow" });
    const workspaced = { async runCommand() { return { ok: true, exitCode: 0, output: "done" }; } };
    const checkpoints = new Map();
    const timeoutEvents = new Set(["approval:run_96:approve"]);

    // Run 1: times out, checkpoints outcome, runs cooldown + after.
    const ctx1 = makeMockCtx({ checkpoints, timeoutEvents });
    const out1 = await executeWorkflow({ runId: "run_96", prime: "labrat", workflow: "timeout-flow" }, ctx1, { primes, workspaced, store });
    assert.equal(out1.status, "completed");
    assert.equal(out1.steps.approve.timedOut, true);
    assert.equal(ctx1.awaitCalls, 1);

    // Replay with the same checkpoints: awaitEvent must NOT be called again!
    const ctx2 = makeMockCtx({ checkpoints, timeoutEvents });
    const out2 = await executeWorkflow({ runId: "run_96", prime: "labrat", workflow: "timeout-flow" }, ctx2, { primes, workspaced, store });
    assert.equal(out2.status, "completed");
    assert.equal(ctx2.awaitCalls, 0, "timed-out ask must not re-arm on replay");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("role step fails closed when prime.yaml does not list that role", async () => {
  const dir = mkdtempSync(path.join(tmpdir(), "pr-role-"));
  try {
    mkdirSync(path.join(dir, "labrat", "workflows"), { recursive: true });
    writeFileSync(path.join(dir, "labrat", "prime.yaml"), YAML.stringify({ name: "labrat", roles: [] }));
    writeFileSync(path.join(dir, "labrat", "workflows", "bad.yaml"), YAML.stringify({
      steps: [{ id: "escalate", type: "role", role: "infra/infra-proposer", prompt: "nope" }],
    }));
    const primes = createPrimesStore(dir, { checkMs: 0 });
    const ctx = makeMockCtx();
    await assert.rejects(
      () => executeWorkflow({ runId: "run_x", prime: "labrat", workflow: "bad" }, ctx, { primes, workspaced: {}, store: makeMemoryStore() }),
      /not allowed to invoke role infra\/infra-proposer/,
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("HTTP API lists primes, spawns deduped workflows, approves runs, and proxies memory", async () => {
  const dir = mkdtempSync(path.join(tmpdir(), "pr-api-"));
  try {
    mkdirSync(path.join(dir, "labrat", "workflows"), { recursive: true });
    writeFileSync(path.join(dir, "labrat", "prime.yaml"), YAML.stringify({ name: "labrat", model: "anthropic/claude-opus-5-5" }));
    writeFileSync(path.join(dir, "labrat", "workflows", "fix-service.yaml"), YAML.stringify({
      name: "fix-service",
      dedupe: "fix:{{ input.service }}",
      steps: [{ id: "diagnose", type: "agent", prompt: "hi" }],
    }));
    const primes = createPrimesStore(dir, { checkMs: 0 });
    const store = makeMemoryStore();
    const spawnedKeys = new Set();
    const emitted = [];
    const absurd = {
      async spawn(_task, _params, opts) {
        if (opts.idempotencyKey && spawnedKeys.has(opts.idempotencyKey)) return { taskID: "t-existing", created: false };
        if (opts.idempotencyKey) spawnedKeys.add(opts.idempotencyKey);
        return { taskID: `t-${spawnedKeys.size}`, created: true };
      },
      async emitEvent(name, payload) { emitted.push([name, payload]); },
      async cancelTask() {},
    };
    const workspaced = {
      async getMemory() { return { configured: true, core: "# Core", topics: [{ slug: "storage", summary: "PVCs" }], inboxCount: 0 }; },
      async getMemoryTopic(_p, slug) { return { status: 200, body: { slug, content: "Details" } }; },
      async consolidateMemory() { return { consolidated: 0, committed: false }; },
    };
    const { app } = createApp({ primes, absurd, store, workspaced });

    const pRes = await app.request("/v1/primes");
    assert.equal(pRes.status, 200);
    assert.equal((await pRes.json()).primes[0].name, "labrat");

    const r1 = await app.request("/v1/workflows/labrat/fix-service/run", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ input: { service: "qbittorrent" } }),
    });
    assert.equal(r1.status, 202);
    const { runId } = await r1.json();

    // Same dedupe key returns 200 created=false.
    const r2 = await app.request("/v1/workflows/labrat/fix-service/run", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ input: { service: "qbittorrent" } }),
    });
    assert.equal(r2.status, 200);
    assert.equal((await r2.json()).created, false);

    // Record pending approval and approve via HTTP API.
    await store.recordApproval({ runId, stepId: "approve", eventName: `approval:${runId}:approve`, prompt: "OK?" });
    const appRes = await app.request(`/v1/runs/${runId}/approve`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ by: "bryan", note: "ship it" }),
    });
    assert.equal(appRes.status, 200);
    assert.deepEqual(emitted, [[`approval:${runId}:approve`, { approved: true, by: "bryan", note: "ship it" }]]);

    const memRes = await app.request("/v1/primes/labrat/memory");
    assert.equal((await memRes.json()).core, "# Core");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("discord approval command parser and consolidation debouncer", async () => {
  assert.deepEqual(parseApprovalCommand("approve run_abc123 go ahead"), { approved: true, runId: "run_abc123", note: "go ahead" });
  assert.deepEqual(parseApprovalCommand("REJECT run_abc123"), { approved: false, runId: "run_abc123", note: "" });
  assert.equal(parseApprovalCommand("hello world"), null);

  assert.deepEqual(parsePrimeApprovalReply("yes"), { approved: true, note: "" });
  assert.deepEqual(parsePrimeApprovalReply("No!"), { approved: false, note: "" });
  assert.deepEqual(parsePrimeApprovalReply("approve ship it"), { approved: true, note: "ship it" });
  assert.equal(parsePrimeApprovalReply("no, wait why did it OOM?"), null);

  const fenced = "```js\n" + "const x = 1;\n".repeat(12) + "```";
  const parts = splitMessage(fenced, 80);
  assert.ok(parts.length > 1);
  assert.ok(parts[0].endsWith("\n```"));
  assert.ok(parts[1].startsWith("```js\n"));

  let count = 0;
  const debouncer = createConsolidationDebouncer({
    workspaced: { async consolidateMemory() { count += 1; } },
    delayMs: 25,
    log: () => {},
  });
  debouncer.trigger("labrat");
  debouncer.trigger("labrat");
  debouncer.trigger("labrat");
  await new Promise(r => setTimeout(r, 70));
  assert.equal(count, 1, "burst coalesces into one consolidation");
  debouncer.clear();
});

test("discord guild mode auto-creates category/channel/webhook, posts as prime, and routes approvals vs chat", async () => {
  const channels = [];
  const webhooks = new Map();
  const calls = [];
  let nextId = 100;
  const fetchImpl = async (url, init = {}) => {
    const u = String(url).replace("https://discord.com/api/v10", "");
    const method = init.method || "GET";
    const body = init.body ? JSON.parse(init.body) : null;
    calls.push({ method, path: u, body, auth: init.headers?.authorization || null });
    if (method === "GET" && u === "/guilds/g1/channels") return new Response(JSON.stringify(channels), { status: 200 });
    if (method === "POST" && u === "/guilds/g1/channels") {
      const ch = { id: `ch_${++nextId}`, ...body };
      channels.push(ch);
      return new Response(JSON.stringify(ch), { status: 200 });
    }
    if (method === "GET" && /^\/channels\/([^/]+)\/webhooks$/.test(u)) {
      const id = u.split("/")[2];
      return new Response(JSON.stringify(webhooks.get(id) || []), { status: 200 });
    }
    if (method === "POST" && /^\/channels\/([^/]+)\/webhooks$/.test(u)) {
      const id = u.split("/")[2];
      const wh = { id: `wh_${++nextId}`, token: `tok_${nextId}`, name: body.name };
      webhooks.set(id, [...(webhooks.get(id) || []), wh]);
      return new Response(JSON.stringify(wh), { status: 200 });
    }
    return new Response(JSON.stringify({ ok: true }), { status: 200 });
  };

  const primesMap = { labrat: { name: "labrat", displayName: "Labrat", description: "Cluster watch" } };
  const primes = { all: () => primesMap, get: n => primesMap[n] || null };
  let pending = { run_id: "run_42", step_id: "approve" };
  const decisions = [];
  const chats = [];

  const discord = createDiscordNotifier({
    token: "bot-tok",
    ownerUserId: "u_owner",
    guildId: "g1",
    publicUrl: "https://pi.bry-guy.net",
    primes,
    pendingApprovalForPrime: async p => (p === "labrat" ? pending : null),
    onDecision: async d => { decisions.push(d); pending = null; return true; },
    onChat: async req => {
      chats.push(req.text);
      await req.onDelivered?.();
      return { ok: true, reply: "All pods healthy." };
    },
    fetchImpl,
    log: () => {},
  });

  await discord.syncChannels();
  // Second sync is idempotent (no duplicate category or channel).
  await discord.syncChannels();
  assert.equal(channels.length, 2);
  assert.equal(channels[0].name, "Primes");
  assert.equal(channels[0].type, 4);
  assert.equal(channels[1].name, "labrat");
  assert.equal(channels[1].parent_id, channels[0].id);

  await discord.sendReport({ prime: "labrat", workflow: "__brief__", runId: "run_1", text: "Everything green." });
  const whPosts = () => calls.filter(c => c.path.startsWith("/webhooks/"));
  assert.equal(whPosts().length, 1);
  assert.equal(whPosts()[0].body.username, "Labrat");
  assert.equal(whPosts()[0].auth, null);

  // Non-owner message is ignored.
  await discord.handleMessage({ id: "m0", channel_id: channels[1].id, author: { id: "u_other" }, content: "yes" });
  assert.equal(decisions.length, 0);

  // Chat question while approval is pending still routes to onChat.
  await discord.handleMessage({ id: "m1", channel_id: channels[1].id, author: { id: "u_owner" }, content: "no, wait why did it OOM?" });
  assert.deepEqual(chats, ["no, wait why did it OOM?"]);
  assert.equal(decisions.length, 0);
  assert.ok(calls.some(c => c.method === "PUT" && c.path.includes(`/messages/m1/reactions/`)));
  assert.equal(whPosts().at(-1).body.content, "All pods healthy.");

  // Short "yes" resolves the pending approval for labrat.
  await discord.handleMessage({ id: "m2", channel_id: channels[1].id, author: { id: "u_owner" }, content: "yes" });
  assert.deepEqual(decisions, [{ runId: "run_42", approved: true, note: "", by: "discord:u_owner" }]);
});

test("workspaced sendConversationMessage reuses existing prime conversation and returns new reply", async () => {
  let records = [{ id: "a0", role: "assistant", text: "Old reply" }];
  let delivered = null;
  let polls = 0;
  const fetchImpl = async (url, init = {}) => {
    const u = String(url).replace("http://ws", "");
    const method = init.method || "GET";
    if (method === "GET" && u === "/v1/workspaces") {
      return new Response(JSON.stringify({ workspaces: [{ name: "labrat", repository: "project:labrat", grant: "labrat", provider: "openshell" }] }), { status: 200 });
    }
    if (method === "POST" && u === "/v1/workspaces/labrat/wake") return new Response("{}", { status: 200 });
    if (method === "GET" && u === "/v1/workspaces/labrat/api/health") return new Response("{}", { status: 200 });
    if (method === "GET" && u === "/v1/workspaces/labrat/api/state") {
      return new Response(JSON.stringify({ projects: [{ id: "pp-labrat", sessions: [{ id: "sess_conv", name: "labrat" }] }] }), { status: 200 });
    }
    if (method === "POST" && u === "/v1/workspaces/labrat/api/sessions/sess_conv/message") {
      records = [...records, { id: "u1", role: "user", text: "status?" }];
      return new Response("{}", { status: 200 });
    }
    if (method === "GET" && u === "/v1/workspaces/labrat/api/sessions/sess_conv/transcript") {
      polls += 1;
      if (polls === 2) return new Response(JSON.stringify({ streaming: true, records }), { status: 200 });
      if (polls >= 3) {
        records = [...records, { id: "a1", role: "assistant", text: "Cluster looks healthy." }];
        return new Response(JSON.stringify({ streaming: false, records }), { status: 200 });
      }
      return new Response(JSON.stringify({ streaming: false, records }), { status: 200 });
    }
    return new Response("not found", { status: 404 });
  };

  const ws = createWorkspacedClient({ baseUrl: "http://ws", fetchImpl, turnPollMs: 5 });
  const out = await ws.sendConversationMessage({
    project: "labrat",
    grant: "labrat",
    agent: "labrat",
    text: "status?",
    clientMessageId: "discord:m1",
    onDelivered: info => { delivered = info; },
  });
  assert.deepEqual(delivered, { workspace: "labrat", sessionId: "sess_conv" });
  assert.equal(out.sessionId, "sess_conv");
  assert.equal(out.ok, true);
  assert.equal(out.reply, "Cluster looks healthy.");
});

test("shell template escaping quotes untrusted input and rejects quoted interpolations", async () => {
  assert.equal(shellQuote("a'b; $(rm -rf /)"), "'a'\\''b; $(rm -rf /)'");
  assert.equal(
    renderShellTemplate("kubectl -n {{ input.ns }} get pod {{ input.pod }}", {
      input: { ns: "acq; id", pod: "qbit'$(whoami)" },
    }),
    "kubectl -n 'acq; id' get pod 'qbit'\\''$(whoami)'",
  );
  assert.equal(
    renderShellTemplate('curl -sfS -H "Authorization: Bearer $TOKEN" "$URL/x"', {}),
    'curl -sfS -H "Authorization: Bearer $TOKEN" "$URL/x"',
  );
  assert.throws(() => assertSafeShellTemplate('echo "{{ input.msg }}"'), /must not wrap/);
  assert.throws(() => assertSafeShellTemplate("echo '{{ input.msg }}'"), /must not wrap/);
  assert.throws(
    () => parseWorkflowSpec({ name: "bad", steps: [{ id: "s1", type: "run", command: 'echo "{{ input.x }}"' }] }, "bad"),
    /must not wrap/,
  );
  assert.throws(
    () => parseWorkflowSpec({ name: "badw", steps: [{ id: "w1", type: "wait", command: "test '{{ input.x }}' = ok" }] }, "badw"),
    /must not wrap/,
  );

  const ran = [];
  const primes = {
    get: name => name === "labrat" ? {
      name: "labrat",
      grant: "labrat",
      model: "anthropic/claude-opus-5-5",
      memory: false,
      roles: [],
      workflows: {
        check: parseWorkflowSpec({
          name: "check",
          steps: [{ id: "cmd", type: "run", command: "echo {{ input.target }}" }],
        }, "check"),
      },
    } : null,
  };
  const workspaced = {
    async runCommand(req) { ran.push(req.command); return { ok: true, exitCode: 0, output: "ok" }; },
  };
  await executeWorkflow(
    { runId: "run_esc", prime: "labrat", workflow: "check", input: { target: "svc; touch /tmp/pwn" } },
    makeMockCtx(),
    { primes, workspaced, store: makeMemoryStore() },
  );
  assert.deepEqual(ran, ["echo 'svc; touch /tmp/pwn'"]);
});

test("server bearer auth guards /v1/* while leaving /healthz open", async () => {
  const primes = { all: () => ({}), get: () => null, error: () => null };
  const store = makeMemoryStore();
  const absurd = {
    async spawn() { return { taskID: "t1", created: true }; },
    async cancelTask() {},
  };
  const { app } = createApp({ primes, absurd, store, workspaced: {}, token: "secret-token-123" });

  assert.equal((await app.request("/healthz")).status, 200);
  assert.equal((await app.request("/v1/primes")).status, 401);
  assert.equal((await app.request("/v1/primes", { headers: { authorization: "Bearer wrong" } })).status, 401);
  assert.equal((await app.request("/v1/primes", { headers: { authorization: "secret-token-123" } })).status, 401);
  assert.equal((await app.request("/v1/primes", { headers: { authorization: "Bearer secret-token-123" } })).status, 200);
});

test("scoped commentTriggerToken only allows POST /v1/workflows/:prime/handle-comment/run", async () => {
  const wf = { name: "handle-comment", description: "Handle inline comment", dedupe: "comment-{{ input.comment_id }}", steps: [] };
  const techWriter = {
    name: "tech-writer",
    description: "Tech Writer",
    model: "tier/main",
    memory: true,
    roles: [],
    brief: "",
    workflows: { "handle-comment": wf, "sync-docs": { name: "sync-docs", description: "", dedupe: null, steps: [] } },
  };
  const primes = {
    all: () => ({ "tech-writer": techWriter }),
    get: name => (name === "tech-writer" ? techWriter : null),
    error: () => null,
  };
  const store = makeMemoryStore();
  const absurd = {
    async spawn() { return { taskID: "t_comment_1", created: true }; },
    async cancelTask() {},
  };
  const { app } = createApp({
    primes,
    absurd,
    store,
    workspaced: {},
    token: "master-secret",
    commentTriggerToken: "comment-scoped-secret",
  });

  const scopedHdr = { authorization: "Bearer comment-scoped-secret", "content-type": "application/json" };
  const masterHdr = { authorization: "Bearer master-secret", "content-type": "application/json" };

  // Allowed: POST /v1/workflows/:prime/handle-comment/run
  const okRes = await app.request("/v1/workflows/tech-writer/handle-comment/run", {
    method: "POST",
    headers: scopedHdr,
    body: JSON.stringify({ input: { comment_id: 42, host: "docs.bry-guy.net", path: "/private/index.md" } }),
  });
  assert.equal(okRes.status, 202);

  // Forbidden: other workflows, direct prime runs, asks/decisions, and GET endpoints
  assert.equal((await app.request("/v1/workflows/tech-writer/sync-docs/run", { method: "POST", headers: scopedHdr, body: "{}" })).status, 403);
  assert.equal((await app.request("/v1/primes/tech-writer/run", { method: "POST", headers: scopedHdr, body: "{}" })).status, 403);
  assert.equal((await app.request("/v1/asks/ask-1/decide", { method: "POST", headers: scopedHdr, body: JSON.stringify({ approved: true }) })).status, 403);
  assert.equal((await app.request("/v1/primes", { headers: scopedHdr })).status, 403);

  // Bad token still gets 401; master token keeps full access
  assert.equal((await app.request("/v1/workflows/tech-writer/handle-comment/run", { method: "POST", headers: { authorization: "Bearer nope" } })).status, 401);
  assert.equal((await app.request("/v1/primes", { headers: masterHdr })).status, 200);
});

test("built-in __follow_up__ workflow sleeps, runs agent with followUpDepth, drains follow-ups, reports, and consolidates", async () => {
  const events = [];
  const primes = {
    get: name => name === "labrat" ? {
      name: "labrat",
      grant: "labrat",
      model: "anthropic/claude-opus-5-5",
      memory: true,
      roles: [],
      brief: "Check cluster.",
      workflows: {},
    } : null,
  };
  const workspaced = {
    async runAgentTurn(req) {
      events.push({ type: "agent", prompt: req.prompt, followUpDepth: req.followUpDepth });
      return { workspace: "labrat", sessionId: "s_fu", reply: "Pod recovered.", ok: true, error: null };
    },
    async consolidateMemory(name) {
      events.push({ type: "consolidate", name });
      return { ok: true };
    },
  };
  const notifier = {
    async sendReport(rep) { events.push({ type: "report", ...rep }); },
  };
  const onFollowUps = async info => {
    events.push({ type: "drain", prime: info.prime.name, workspace: info.workspace, depth: info.depth });
    return { drained: 0 };
  };
  const ctx = makeMockCtx();
  const store = makeMemoryStore();

  const res = await executeWorkflow(
    {
      runId: "run_fu1",
      prime: "labrat",
      workflow: FOLLOW_UP_WORKFLOW,
      input: { requestId: "req-1", delaySeconds: 900, due: "2026-12-23T10:00:00Z", note: "Recheck qbit pod", depth: 2 },
    },
    ctx,
    { primes, workspaced, store, notifier, onFollowUps },
  );

  assert.equal(res.status, "completed");
  assert.deepEqual(ctx.sleeps, [["wait", 900]]);
  assert.deepEqual(events, [
    { type: "agent", prompt: "Recheck qbit pod", followUpDepth: 2 },
    { type: "drain", prime: "labrat", workspace: "labrat", depth: 2 },
    { type: "report", prime: "labrat", workflow: FOLLOW_UP_WORKFLOW, runId: "run_fu1", text: "Pod recovered." },
    { type: "consolidate", name: "labrat" },
  ]);
});

test("drainWorkerFollowUps schedules, clamps due time, enforces limits, cancels, and acks with run ids", async () => {
  const nowMs = Date.parse("2026-12-23T08:00:00.000Z");
  const prime = { name: "labrat", grant: "labrat", model: "anthropic/claude-opus-5-5", memory: true, roles: [], workflows: {} };
  const store = makeMemoryStore();
  let taskSeq = 0;
  const cancelledTasks = [];
  const absurd = {
    async spawn(_name, _params, opts) {
      taskSeq += 1;
      return { taskID: `task_${taskSeq}`, created: true, opts };
    },
    async cancelTask(taskId) { cancelledTasks.push(taskId); },
  };
  const { spawnWorkflow, cancelRun } = createApp({
    primes: { all: () => ({ labrat: prime }), get: n => (n === "labrat" ? prime : null), error: () => null },
    absurd,
    store,
    workspaced: {},
  });

  const acks = [];
  let workerRequests = [
    { id: "r1", due: "2026-12-23T08:02:00.000Z", note: "Check pod soon" },
    { id: "r2", due: "2026-12-23T09:00:00.000Z", note: "Check pod later" },
    { id: "r_empty", due: "2026-12-23T09:00:00.000Z", note: "   " },
    { id: "r_far", due: "2027-03-01T00:00:00.000Z", note: "Too far" },
  ];
  const workspaced = {
    async getFollowUps() { return { unavailable: false, requests: workerRequests }; },
    async ackFollowUps(_ws, payload) { acks.push(payload); return { ok: true }; },
  };

  const first = await drainWorkerFollowUps({
    prime,
    workspace: "labrat",
    depth: 0,
    workspaced,
    store,
    spawnWorkflow,
    cancelRun,
    now: () => nowMs,
  });

  assert.equal(first.drained, 4);
  assert.equal(first.scheduled.length, 2);
  assert.equal(first.scheduled[0].due, "2026-12-23T08:10:00.000Z");
  assert.equal(first.scheduled[1].due, "2026-12-23T09:00:00.000Z");
  assert.equal(first.refused.length, 2);
  assert.deepEqual(acks[0].ids, ["r1", "r2", "r_empty", "r_far"]);
  assert.equal(acks[0].pending.length, 2);
  assert.equal(acks[0].pending[0].id, first.scheduled[0].runId);

  const firstRunId = first.scheduled[0].runId;
  workerRequests = [{ id: "c1", cancel: firstRunId }];
  const second = await drainWorkerFollowUps({
    prime,
    workspace: "labrat",
    depth: 0,
    workspaced,
    store,
    spawnWorkflow,
    cancelRun,
    now: () => nowMs,
  });
  assert.deepEqual(second.cancelled, [firstRunId]);
  assert.deepEqual(cancelledTasks, ["task_1"]);
  assert.equal(acks[1].pending.length, 1);
  assert.equal(acks[1].pending[0].id, first.scheduled[1].runId);

  workerRequests = [{ id: "r_chain", due: "2026-12-23T09:30:00.000Z", note: "Too deep" }];
  const third = await drainWorkerFollowUps({
    prime,
    workspace: "labrat",
    depth: 3,
    workspaced,
    store,
    spawnWorkflow,
    cancelRun,
    now: () => nowMs,
  });
  assert.equal(third.scheduled.length, 0);
  assert.equal(third.refused.length, 1);
  assert.match(third.refused[0].reason, /chain limit/);
});

test("workspaced client passes followUpDepth on session create and drains follow-up routes", async () => {
  const seen = [];
  const fetchImpl = async (url, init = {}) => {
    const u = String(url).replace("http://ws", "");
    const method = init.method || "GET";
    const body = init.body ? JSON.parse(init.body) : null;
    seen.push({ method, u, body });
    if (method === "GET" && u === "/v1/workspaces") {
      return new Response(JSON.stringify({ workspaces: [{ name: "labrat", repository: "project:labrat", grant: "labrat", provider: "openshell" }] }), { status: 200 });
    }
    if (method === "POST" && u === "/v1/workspaces/labrat/wake") return new Response("{}", { status: 200 });
    if (method === "GET" && u === "/v1/workspaces/labrat/api/health") return new Response("{}", { status: 200 });
    if (method === "POST" && u === "/v1/workspaces/labrat/api/projects/pp-labrat/sessions") {
      return new Response(JSON.stringify({ id: "sess_1" }), { status: 200 });
    }
    if (method === "POST" && u === "/v1/workspaces/labrat/api/sessions/sess_1/message") return new Response("{}", { status: 200 });
    if (method === "GET" && u === "/v1/workspaces/labrat/api/sessions/sess_1/transcript") {
      return new Response(JSON.stringify({ streaming: false, records: [{ role: "assistant", text: "Done" }] }), { status: 200 });
    }
    if (method === "GET" && u === "/v1/workspaces/labrat/api/follow-ups") {
      return new Response(JSON.stringify({ requests: [{ id: "req1", due: "2026-12-23T10:00:00Z", note: "check" }] }), { status: 200 });
    }
    if (method === "POST" && u === "/v1/workspaces/labrat/api/follow-ups/ack") {
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    }
    return new Response("not found", { status: 404 });
  };

  const ws = createWorkspacedClient({ baseUrl: "http://ws", fetchImpl, turnPollMs: 5 });
  await ws.runAgentTurn({ project: "labrat", grant: "labrat", agent: "labrat", prompt: "hi", followUpDepth: 1 });
  const created = seen.find(s => s.u.endsWith("/sessions"));
  assert.equal(created.body.followUpDepth, 1);

  const got = await ws.getFollowUps("labrat");
  assert.equal(got.unavailable, false);
  assert.equal(got.requests.length, 1);
  await ws.ackFollowUps("labrat", { ids: ["req1"], pending: [], refused: [] });
  assert.ok(seen.some(s => s.method === "POST" && s.u.endsWith("/api/follow-ups/ack")));
});

test("discord run links support PRIME_UI_URL_TEMPLATE and fall back to PI_WEB_PUBLIC_URL", async () => {
  assert.equal(formatRunUrl({ publicUrl: "https://pi.bry-guy.net/", prime: "labrat", runId: "run_1" }), "https://pi.bry-guy.net/?prime=labrat&run=run_1");
  assert.equal(
    formatRunUrl({ urlTemplate: "https://pi-roam.bry-guy.net/primes/{prime}?run={run}", publicUrl: "https://pi.bry-guy.net", prime: "labrat", runId: "run_1" }),
    "https://pi-roam.bry-guy.net/primes/labrat?run=run_1",
  );
  assert.equal(formatRunUrl({ prime: "labrat", runId: "run_1" }), "");

  const sent = [];
  const fetchImpl = async (url, init = {}) => {
    const u = String(url);
    if (u.endsWith("/users/@me/channels")) return new Response(JSON.stringify({ id: "dm_1" }), { status: 200 });
    if (u.endsWith("/channels/dm_1/messages")) {
      sent.push(JSON.parse(init.body).content);
      return new Response(JSON.stringify({ id: "m_1" }), { status: 200 });
    }
    return new Response("{}", { status: 200 });
  };

  const notifier = createDiscordNotifier({
    token: "tok",
    ownerUserId: "u1",
    publicUrl: "https://pi.bry-guy.net",
    urlTemplate: "https://pi-roam.bry-guy.net/?prime={prime}&run={run}",
    fetchImpl,
    WebSocketImpl: null,
    log: () => {},
  });
  await notifier.sendReport({ prime: "labrat", workflow: "__brief__", runId: "run_99", text: "All green" });
  await notifier.sendApproval({ prime: "labrat", workflow: "fix", runId: "run_99", stepId: "gate", prompt: "Restart?" });
  assert.match(sent[0], /<https:\/\/pi-roam\.bry-guy\.net\/\?prime=labrat&run=run_99>/);
  assert.match(sent[1], /UI: <https:\/\/pi-roam\.bry-guy\.net\/\?prime=labrat&run=run_99>/);
});

test("consolidate_model precedence resolves step > prime > env default > prime.model", async () => {
  const dir = mkdtempSync(path.join(tmpdir(), "prime-runner-consolidate-model-"));
  try {
    mkdirSync(path.join(dir, "labrat", "workflows"), { recursive: true });
    mkdirSync(path.join(dir, "plain"), { recursive: true });
    writeFileSync(path.join(dir, "labrat", "prime.yaml"), [
      "name: labrat",
      "model: anthropic/claude-opus-5-5",
      "consolidate_model: tier/notary",
      "memory: true",
    ].join("\n"));
    writeFileSync(path.join(dir, "plain", "prime.yaml"), [
      "name: plain",
      "model: anthropic/claude-opus-5-5",
      "memory: true",
    ].join("\n"));
    const primes = createPrimesStore(dir);
    primes.reload();
    assert.equal(primes.get("labrat").consolidateModel, "tier/notary");
    assert.equal(primes.get("plain").consolidateModel, null);

    const seenModels = [];
    const workspaced = {
      async runAgentTurn() { return { workspace: "w", sessionId: "s", reply: "ok", ok: true }; },
      async consolidateMemory(name, opts) { seenModels.push([name, opts.model]); return { consolidated: 1 }; },
    };
    const store = makeMemoryStore();

    await executeWorkflow(
      { runId: "run_cm1", prime: "labrat", workflow: "__brief__" },
      makeMockCtx(),
      { primes, workspaced, store, defaultConsolidateModel: "tier/subagent" },
    );
    await executeWorkflow(
      { runId: "run_cm2", prime: "plain", workflow: "__brief__" },
      makeMockCtx(),
      { primes, workspaced, store, defaultConsolidateModel: "tier/notary" },
    );
    await executeWorkflow(
      { runId: "run_cm3", prime: "plain", workflow: "__brief__" },
      makeMockCtx(),
      { primes, workspaced, store },
    );
    assert.deepEqual(seenModels, [
      ["labrat", "tier/notary"],
      ["plain", "tier/notary"],
      ["plain", "anthropic/claude-opus-5-5"],
    ]);

    const { app } = createApp({
      primes,
      absurd: {},
      store,
      workspaced,
      defaultConsolidateModel: "tier/notary",
    });
    const res1 = await app.request("/v1/primes/plain/consolidate", { method: "POST" });
    assert.equal(res1.status, 200);
    const res2 = await app.request("/v1/primes/labrat/consolidate", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ model: "google-ai-ultra/gemini-4-hydrogen" }),
    });
    assert.equal(res2.status, 200);
    assert.deepEqual(seenModels.slice(-2), [
      ["plain", "tier/notary"],
      ["labrat", "google-ai-ultra/gemini-4-hydrogen"],
    ]);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("stripMachineJsonBlocks strips secretary decisions JSON and keeps normal code blocks", () => {
  const reply = [
    "Needs you:",
    "- pi-web: merge #132?",
    "",
    "```json",
    '{"decisions":[{"sessionId":"s1","action":"escalate","reason":"deploys"}]}',
    "```",
  ].join("\n");
  assert.equal(stripMachineJsonBlocks(reply), "Needs you:\n- pi-web: merge #132?");

  const withCode = "Summary:\n```json\n{\"status\":\"ok\"}\n```";
  assert.equal(stripMachineJsonBlocks(withCode), withCode);
});

test("notify workflow posts cleaned report to prime conversation and Discord while keeping raw JSON in run steps", async () => {
  const dir = mkdtempSync(path.join(tmpdir(), "prime-runner-sec-note-"));
  try {
    mkdirSync(path.join(dir, "secretary", "workflows"), { recursive: true });
    writeFileSync(path.join(dir, "secretary", "prime.yaml"), "name: secretary\nmodel: tier/main\nmemory: false\n");
    writeFileSync(path.join(dir, "secretary", "workflows", "triage.yaml"), [
      "name: triage",
      "steps:",
      "  - id: triage",
      "    type: agent",
      "    notify: true",
      "    prompt: Triage inbox.",
    ].join("\n"));

    const primes = createPrimesStore(dir);
    primes.reload();
    const rawReply = "Needs you:\n- pi-web: merge #132?\n\n```json\n{\"decisions\":[{\"sessionId\":\"s1\",\"action\":\"escalate\"}]}\n```";
    const notes = [];
    const discordReports = [];
    const conversations = new Map();
    const store = {
      ...makeMemoryStore(),
      async getConversation(p) { return conversations.get(p) || null; },
      async setConversation(p, id) { conversations.set(p, id); },
    };
    const workspaced = {
      async runAgentTurn() { return { workspace: "secretary", sessionId: "run-s1", reply: rawReply, ok: true }; },
      async postConversationNote(args) { notes.push(args); return { workspace: "secretary", sessionId: "conv-sec-1" }; },
    };
    const notifier = {
      async sendReport(rep) { discordReports.push(rep); },
      async sendApproval() {},
    };

    const result = await executeWorkflow(
      { runId: "run_t1", prime: "secretary", workflow: "triage" },
      makeMockCtx(),
      { primes, workspaced, store, notifier },
    );
    assert.equal(result.steps.triage.reply, rawReply);
    assert.equal(notes.length, 1);
    assert.equal(notes[0].text, "Needs you:\n- pi-web: merge #132?");
    assert.equal(conversations.get("secretary"), "conv-sec-1");
    assert.equal(discordReports.length, 1);
    assert.equal(discordReports[0].text, "Needs you:\n- pi-web: merge #132?");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("workspaced postConversationNote posts to /api/sessions/:id/note and discord truncates long reports", async () => {
  const calls = [];
  const fetchImpl = async (url, init = {}) => {
    const u = String(url);
    calls.push({ method: init.method || "GET", url: u, body: init.body ? JSON.parse(init.body) : null });
    if (u.endsWith("/v1/workspaces")) return new Response(JSON.stringify({ workspaces: [{ name: "secretary", repository: "project:secretary", grant: "secretary", provider: "openshell" }] }), { status: 200 });
    if (u.endsWith("/wake") || u.endsWith("/api/health")) return new Response(JSON.stringify({ ok: true }), { status: 200 });
    if (u.endsWith("/api/sessions/conv_1/transcript")) return new Response(JSON.stringify({ records: [] }), { status: 200 });
    if (u.endsWith("/api/sessions/conv_1/note")) return new Response(JSON.stringify({ ok: true }), { status: 200 });
    return new Response("{}", { status: 200 });
  };
  const ws = createWorkspacedClient({ baseUrl: "http://ws.test", fetchImpl });
  const res = await ws.postConversationNote({
    project: "secretary",
    grant: "secretary",
    agent: "secretary",
    existingSessionId: "conv_1",
    text: "Needs you:\n- pi-web",
    details: { workflow: "triage", runId: "run_1" },
  });
  assert.deepEqual(res, { workspace: "secretary", sessionId: "conv_1" });
  const noteCall = calls.find(c => c.url.endsWith("/api/sessions/conv_1/note"));
  assert.ok(noteCall);
  assert.equal(noteCall.method, "POST");
  assert.deepEqual(noteCall.body, { text: "Needs you:\n- pi-web", details: { workflow: "triage", runId: "run_1" } });

  const longText = Array.from({ length: 30 }, (_, i) => `- item ${i + 1}: waiting on a decision about something long enough to fill a line`).join("\n");
  const short = truncateDiscordReport(longText, 300, { hasUrl: true });
  assert.ok(short.length <= 300);
  assert.ok(short.endsWith("… (full report in pi-web)"));
});
