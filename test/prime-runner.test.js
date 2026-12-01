import test from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import YAML from "yaml";
import { TimeoutError } from "absurd-sdk";
import { createPrimesStore } from "../src/primes.js";
import { evaluateWhen, parseDurationSeconds, renderTemplate } from "../src/template.js";
import { createConsolidationDebouncer, executeWorkflow } from "../src/workflow.js";
import { parseApprovalCommand } from "../src/discord.js";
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
    async recordRun(r) { runs.set(r.runId, { run_id: r.runId, task_id: r.taskId, prime: r.prime, workflow: r.workflow, kind: r.kind, status: "queued", steps: {}, approvals: [] }); },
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
