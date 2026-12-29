import test from "node:test";
import assert from "node:assert/strict";
import { createApp, isHumanActor } from "../src/server.js";
import { makeWorkflowAskId, normalizeAskOptions } from "../src/db.js";
import {
  buildBoundedSnapshot,
  buildInbox,
  decideRemoteAsk,
  formatInboxText,
  parseSinceMs,
  redactText,
} from "../src/inbox.js";

function makeUnifiedMemoryStore() {
  const runs = new Map();
  const asks = new Map();
  let seq = 0;

  return {
    runs,
    asks,
    async recordRun(r) {
      runs.set(r.runId, {
        run_id: r.runId,
        task_id: r.taskId,
        prime: r.prime,
        workflow: r.workflow,
        kind: r.kind,
        status: "queued",
        input: r.input || {},
        steps: {},
        approvals: [],
      });
    },
    async updateRun(runId, patch) {
      const cur = runs.get(runId) || { run_id: runId, steps: {}, approvals: [] };
      Object.assign(cur, patch);
      runs.set(runId, cur);
    },
    async recordApproval({ runId, stepId, prime = "", eventName, prompt, subject = "", recommendation = "", options = null }) {
      const askId = makeWorkflowAskId(runId, stepId);
      if (!asks.has(askId)) {
        asks.set(askId, {
          ask_id: askId,
          prime,
          kind: "workflow_gate",
          mode: "live",
          run_id: runId,
          step_id: stepId,
          event_name: eventName,
          subject,
          prompt,
          recommendation,
          options: normalizeAskOptions(options),
          target: {},
          dedupe_key: null,
          status: "pending",
          choice: null,
          decided_by: null,
          note: null,
          created_at: new Date().toISOString(),
          updated_at: new Date().toISOString(),
          decided_at: null,
        });
      }
      return askId;
    },
    async createAsk({ prime = "", kind = "ask", mode = "live", subject = "", prompt, recommendation = "", options = null, target = {}, dedupeKey = null }) {
      const key = typeof dedupeKey === "string" && dedupeKey.trim() ? dedupeKey.trim() : null;
      if (key) {
        const existing = [...asks.values()].find(a => a.dedupe_key === key && a.status === "pending");
        if (existing) {
          Object.assign(existing, {
            prime: prime || existing.prime,
            mode,
            subject,
            prompt,
            recommendation,
            options: normalizeAskOptions(options),
            target,
            updated_at: new Date().toISOString(),
          });
          return { ask: existing, created: false };
        }
      }
      const askId = `ask_${String(++seq).padStart(16, "0")}`;
      const ask = {
        ask_id: askId,
        prime,
        kind,
        mode,
        run_id: null,
        step_id: null,
        event_name: "",
        subject,
        prompt,
        recommendation,
        options: normalizeAskOptions(options),
        target,
        dedupe_key: key,
        status: "pending",
        choice: null,
        decided_by: null,
        note: null,
        created_at: new Date().toISOString(),
        updated_at: new Date().toISOString(),
        decided_at: null,
      };
      asks.set(askId, ask);
      return { ask, created: true };
    },
    async getAsk(askId) {
      return asks.get(askId) || null;
    },
    async listAsks({ status = "pending", prime = null, kind = null, mode = null, includeShadow = false, limit = 50 } = {}) {
      return [...asks.values()]
        .filter(a => (status === "all" || a.status === status))
        .filter(a => (!prime || a.prime === prime))
        .filter(a => (!kind || a.kind === kind))
        .filter(a => (mode ? a.mode === mode : (includeShadow || a.mode === "live")))
        .slice(0, limit);
    },
    async resolveAsk(askId, { status, choice = null, decidedBy = null, note = "" }) {
      const a = asks.get(askId);
      if (!a || a.status !== "pending") return null;
      Object.assign(a, {
        status,
        choice: choice ?? a.choice,
        decided_by: decidedBy,
        note,
        decided_at: new Date().toISOString(),
        updated_at: new Date().toISOString(),
      });
      return a;
    },
    async resolveApproval(runId, stepId, patch) {
      const a = [...asks.values()].find(x => x.run_id === runId && x.step_id === stepId && x.status === "pending");
      if (!a) return null;
      Object.assign(a, { status: patch.status, choice: patch.choice ?? a.choice, decided_by: patch.decidedBy, note: patch.note });
      return a;
    },
    async dismissAsk(askId, { decidedBy = null, note = "" } = {}) {
      const a = asks.get(askId);
      if (!a || a.status !== "pending") return null;
      Object.assign(a, {
        status: "dismissed",
        choice: "dismiss",
        decided_by: decidedBy,
        note,
        decided_at: new Date().toISOString(),
        updated_at: new Date().toISOString(),
      });
      return a;
    },
    async listRuns() { return [...runs.values()]; },
    async getRun(runId) { return runs.get(runId) || null; },
    async pendingApproval(runId) {
      return [...asks.values()].find(a => a.run_id === runId && a.status === "pending") || null;
    },
    async latestApprovalForRun(runId) {
      return [...asks.values()].find(a => a.run_id === runId) || null;
    },
  };
}

function makeTestApp({ store, emitEventImpl = null, onAskDecided = null } = {}) {
  const emitted = [];
  const absurd = {
    async spawn() { return { taskID: "t-1", created: true }; },
    async emitEvent(name, payload, queue) {
      if (emitEventImpl) return await emitEventImpl(name, payload, queue);
      emitted.push({ name, payload, queue });
    },
    async cancelTask() {},
  };
  const primes = { all: () => ({}), get: () => null, error: () => null };
  const workspaced = {};
  const built = createApp({ primes, absurd, store, workspaced, onAskDecided });
  return { ...built, emitted };
}

test("unified asks: workflow_gate enforces human actor, atomic 409 on duplicate, and propagates emitEvent error", async () => {
  assert.equal(isHumanActor("discord:123"), true);
  assert.equal(isHumanActor("cli"), true);
  assert.equal(isHumanActor("agent:steward"), false);
  assert.equal(isHumanActor("prime:labrat"), false);
  assert.equal(isHumanActor(""), false);

  const store = makeUnifiedMemoryStore();
  let failNextEmit = true;
  const { app, emitted } = makeTestApp({
    store,
    emitEventImpl: async (name, payload, queue) => {
      if (failNextEmit) throw new Error("postgres_down");
      emitted.push({ name, payload, queue });
    },
  });

  await store.recordRun({ runId: "run_abc123", taskId: "t-1", prime: "labrat", workflow: "fix-service" });
  const askId = await store.recordApproval({
    runId: "run_abc123",
    stepId: "approve",
    prime: "labrat",
    eventName: "approval:run_abc123:approve",
    prompt: "Restart qBittorrent?",
    subject: "labrat/fix-service:approve",
  });

  // 1) Non-human actor rejected on workflow_gate
  const forbidden = await app.request(`/v1/asks/${askId}/decide`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ choice: "approve", by: "agent:steward" }),
  });
  assert.equal(forbidden.status, 403);
  assert.equal((await store.getAsk(askId)).status, "pending");

  // 2) Absurd emitEvent failure propagates 500 and leaves ask pending
  const failedEmit = await app.request(`/v1/runs/run_abc123/approve`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ by: "cli", note: "go" }),
  });
  assert.equal(failedEmit.status, 500);
  assert.equal((await store.getAsk(askId)).status, "pending");

  // 3) Successful approval emits event & commits
  failNextEmit = false;
  const ok = await app.request(`/v1/runs/run_abc123/approve`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ by: "cli", note: "looks safe" }),
  });
  assert.equal(ok.status, 200);
  assert.equal(emitted.length, 1);
  assert.equal(emitted[0].name, "approval:run_abc123:approve");
  assert.equal((await store.getAsk(askId)).status, "approved");

  // 4) Duplicate decide via either endpoint returns 409 already_decided
  const dupRun = await app.request(`/v1/runs/run_abc123/approve`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ by: "ui" }),
  });
  assert.equal(dupRun.status, 409);

  const dupAsk = await app.request(`/v1/asks/${askId}/decide`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ choice: "reject", by: "cli" }),
  });
  assert.equal(dupAsk.status, 409);

  // 5) Dismiss after decision also returns 409
  const dismissAfter = await app.request(`/v1/asks/${askId}/dismiss`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ by: "cli" }),
  });
  assert.equal(dismissAfter.status, 409);
});

test("unified asks: standalone create/dedupe, shadow filtering, pi-web run-id compatibility, dismiss, and learning hook", async () => {
  const store = makeUnifiedMemoryStore();
  const decidedHooks = [];
  const { app } = makeTestApp({
    store,
    onAskDecided: ask => decidedHooks.push(ask.ask_id),
  });

  // Reject creating workflow_gate via public POST /v1/asks
  const badKind = await app.request("/v1/asks", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ prompt: "x", kind: "workflow_gate" }),
  });
  assert.equal(badKind.status, 400);

  // Create live ask with dedupeKey
  const c1 = await app.request("/v1/asks", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      prime: "steward",
      subject: "mac/swarm waiting",
      prompt: "Split task or retry?",
      recommendation: "split",
      options: ["split", "retry"],
      target: { peer: "mac/pi:swarm" },
      dedupeKey: "peer:mac/pi:swarm",
    }),
  });
  assert.equal(c1.status, 201);
  const { ask: firstAsk } = await c1.json();

  // Dedupe updates same pending ask
  const c2 = await app.request("/v1/asks", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      prime: "steward",
      subject: "mac/swarm still waiting",
      prompt: "Split task into 2 PRs?",
      dedupeKey: "peer:mac/pi:swarm",
    }),
  });
  assert.equal(c2.status, 200);
  const { ask: secondAsk, created } = await c2.json();
  assert.equal(created, false);
  assert.equal(secondAsk.ask_id, firstAsk.ask_id);

  // Create shadow ask (hidden from default list)
  const cShadow = await app.request("/v1/asks", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ prime: "steward", mode: "shadow", prompt: "Shadow recommendation" }),
  });
  assert.equal(cShadow.status, 201);

  const liveList = await (await app.request("/v1/asks?status=pending")).json();
  assert.equal(liveList.asks.length, 1);
  assert.equal(liveList.asks[0].ask_id, firstAsk.ask_id);

  const allList = await (await app.request("/v1/asks?status=pending&includeShadow=1")).json();
  assert.equal(allList.asks.length, 2);

  // Approve standalone ask via pi-web-compatible /v1/runs/:askId/approve route
  const viaProxy = await app.request(`/v1/runs/${firstAsk.ask_id}/approve`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ by: "ui", note: "split it" }),
  });
  assert.equal(viaProxy.status, 200);
  assert.deepEqual(decidedHooks, [firstAsk.ask_id]);

  // Dismiss pending shadow ask succeeds
  const shadowId = allList.asks.find(a => a.mode === "shadow").ask_id;
  const dismissed = await app.request(`/v1/asks/${shadowId}/dismiss`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ by: "cli", note: "handled directly" }),
  });
  assert.equal(dismissed.status, 200);
  assert.equal((await store.getAsk(shadowId)).status, "dismissed");
});

test("inbox join: exact sessionId join, avoids guessing ambiguous /Users/brain peers, catches silent stalls & offline NEEDS_YOU", () => {
  const nowMs = Date.parse("2026-12-29T05:00:00Z");
  const inbox = buildInbox({
    nowMs,
    sinceMs: parseSinceMs("72h"),
    localHost: "tau",
    asks: [
      { ask_id: "ask_1", prime: "labrat", kind: "workflow_gate", mode: "live", run_id: "run_1", status: "pending", subject: "Restart qbt", prompt: "Approve restart?", created_at: "2026-12-29T04:50:00Z" },
      { ask_id: "ask_shadow", prime: "steward", kind: "ask", mode: "shadow", status: "pending", subject: "Hidden", prompt: "Hidden" },
    ],
    runs: [
      { run_id: "run_fail", prime: "labrat", workflow: "__brief__", status: "failed", error: "429 rate limit", completed_at: "2026-12-29T04:00:00Z" },
      { run_id: "run_active", prime: "labrat", workflow: "fix-service", status: "running", updated_at: "2026-12-29T04:55:00Z" },
    ],
    remoteSessions: [
      { id: "r1", sessionId: "sess-wait", device: "mac", cwd: "/Users/brain/dev/pi-web", project: "pi-web", title: "pi-web", online: true, waiting: true, streaming: false, pendingQuestion: "Merge PR #122?", updatedAt: "2026-12-29T04:58:00Z" },
      { id: "r2", sessionId: "sess-stream", device: "mac", cwd: "/Users/brain/dev/swarm", project: "swarm", title: "swarm", online: true, waiting: false, streaming: true, updatedAt: "2026-12-29T04:59:00Z" },
      { id: "r3", sessionId: "sess-silent", device: "tau", cwd: "/home/brain/dev/infra", project: "infra", title: "infra", online: true, waiting: false, streaming: false, updatedAt: "2026-12-29T04:40:00Z" },
      { id: "r4", sessionId: "sess-done", device: "tau", cwd: "/home/brain/dev/mem", project: "mem", title: "mem", online: true, waiting: false, streaming: false, updatedAt: "2026-12-29T04:30:00Z" },
    ],
    switchboardPeers: [
      { name: "pi:brain", address: "mac/pi:brain", host: "mac", scope: "remote" },
      { name: "pi:brain-2", address: "mac/pi:brain-2", host: "mac", scope: "remote" },
      { name: "worker:labrat", address: "worker:labrat", scope: "worker", sendOnly: true, state: "sleeping" },
    ],
    memSessions: [
      // Two ambiguous /Users/brain sessions on mac
      { sessionId: "mac-brain-a", host: "mac", repo: "brain", worktree: "/Users/brain", updatedAt: "2026-12-29T04:20:00Z", latestManifest: { status: "NEEDS_YOU", createdAt: "2026-12-29T04:20:00Z", waitingOn: "Pick A or B" }, latestTurn: { role: "assistant", ts: "2026-12-29T04:20:00Z", snippet: "Waiting" } },
      { sessionId: "mac-brain-b", host: "mac", repo: "brain", worktree: "/Users/brain", updatedAt: "2026-12-29T04:10:00Z", latestManifest: { status: "IN_PROGRESS", createdAt: "2026-12-29T04:10:00Z" }, latestTurn: { role: "assistant", ts: "2026-12-29T04:10:00Z", snippet: "Mid work" } },
      // Silent stall on tau/infra (low needs_input, assistant stopped, not DONE)
      { sessionId: "sess-silent", host: "tau", repo: "infra", worktree: "/home/brain/dev/infra", updatedAt: "2026-12-29T04:40:00Z", latestTurn: { role: "assistant", ts: "2026-12-29T04:40:00Z", snippet: "Ready when you are", needsInput: 0.25 } },
      // Clean DONE session on tau/mem
      { sessionId: "sess-done", host: "tau", repo: "mem", worktree: "/home/brain/dev/mem", updatedAt: "2026-12-29T04:30:00Z", latestManifest: { status: "DONE", createdAt: "2026-12-29T04:30:00Z", summary: "Shipped" }, latestTurn: { role: "assistant", ts: "2026-12-29T04:30:00Z" } },
      // Offline session whose NEEDS_YOU was already answered by a newer user turn
      { sessionId: "sess-answered", host: "mac", repo: "old", worktree: "/Users/brain/dev/old", updatedAt: "2026-12-29T04:00:00Z", lastUserTs: "2026-12-29T04:05:00Z", latestManifest: { status: "NEEDS_YOU", createdAt: "2026-12-29T03:50:00Z" } },
    ],
  });

  // Shadow ask excluded; workflow approval + failed run + waiting session + silent idle + ambiguous peers + unresolved offline NEEDS_YOU included
  const categories = inbox.needsYou.map(i => i.category);
  assert.ok(categories.includes("workflow_approval"));
  assert.ok(categories.includes("prime_failed"));
  assert.ok(categories.includes("session_waiting"));
  assert.ok(categories.includes("session_idle"));
  assert.ok(categories.includes("mem_manifest"));
  assert.equal(inbox.needsYou.some(i => i.id === "ask_shadow"), false);

  // Ambiguous mac/pi:brain peer must NOT have guessed a sessionId
  const brainPeer = inbox.needsYou.find(i => i.peer === "mac/pi:brain");
  assert.ok(brainPeer);
  assert.equal(brainPeer.sessionId, null);

  // DONE session and answered NEEDS_YOU and send-only worker go to quiet
  assert.ok(inbox.quiet.some(i => i.sessionId === "sess-done"));
  assert.ok(inbox.quiet.some(i => i.sessionId === "sess-answered"));
  assert.ok(inbox.quiet.some(i => i.peer === "worker:labrat"));

  // Streaming session + running prime go to active
  assert.equal(inbox.active.length, 2);

  const text = formatInboxText(inbox, { showAll: true, nowMs });
  assert.match(text, /NEEDS YOU/);
  assert.match(text, /ACTIVE/);
  assert.match(text, /QUIET/);
});

test("inbox join: dynamic host alias (macbookpro <-> mac) deduplicates live peers and groups repeated failed prime runs", () => {
  const nowMs = Date.parse("2026-12-29T05:00:00Z");
  const inbox = buildInbox({
    nowMs,
    localHost: "tau",
    runs: [
      { run_id: "r1", prime: "labrat", workflow: "__brief__", status: "failed", error: "429 older", completed_at: "2026-12-29T02:00:00Z" },
      { run_id: "r2", prime: "labrat", workflow: "__brief__", status: "failed", error: "429 latest", completed_at: "2026-12-29T04:00:00Z" },
    ],
    remoteSessions: [
      { id: "rs1", sessionId: "s-primes", device: "macbookpro", cwd: "/Users/brain", project: "primes", title: "primes", online: true, waiting: false, streaming: false, updatedAt: "2026-12-29T04:55:00Z" },
      { id: "rs2", sessionId: "s-swarm", device: "macbookpro", cwd: "/Users/brain", project: "swarm", title: "swarm", online: true, waiting: false, streaming: true, updatedAt: "2026-12-29T04:59:00Z" },
    ],
    switchboardPeers: [
      { name: "pi:primes", address: "mac/pi:primes", host: "mac", scope: "remote" },
      { name: "pi:swarm", address: "mac/pi:swarm", host: "mac", scope: "remote" },
    ],
    memSessions: [
      { sessionId: "s-primes", host: "mac", repo: "brain", worktree: "/Users/brain", updatedAt: "2026-12-29T04:55:00Z", latestManifest: { status: "NEEDS_YOU", createdAt: "2026-12-29T04:55:00Z", waitingOn: "Merge PR #123" } },
      { sessionId: "s-swarm", host: "mac", repo: "brain", worktree: "/Users/brain", updatedAt: "2026-12-29T04:59:00Z" },
    ],
  });

  // Failed runs collapse to 1 item with count
  const failed = inbox.needsYou.filter(i => i.category === "prime_failed");
  assert.equal(failed.length, 1);
  assert.match(failed[0].subject, /×2 in 24h/);
  assert.match(failed[0].summary, /429 latest/);

  // mac/pi:primes merged into macbookpro/primes (no duplicate peer_idle)
  assert.equal(inbox.needsYou.filter(i => i.category === "peer_idle").length, 0);
  const primesItem = inbox.needsYou.find(i => i.sessionId === "s-primes");
  assert.equal(primesItem.peer, "mac/pi:primes");
  assert.equal(primesItem.actionHint, 'inbox reply mac/pi:primes "..."');

  // mac/pi:swarm merged into streaming active session (not in needsYou!)
  assert.equal(inbox.active.length, 1);
  assert.equal(inbox.active[0].peer, "mac/pi:swarm");
});

test("inbox redaction, bounded snapshot (<32 KB), and decideRemoteAsk routing", async () => {
  const dirty = "Use Bearer supersecrettoken123456 and AIzaSyD1234567890abcdefghijk and ghp_1234567890abcdefghijklmno";
  const clean = redactText(dirty, 300);
  assert.doesNotMatch(clean, /supersecrettoken|AIzaSyD|ghp_1234/);
  assert.match(clean, /\[REDACTED\]/);

  // Bounded snapshot enforces byte cap even with huge inbox
  const hugeItems = Array.from({ length: 120 }, (_, i) => ({
    priority: 4,
    category: "session_idle",
    host: "mac",
    subject: `item-${i} ${"x".repeat(100)}`,
    summary: `Bearer secretTokenValue${i}000000000 ${"y".repeat(300)}`,
    updatedAtMs: Date.now(),
  }));
  const snap = buildBoundedSnapshot({
    generatedAt: new Date().toISOString(),
    counts: { needsYou: hugeItems.length, active: 0, quiet: 0 },
    needsYou: hugeItems,
    active: [],
    quiet: [],
  }, { maxBytes: 4000 });
  const raw = JSON.stringify(snap);
  assert.ok(Buffer.byteLength(raw, "utf8") <= 4000);
  assert.doesNotMatch(raw, /secretTokenValue/);
  assert.equal(snap.untrusted_evidence, true);

  // decideRemoteAsk routes direct vs pi-web fallback cleanly
  const calls = [];
  const fakeFetch = async (url, init) => {
    calls.push({ url, init });
    return { ok: true, status: 200, async json() { return { ok: true }; } };
  };
  await decideRemoteAsk({
    id: "ask_123",
    choice: "split",
    note: "two PRs",
    primeRunnerUrl: "http://pr:3160",
    primeRunnerToken: "tok",
    fetchImpl: fakeFetch,
  });
  assert.equal(calls[0].url, "http://pr:3160/v1/asks/ask_123/decide");

  await decideRemoteAsk({
    id: "ask_123",
    choice: "approve",
    piWebUrl: "https://pi.bry-guy.net",
    fetchImpl: fakeFetch,
  });
  assert.equal(calls[1].url, "https://pi.bry-guy.net/api/prime-runner/runs/ask_123/approve");
});
