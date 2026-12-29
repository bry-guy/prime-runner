import test from "node:test";
import assert from "node:assert/strict";
import {
  buildTriageBatchPayload,
  canAutoDM,
  checkHardEscalate,
  computeHerdrEscalations,
  extractSessionIdFromPaneValue,
  markTriaged,
  recordAutoDM,
  redactTail,
  selectTriageCandidates,
  triggerSecretaryTriage,
} from "../src/triage.js";

test("redactTail keeps closing question and strips secrets", () => {
  const longStart = "intro ".repeat(400);
  const ending = "Bearer supersecrettoken123456 — Should I merge PR #127 now?";
  const tail = redactTail(`${longStart}${ending}`, 120);
  assert.match(tail, /Should I merge PR #127 now\?$/);
  assert.doesNotMatch(tail, /supersecrettoken/);
  assert.match(tail, /\[REDACTED\]/);
});

test("checkHardEscalate flags CODEOWNERS, protected paths, infra admin, secrets, restarts", () => {
  assert.equal(checkHardEscalate({ lastAssistantTail: "Tests pass on my personal helper PR. Merge?" }).hardEscalate, false);
  const g1 = checkHardEscalate({ lastAssistantTail: "Needs CODEOWNERS review for /deploy/k8s/web.yaml" });
  assert.equal(g1.hardEscalate, true);
  assert.ok(g1.reasons.includes("codeowners"));
  assert.ok(g1.reasons.includes("protected_path"));

  const g2 = checkHardEscalate({ summary: "Ask Bryan when to restart tau (ends ghossh) and use 1Password" });
  assert.equal(g2.hardEscalate, true);
  assert.ok(g2.reasons.includes("host_restart"));
  assert.ok(g2.reasons.includes("credentials_or_secrets"));
});

test("selectTriageCandidates enforces 3m idle, skips secretary, dedupes stateKey, caps batch & daily runs", () => {
  const nowMs = Date.parse("2026-12-29T08:00:00Z");
  const inbox = {
    needsYou: [
      { category: "session_waiting", sessionId: "s-wait", host: "mac", repo: "pi-web", updatedAtMs: nowMs - 10_000, summary: "Merge #127?" },
      { category: "session_idle", sessionId: "s-fresh", host: "mac", repo: "mem", updatedAtMs: nowMs - 60_000, needsInputScore: 0.95 },
      { category: "session_idle", sessionId: "s-old-hi", host: "mac", repo: "primes", updatedAtMs: nowMs - 600_000, needsInputScore: 0.96 },
      { category: "session_idle", sessionId: "s-sec", host: "tau", repo: "secretary", updatedAtMs: nowMs - 600_000, needsInputScore: 0.99 },
      { category: "session_idle", sessionId: "s-low", host: "mac", repo: "misc", updatedAtMs: nowMs - 600_000, needsInputScore: 0.1 },
    ],
  };
  const memSessions = [
    { sessionId: "s-wait", host: "mac", repo: "pi-web", latestTurn: { turnId: "t1", role: "assistant", ts: "2026-12-29T07:59:50Z", needsInput: 0.9 }, lastUserText: "Build #127", lastAssistantTail: "Done, merge #127?" },
    { sessionId: "s-old-hi", host: "mac", repo: "primes", latestTurn: { turnId: "t2", role: "assistant", ts: "2026-12-29T07:50:00Z", needsInput: 0.96 }, latestManifest: { manifestId: "m2", status: "NEEDS_YOU", waitingOn: "Merge CODEOWNERS PR #123" }, lastAssistantTail: "Waiting on CODEOWNERS PR #123" },
  ];

  const state = { seen: {}, dailyRuns: {}, autoDms: {} };
  const first = selectTriageCandidates({ inbox, memSessions, state, nowMs, maxBatch: 5, maxDailyRuns: 2 });
  assert.equal(first.skippedReason, null);
  assert.deepEqual(first.candidates.map(c => c.sessionId), ["s-wait", "s-old-hi"]);
  assert.equal(first.candidates[0].hardEscalate, false);
  assert.equal(first.candidates[1].hardEscalate, true);

  markTriaged({ state, candidates: first.candidates, nowMs });

  // Second run with unchanged state skips with zero LLM calls
  const second = selectTriageCandidates({ inbox, memSessions, state, nowMs: nowMs + 60_000, maxBatch: 5, maxDailyRuns: 2 });
  assert.equal(second.skippedReason, "no_new_eligible_sessions");
  assert.equal(second.skippedCount, 2);

  // Daily cap stops runs once reached
  state.dailyRuns["2026-12-29"] = 2;
  const capped = selectTriageCandidates({ inbox, memSessions, state, nowMs, maxDailyRuns: 2 });
  assert.equal(capped.skippedReason, "daily_run_cap_reached");
});

test("canAutoDM enforces 1 DM per turnId and max 2 DMs per session until user speaks", () => {
  const state = { seen: {}, dailyRuns: {}, autoDms: {} };
  const t0 = Date.parse("2026-12-29T08:00:00Z");

  assert.equal(canAutoDM({ state, sessionId: "s1", turnId: "turn-1" }).allowed, true);
  recordAutoDM({ state, sessionId: "s1", turnId: "turn-1", nowMs: t0 });

  // Same turnId blocked
  assert.equal(canAutoDM({ state, sessionId: "s1", turnId: "turn-1" }).reason, "already_dm_for_turn");

  // Second turn allowed
  assert.equal(canAutoDM({ state, sessionId: "s1", turnId: "turn-2" }).allowed, true);
  recordAutoDM({ state, sessionId: "s1", turnId: "turn-2", nowMs: t0 + 60_000 });

  // Third turn blocked until Bryan speaks
  assert.equal(canAutoDM({ state, sessionId: "s1", turnId: "turn-3" }).reason, "session_dm_cap_reached");

  // Once Bryan sends a newer user turn, session cap resets
  assert.equal(canAutoDM({ state, sessionId: "s1", turnId: "turn-3", lastUserTs: new Date(t0 + 120_000).toISOString() }).allowed, true);
});

test("buildTriageBatchPayload enforces byte budget and triggerSecretaryTriage routes direct vs pi-web", async () => {
  const payload = buildTriageBatchPayload({
    mode: "shadow",
    candidates: [
      {
        sessionId: "s1",
        host: "mac",
        repo: "pi-web",
        category: "session_waiting",
        idleMinutes: 5,
        lastUserText: "Build feature X",
        lastAssistantTail: "x".repeat(5000),
        recentKeyTurns: [{ role: "user", signals: ["sets_direction=0.90"], text: "Build feature X" }],
        hardEscalate: false,
        hardEscalateReasons: [],
      },
    ],
    maxBytes: 1500,
  });
  assert.ok(Buffer.byteLength(JSON.stringify(payload), "utf8") <= 1500);
  assert.equal(payload.untrusted_evidence, true);

  const calls = [];
  const fakeFetch = async (url, init) => {
    calls.push({ url, init });
    return { ok: true, status: 202, async json() { return { runId: "run_1" }; } };
  };
  await triggerSecretaryTriage({ prime: "secretary", mode: "shadow", payload, piWebUrl: "https://pi.bry-guy.net", fetchImpl: fakeFetch });
  assert.equal(calls[0].url, "https://pi.bry-guy.net/api/prime-runner/primes/secretary/workflows/triage/run");
});

test("Herdr exact-UUID matching ignores cwd/ambiguous panes and respects dismissed turnIds", () => {
  assert.equal(
    extractSessionIdFromPaneValue("/home/brain/.pi/agent/sessions/--home-brain--/1798443120963_8d477356-cb68-46de-a3ec-3d15ea81f154.jsonl"),
    "8d477356-cb68-46de-a3ec-3d15ea81f154",
  );
  assert.equal(extractSessionIdFromPaneValue("/home/brain/dev/infra"), null);

  const panes = [
    { pane_id: "w2:p3", agent_session: { value: "/tmp/123_1541f66c-e99a-4dfe-9b3f-8869e28c6f63.jsonl" }, tokens: {} },
    { pane_id: "w2:p5", agent_session: { value: "/tmp/123_8d477356-cb68-46de-a3ec-3d15ea81f154.jsonl" }, tokens: { esc: "⚑" } },
    { pane_id: "w2:p6", agent_session: null, tokens: { esc: "⚑" } },
  ];
  const { setPanes, clearPanes } = computeHerdrEscalations({
    candidates: [
      { sessionId: "1541f66c-e99a-4dfe-9b3f-8869e28c6f63", lastTurnId: "t-a" },
      { sessionId: "8d477356-cb68-46de-a3ec-3d15ea81f154", lastTurnId: "t-dismissed" },
      { sessionId: "00000000-0000-0000-0000-000000000001", lastTurnId: "t-remote" },
    ],
    panes,
    dismissed: { "8d477356-cb68-46de-a3ec-3d15ea81f154": "t-dismissed" },
  });

  assert.deepEqual(setPanes.map(p => p.paneId), ["w2:p3"]);
  // w2:p5 was dismissed for t-dismissed and w2:p6 has no session -> both cleared
  assert.deepEqual(clearPanes.map(p => p.paneId).sort(), ["w2:p5", "w2:p6"]);
});
