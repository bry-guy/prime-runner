import test from "node:test";
import assert from "node:assert/strict";
import {
  buildTriageBatchPayload,
  canAutoDM,
  checkHardEscalate,
  clearTriageFailure,
  computeHerdrEscalations,
  DEFAULT_BACKOFF_SCHEDULE_MS,
  extractSessionIdFromPaneValue,
  getTriageBackoff,
  markTriaged,
  reconcilePendingTriageRun,
  recordAutoDM,
  recordTriageFailure,
  redactTail,
  selectTriageCandidates,
  setPendingTriageRun,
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

test("failure backoff escalates 10m -> 20m -> 40m -> 60m cap, blocks selection until expiry, honors --force, and clears on recovery", () => {
  const t0 = Date.parse("2026-12-29T12:00:00Z");
  const state = { seen: {}, dailyRuns: {}, autoDms: {}, backoff: null, pendingRun: null };
  const inbox = {
    needsYou: [
      { category: "session_waiting", sessionId: "s1", host: "mac", repo: "pi-web", updatedAtMs: t0 - 10_000, summary: "Merge #127?" },
    ],
  };

  assert.equal(getTriageBackoff(state, t0).active, false);

  const expectedDelays = [...DEFAULT_BACKOFF_SCHEDULE_MS, DEFAULT_BACKOFF_SCHEDULE_MS.at(-1)];
  let now = t0;
  for (let i = 0; i < expectedDelays.length; i++) {
    const b = recordTriageFailure({ state, error: `Bearer secret123456 429 attempt ${i + 1}`, nowMs: now });
    assert.equal(b.failures, i + 1);
    assert.equal(b.delayMs, expectedDelays[i]);
    assert.doesNotMatch(b.lastError, /secret123456/);
    assert.match(b.lastError, /\[REDACTED\]/);

    const skipped = selectTriageCandidates({ inbox, state, nowMs: now + expectedDelays[i] - 1000 });
    assert.equal(skipped.skippedReason, "failure_backoff");
    assert.equal(skipped.backoff.failures, i + 1);
    assert.equal(skipped.backoff.remainingMs, 1000);

    const forced = selectTriageCandidates({ inbox, state, nowMs: now + 1000, force: true });
    assert.equal(forced.skippedReason, null);
    assert.equal(forced.candidates.length, 1);

    const ready = selectTriageCandidates({ inbox, state, nowMs: now + expectedDelays[i] });
    assert.equal(ready.skippedReason, null);
    assert.equal(ready.candidates.length, 1);

    now += expectedDelays[i];
  }

  clearTriageFailure({ state });
  assert.equal(getTriageBackoff(state, now).active, false);
  assert.equal(recordTriageFailure({ state, error: "transient", nowMs: now }).failures, 1);
});

test("reconcilePendingTriageRun prevents overlap, backs off and unmarks candidates on empty/failed runs, and clears on reply", () => {
  const t0 = Date.parse("2026-12-29T12:00:00Z");
  const state = { seen: {}, dailyRuns: {}, autoDms: {}, backoff: null, pendingRun: null };
  const inbox = {
    needsYou: [
      { category: "session_waiting", sessionId: "s1", host: "mac", repo: "pi-web", updatedAtMs: t0 - 10_000, summary: "Merge #127?" },
    ],
  };

  const first = selectTriageCandidates({ inbox, state, nowMs: t0 });
  assert.equal(first.candidates.length, 1);
  markTriaged({ state, candidates: first.candidates, nowMs: t0 });
  setPendingTriageRun({ state, runId: "run_1", candidates: first.candidates, nowMs: t0 });

  // While still running, selection skips with run_in_progress
  const running = reconcilePendingTriageRun({ state, runs: [{ run_id: "run_1", status: "running" }], nowMs: t0 + 60_000 });
  assert.equal(running.status, "in_progress");
  assert.equal(selectTriageCandidates({ inbox, state, nowMs: t0 + 60_000 }).skippedReason, "run_in_progress");

  // Completed with empty reply (e.g. upstream 429) triggers backoff and unmarks the candidate for retry
  const empty = reconcilePendingTriageRun({
    state,
    runs: [{ run_id: "run_1", status: "completed", steps: { triage: { ok: true, reply: "" } } }],
    nowMs: t0 + 120_000,
  });
  assert.equal(empty.status, "failed");
  assert.equal(empty.reason, "empty triage reply");
  assert.equal(state.pendingRun, null);
  assert.equal(state.seen.s1, undefined);
  assert.equal(selectTriageCandidates({ inbox, state, nowMs: t0 + 180_000 }).skippedReason, "failure_backoff");

  // Once backoff expires, candidate is eligible again
  const retryAt = state.backoff.nextRetryMs;
  const retry = selectTriageCandidates({ inbox, state, nowMs: retryAt });
  assert.equal(retry.skippedReason, null);
  assert.equal(retry.candidates.length, 1);
  markTriaged({ state, candidates: retry.candidates, nowMs: retryAt });
  setPendingTriageRun({ state, runId: "run_2", candidates: retry.candidates, nowMs: retryAt });

  // Completed with real reply clears backoff and keeps candidate marked seen
  const ok = reconcilePendingTriageRun({
    state,
    runs: [{ run_id: "run_2", status: "completed", steps: { triage: { ok: true, reply: "ESCALATE TO BRYAN..." } } }],
    nowMs: retryAt + 60_000,
  });
  assert.equal(ok.status, "succeeded");
  assert.equal(state.backoff, null);
  assert.equal(state.pendingRun, null);
  assert.ok(state.seen.s1);
  assert.equal(selectTriageCandidates({ inbox, state, nowMs: retryAt + 60_000 }).skippedReason, "no_new_eligible_sessions");
});
