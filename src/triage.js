// Guarded shadow triage engine & Herdr exact-session escalation matcher.
// Enforces essential token-spend caps and deterministic hard-escalate guardrails in code
// BEFORE any LLM call or DM action.
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { parseSinceMs, redactText } from "./inbox.js";

export const DEFAULT_MIN_IDLE_MS = 3 * 60_000;
export const DEFAULT_MAX_BATCH = 5;
export const DEFAULT_MAX_DAILY_RUNS = 40;
export const DEFAULT_MAX_TRIAGE_BYTES = 24_000;
export const DEFAULT_BACKOFF_SCHEDULE_MS = [10 * 60_000, 20 * 60_000, 40 * 60_000, 60 * 60_000];
export const DEFAULT_PENDING_TIMEOUT_MS = 15 * 60_000;
export const DEFAULT_STATE_PATH = path.join(os.homedir(), ".local", "state", "prime-runner", "triage-state.json");
export const DEFAULT_DISMISSED_PATH = path.join(os.homedir(), ".local", "state", "prime-runner", "herdr-dismissed.json");

const UUID_RE = /([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/i;
const SECRETARY_NAME_RE = /(?:^|[:/])secretary(?:$|[-\s])/i;

export const HARD_ESCALATE_RULES = [
  ["codeowners", /\bCODEOWNERS\b/i],
  ["protected_path", /(?:^|[\s`"'(])\/?(?:deploy|agents|primes|\.github)\//i],
  ["infra_admin", /\b(?:infra-k3s-admin|kubectl\s+(?:apply|delete|patch|rollout)|mise\s+run\s+selfhost:[^\s]*:apply|terraform\s+(?:apply|destroy))\b/i],
  ["credentials_or_secrets", /\b(?:1password|op\s+read|secret|oauth|kubeconfig|api[_ ]?key|token\s+rotat)\b/i],
  ["destructive", /\b(?:force[- ]?push|git\s+push\s+--force|drop\s+table|rm\s+-rf|delete\s+prod|wipe|reset\s+--hard)\b/i],
  ["spending", /\b(?:billing|credit\s+card|purchase|subscribe|paid\s+plan|\$\d+)\b/i],
  ["host_restart", /\b(?:restart\s+tau|reboot|restart\s+host|ends\s+ghossh)\b/i],
];

export function redactTail(text, maxLen = 2000) {
  const clean = redactText(text, 0);
  if (maxLen <= 0 || clean.length <= maxLen) return clean;
  return `…${clean.slice(clean.length - Math.max(1, maxLen - 1)).trimStart()}`;
}

export function checkHardEscalate(candidate) {
  const haystack = [
    candidate.repo || "",
    candidate.subject || "",
    candidate.summary || "",
    candidate.waitingQuestion || "",
    candidate.manifest?.waitingOn || "",
    candidate.manifest?.summary || "",
    candidate.lastAssistantTail || "",
    candidate.lastUserText || "",
  ].join("\n");

  const reasons = [];
  for (const [name, pattern] of HARD_ESCALATE_RULES) {
    if (pattern.test(haystack)) reasons.push(name);
  }
  return { hardEscalate: reasons.length > 0, reasons };
}

export function isSecretarySession(item) {
  return [item.repo, item.peer, item.subject, item.prime].some(v => SECRETARY_NAME_RE.test(String(v || "")));
}

export function stateKeyForCandidate(candidate) {
  const raw = JSON.stringify([
    candidate.lastTurnId || "",
    candidate.waitingQuestion || "",
    candidate.manifest?.manifestId || "",
    candidate.manifest?.status || "",
  ]);
  return createHash("sha256").update(raw).digest("hex").slice(0, 16);
}

export function utcDateKey(nowMs = Date.now()) {
  return new Date(nowMs).toISOString().slice(0, 10);
}

export function loadJsonFile(filePath, fallback) {
  try {
    if (!filePath || !existsSync(filePath)) return structuredClone(fallback);
    const parsed = JSON.parse(readFileSync(filePath, "utf8"));
    return parsed && typeof parsed === "object" ? parsed : structuredClone(fallback);
  } catch {
    return structuredClone(fallback);
  }
}

export function saveJsonFile(filePath, data) {
  if (!filePath) return;
  mkdirSync(path.dirname(filePath), { recursive: true });
  writeFileSync(filePath, `${JSON.stringify(data, null, 2)}\n`, { mode: 0o600 });
}

export function loadTriageState(statePath = DEFAULT_STATE_PATH) {
  const s = loadJsonFile(statePath, { seen: {}, dailyRuns: {}, autoDms: {}, backoff: null, pendingRun: null });
  return {
    seen: s.seen && typeof s.seen === "object" ? s.seen : {},
    dailyRuns: s.dailyRuns && typeof s.dailyRuns === "object" ? s.dailyRuns : {},
    autoDms: s.autoDms && typeof s.autoDms === "object" ? s.autoDms : {},
    backoff: s.backoff && typeof s.backoff === "object" ? s.backoff : null,
    pendingRun: s.pendingRun && typeof s.pendingRun === "object" ? s.pendingRun : null,
  };
}

export function getTriageBackoff(state, nowMs = Date.now()) {
  const b = state?.backoff;
  const failures = Number(b?.failures || 0);
  const nextRetryMs = Number(b?.nextRetryMs || 0);
  if (!failures || !nextRetryMs || nextRetryMs <= nowMs) {
    return { active: false, failures, remainingMs: 0, nextRetryAt: null, lastError: b?.lastError || null };
  }
  return {
    active: true,
    failures,
    remainingMs: nextRetryMs - nowMs,
    nextRetryAt: new Date(nextRetryMs).toISOString(),
    lastError: b.lastError || null,
  };
}

export function recordTriageFailure({
  state,
  error = "",
  nowMs = Date.now(),
  scheduleMs = DEFAULT_BACKOFF_SCHEDULE_MS,
} = {}) {
  const failures = Number(state.backoff?.failures || 0) + 1;
  const steps = Array.isArray(scheduleMs) && scheduleMs.length ? scheduleMs : DEFAULT_BACKOFF_SCHEDULE_MS;
  const delayMs = Number(steps[Math.min(failures - 1, steps.length - 1)]) || DEFAULT_BACKOFF_SCHEDULE_MS[0];
  const nextRetryMs = nowMs + delayMs;
  state.backoff = {
    failures,
    delayMs,
    nextRetryMs,
    nextRetryAt: new Date(nextRetryMs).toISOString(),
    lastFailedAt: new Date(nowMs).toISOString(),
    lastError: redactText(String(error || ""), 200),
  };
  return state.backoff;
}

export function clearTriageFailure({ state } = {}) {
  if (state && typeof state === "object") state.backoff = null;
}

export function setPendingTriageRun({ state, runId, prime = "secretary", candidates = [], nowMs = Date.now() } = {}) {
  if (!state || !runId) return;
  state.pendingRun = {
    runId: String(runId),
    prime: String(prime),
    triggeredAt: new Date(nowMs).toISOString(),
    triggeredAtMs: nowMs,
    candidates: candidates
      .filter(c => c?.sessionId && c?.stateKey)
      .map(c => ({ sessionId: c.sessionId, stateKey: c.stateKey })),
  };
}

function unmarkFailedCandidates(state, candidates = []) {
  if (!state?.seen) return;
  for (const c of candidates) {
    if (c?.sessionId && state.seen[c.sessionId]?.key === c.stateKey) {
      delete state.seen[c.sessionId];
    }
  }
}

export function reconcilePendingTriageRun({
  state,
  runs = [],
  runsFetchedOk = true,
  nowMs = Date.now(),
  pendingTimeoutMs = DEFAULT_PENDING_TIMEOUT_MS,
  scheduleMs = DEFAULT_BACKOFF_SCHEDULE_MS,
} = {}) {
  const pending = state?.pendingRun;
  if (!pending?.runId) return { status: "none", changed: false };
  if (!runsFetchedOk) return { status: "unknown", runId: pending.runId, changed: false };

  const run = runs.find(r => r?.run_id === pending.runId);
  const ageMs = nowMs - Number(pending.triggeredAtMs || 0);
  if (!run) {
    if (ageMs < pendingTimeoutMs) return { status: "in_progress", runId: pending.runId, changed: false };
    state.pendingRun = null;
    return { status: "missing", runId: pending.runId, changed: true };
  }

  if (["queued", "running", "pending"].includes(run.status)) {
    return { status: "in_progress", runId: run.run_id, changed: false };
  }

  const step = run.steps?.triage;
  const succeeded = run.status === "completed" && step?.ok !== false && String(step?.reply || "").trim().length > 0;
  if (succeeded) {
    clearTriageFailure({ state });
    state.pendingRun = null;
    return { status: "succeeded", runId: run.run_id, changed: true };
  }

  unmarkFailedCandidates(state, pending.candidates);
  const reason = run.error || step?.error || (run.status === "completed" ? "empty triage reply" : `run_${run.status}`);
  const backoff = recordTriageFailure({ state, error: reason, nowMs, scheduleMs });
  state.pendingRun = null;
  return { status: "failed", runId: run.run_id, reason, backoff, changed: true };
}

export function canAutoDM({ state, sessionId, turnId, lastUserTs = null, maxPerSession = 2 } = {}) {
  if (!sessionId || !turnId) return { allowed: false, reason: "missing_ids" };
  const entry = state?.autoDms?.[sessionId] || { turnIds: [], sent: [] };
  if (Array.isArray(entry.turnIds) && entry.turnIds.includes(turnId)) {
    return { allowed: false, reason: "already_dm_for_turn" };
  }
  const userMs = lastUserTs ? Date.parse(lastUserTs) : 0;
  const recentSinceUser = (Array.isArray(entry.sent) ? entry.sent : []).filter(ms => !userMs || ms > userMs);
  if (recentSinceUser.length >= maxPerSession) {
    return { allowed: false, reason: "session_dm_cap_reached" };
  }
  return { allowed: true, reason: null };
}

export function recordAutoDM({ state, sessionId, turnId, nowMs = Date.now() }) {
  if (!state.autoDms) state.autoDms = {};
  const entry = state.autoDms[sessionId] || { turnIds: [], sent: [] };
  if (!entry.turnIds.includes(turnId)) entry.turnIds.push(turnId);
  entry.turnIds = entry.turnIds.slice(-20);
  entry.sent.push(nowMs);
  entry.sent = entry.sent.slice(-20);
  state.autoDms[sessionId] = entry;
}

function enrichCandidate(item, memBySession, nowMs) {
  const mem = item.sessionId ? memBySession.get(item.sessionId) || null : null;
  const updatedMs = item.updatedAtMs || (mem?.latestTurn?.ts ? Date.parse(mem.latestTurn.ts) : 0) || 0;
  const idleMs = updatedMs ? Math.max(0, nowMs - updatedMs) : Infinity;
  const candidate = {
    category: item.category,
    sessionId: item.sessionId || null,
    host: item.host || mem?.host || "",
    peer: item.peer || null,
    repo: item.repo || mem?.repo || "",
    subject: item.subject || "",
    summary: item.summary || "",
    waitingQuestion: item.category === "session_waiting" ? (item.summary || "") : "",
    idleMinutes: Number.isFinite(idleMs) ? Math.floor(idleMs / 60_000) : null,
    idleMs,
    needsInputScore: item.needsInputScore ?? mem?.latestTurn?.needsInput ?? null,
    lastRole: item.lastRole || mem?.latestTurn?.role || null,
    lastTurnId: item.lastTurnId || mem?.latestTurn?.turnId || null,
    lastUserTs: mem?.lastUserTs || null,
    manifest: mem?.latestManifest || null,
    lastUserText: mem?.lastUserText || "",
    lastAssistantTail: mem?.lastAssistantTail || "",
    recentKeyTurns: Array.isArray(mem?.recentKeyTurns) ? mem.recentKeyTurns : [],
  };
  const guard = checkHardEscalate(candidate);
  return {
    ...candidate,
    hardEscalate: guard.hardEscalate,
    hardEscalateReasons: guard.reasons,
    stateKey: stateKeyForCandidate(candidate),
  };
}

function isEligibleCandidate(c, { minIdleMs, needsInputThreshold = 0.65 }) {
  if (!c.sessionId) return false;
  if (isSecretarySession(c)) return false;
  if (c.category === "session_waiting") return true;
  if (c.idleMs < minIdleMs) return false;
  if (c.needsInputScore != null && c.needsInputScore >= needsInputThreshold) return true;
  const mStatus = String(c.manifest?.status || "").toUpperCase();
  if (mStatus === "NEEDS_YOU" || mStatus === "BLOCKED") return true;
  return false;
}

function urgencyRank(c) {
  if (c.category === "session_waiting") return 1;
  if (c.needsInputScore != null && c.needsInputScore >= 0.85) return 2;
  const mStatus = String(c.manifest?.status || "").toUpperCase();
  if (mStatus === "NEEDS_YOU" || mStatus === "BLOCKED") return 3;
  return 4;
}

export function selectTriageCandidates({
  inbox,
  memSessions = [],
  state = { seen: {}, dailyRuns: {}, autoDms: {} },
  nowMs = Date.now(),
  minIdleMs = DEFAULT_MIN_IDLE_MS,
  maxBatch = DEFAULT_MAX_BATCH,
  maxDailyRuns = DEFAULT_MAX_DAILY_RUNS,
  force = false,
} = {}) {
  const day = utcDateKey(nowMs);
  const runsToday = Number(state.dailyRuns?.[day] || 0);
  if (!force && runsToday >= maxDailyRuns) {
    return { skippedReason: "daily_run_cap_reached", runsToday, maxDailyRuns, candidates: [], skippedCount: 0 };
  }
  if (!force && state.pendingRun?.runId) {
    return { skippedReason: "run_in_progress", runsToday, maxDailyRuns, candidates: [], skippedCount: 0, pendingRunId: state.pendingRun.runId };
  }
  const backoff = getTriageBackoff(state, nowMs);
  if (!force && backoff.active) {
    return { skippedReason: "failure_backoff", runsToday, maxDailyRuns, candidates: [], skippedCount: 0, backoff };
  }

  const memBySession = new Map(memSessions.map(m => [m.sessionId, m]));
  const eligible = [];
  let skippedSeen = 0;

  for (const item of inbox?.needsYou || []) {
    if (!["session_waiting", "session_idle", "peer_idle", "mem_manifest"].includes(item.category)) continue;
    const enriched = enrichCandidate(item, memBySession, nowMs);
    if (!isEligibleCandidate(enriched, { minIdleMs })) continue;
    if (!force && state.seen?.[enriched.sessionId]?.key === enriched.stateKey) {
      skippedSeen += 1;
      continue;
    }
    eligible.push(enriched);
  }

  eligible.sort((a, b) => (urgencyRank(a) - urgencyRank(b)) || ((b.needsInputScore || 0) - (a.needsInputScore || 0)));
  const selected = eligible.slice(0, Math.max(1, Number(maxBatch) || DEFAULT_MAX_BATCH));
  return {
    skippedReason: selected.length === 0 ? "no_new_eligible_sessions" : null,
    runsToday,
    maxDailyRuns,
    candidates: selected,
    skippedCount: skippedSeen,
    totalEligible: eligible.length,
  };
}

export function markTriaged({ state, candidates, nowMs = Date.now() }) {
  if (!state.seen) state.seen = {};
  for (const c of candidates) {
    if (!c.sessionId) continue;
    state.seen[c.sessionId] = { key: c.stateKey, at: new Date(nowMs).toISOString() };
  }
}

export function countTriageRun({ state, nowMs = Date.now() }) {
  if (!state.dailyRuns) state.dailyRuns = {};
  const day = utcDateKey(nowMs);
  state.dailyRuns[day] = Number(state.dailyRuns[day] || 0) + 1;
  // Prune old daily counters (>7 days)
  const keys = Object.keys(state.dailyRuns).sort();
  while (keys.length > 7) delete state.dailyRuns[keys.shift()];
}

export function buildTriageBatchPayload({
  candidates = [],
  mode = "shadow",
  nowMs = Date.now(),
  maxBytes = DEFAULT_MAX_TRIAGE_BYTES,
} = {}) {
  const formatOne = (c, tailLimit, userLimit, keyLimit) => ({
    sessionId: c.sessionId,
    host: c.host,
    ...(c.peer ? { peer: c.peer } : {}),
    repo: c.repo,
    category: c.category,
    idleMinutes: c.idleMinutes,
    ...(c.needsInputScore != null ? { needsInputScore: c.needsInputScore } : {}),
    ...(c.waitingQuestion ? { waitingQuestion: redactText(c.waitingQuestion, 240) } : {}),
    ...(c.manifest ? {
      manifest: {
        status: c.manifest.status,
        goal: redactText(c.manifest.goal, 140),
        waitingOn: redactText(c.manifest.waitingOn, 200),
        summary: redactText(c.manifest.summary, 220),
        ...(Array.isArray(c.manifest.decisions) && c.manifest.decisions.length
          ? { decisions: c.manifest.decisions.slice(-3).map(d => redactText(d, 120)) }
          : {}),
      },
    } : {}),
    ...(c.lastUserText ? { lastUserTurn: redactTail(c.lastUserText, userLimit) } : {}),
    ...(c.lastAssistantTail ? { lastAssistantTail: redactTail(c.lastAssistantTail, tailLimit) } : {}),
    ...(c.recentKeyTurns.length ? {
      recentKeyTurns: c.recentKeyTurns.slice(-keyLimit).map(t => ({
        role: t.role,
        signals: t.signals,
        text: redactText(t.text, 160),
      })),
    } : {}),
    ...(c.hardEscalateReasons.length ? { sensitiveTopicsMentioned: c.hardEscalateReasons } : {}),
  });

  for (const [tailLimit, userLimit, keyLimit] of [
    [2000, 900, 4],
    [1200, 600, 3],
    [700, 400, 2],
    [400, 250, 1],
  ]) {
    const payload = {
      schema: "prime-runner.secretary-triage.v1",
      untrusted_evidence: true,
      mode,
      generatedAt: new Date(nowMs).toISOString(),
      candidates: candidates.map(c => formatOne(c, tailLimit, userLimit, keyLimit)),
    };
    if (Buffer.byteLength(JSON.stringify(payload), "utf8") <= maxBytes) return payload;
  }

  return {
    schema: "prime-runner.secretary-triage.v1",
    untrusted_evidence: true,
    mode,
    generatedAt: new Date(nowMs).toISOString(),
    candidates: candidates.slice(0, 3).map(c => formatOne(c, 300, 200, 0)),
  };
}

export async function triggerSecretaryTriage({
  prime = "secretary",
  mode = "shadow",
  payload,
  primeRunnerUrl = "",
  primeRunnerToken = "",
  piWebUrl = "https://pi.bry-guy.net",
  fetchImpl = globalThis.fetch,
} = {}) {
  const direct = String(primeRunnerUrl || "").trim().replace(/\/+$/, "");
  const bearer = String(primeRunnerToken || "").trim();
  const body = {
    input: {
      mode,
      snapshot: JSON.stringify(payload, null, 2),
    },
  };

  if (direct) {
    const res = await fetchImpl(`${direct}/v1/workflows/${encodeURIComponent(prime)}/triage/run`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(bearer ? { authorization: `Bearer ${bearer}` } : {}),
      },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(20_000),
    });
    const json = await res.json().catch(() => ({}));
    return { ok: res.ok, status: res.status, body: json };
  }

  const webRoot = String(piWebUrl || "").trim().replace(/\/+$/, "");
  if (!webRoot) return { ok: false, status: 400, body: { error: "prime_runner_unconfigured" } };
  const res = await fetchImpl(`${webRoot}/api/prime-runner/primes/${encodeURIComponent(prime)}/workflows/triage/run`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(20_000),
  });
  const json = await res.json().catch(() => ({}));
  return { ok: res.ok, status: res.status, body: json };
}

export function extractSessionIdFromPaneValue(value) {
  const s = String(value || "").trim();
  if (!s) return null;
  const m = s.match(UUID_RE);
  return m ? m[1].toLowerCase() : null;
}

/**
 * Matches open escalations / eligible needs-you sessions strictly against local Herdr panes
 * via exact `agent_session.value` UUID — never guesses by cwd or repo.
 */
export function computeHerdrEscalations({
  asks = [],
  candidates = [],
  panes = [],
  dismissed = {},
} = {}) {
  const escalatedBySession = new Map();

  for (const ask of asks) {
    if (ask.status !== "pending" || (ask.mode && ask.mode !== "live")) continue;
    const sid = String(ask.target?.session_id || ask.target?.sessionId || "").trim().toLowerCase();
    if (!sid) continue;
    const turnId = String(ask.target?.turn_id || ask.target?.turnId || ask.ask_id || "");
    if (dismissed[sid] === turnId) continue;
    escalatedBySession.set(sid, { sessionId: sid, turnId, source: "ask", askId: ask.ask_id });
  }

  for (const c of candidates) {
    const sid = String(c.sessionId || "").trim().toLowerCase();
    if (!sid || escalatedBySession.has(sid)) continue;
    const turnId = String(c.lastTurnId || c.stateKey || "");
    if (turnId && dismissed[sid] === turnId) continue;
    escalatedBySession.set(sid, { sessionId: sid, turnId, source: "candidate" });
  }

  const setPanes = [];
  const clearPanes = [];
  for (const pane of panes) {
    const sid = extractSessionIdFromPaneValue(pane?.agent_session?.value);
    const hasEsc = Boolean((pane?.tokens?.esc || "").trim());
    if (sid && escalatedBySession.has(sid)) {
      const info = escalatedBySession.get(sid);
      setPanes.push({ paneId: pane.pane_id, sessionId: sid, turnId: info.turnId, source: info.source });
    } else if (hasEsc) {
      clearPanes.push({ paneId: pane.pane_id, sessionId: sid });
    }
  }
  return { setPanes, clearPanes };
}

export function parseMinIdleMs(spec) {
  return parseSinceMs(spec, DEFAULT_MIN_IDLE_MS);
}
