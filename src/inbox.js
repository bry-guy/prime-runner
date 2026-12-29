// Unified CLI session & ask triage engine (zero external npm dependencies).
// Joins prime-runner asks/runs, pi-web remoteSessions, local switchboard peers, and read-only mem.db.
import { createHash, randomBytes } from "node:crypto";
import { existsSync, lstatSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";

const DEFAULT_SINCE_MS = 72 * 3600 * 1000;
const FAILED_RUN_WINDOW_MS = 24 * 3600 * 1000;
const DEFAULT_MAX_SNAPSHOT_BYTES = 32_000;

const SECRET_PATTERNS = [
  [/Bearer\s+[A-Za-z0-9._~+/=-]{12,}/gi, "Bearer [REDACTED]"],
  [/\b(?:sk|pk)_(?:live|test)_[A-Za-z0-9]{16,}\b/g, "[REDACTED_KEY]"],
  [/\bsk-(?:ant-|proj-)?[A-Za-z0-9_-]{20,}\b/g, "[REDACTED_KEY]"],
  [/\bAIza[0-9A-Za-z_-]{20,}\b/g, "[REDACTED_GOOGLE_KEY]"],
  [/\b(?:ghp|gho|ghu|ghs|ghr|github_pat)_[A-Za-z0-9_]{20,}\b/g, "[REDACTED_GH_TOKEN]"],
  [/\bxox[baprs]-[A-Za-z0-9-]{16,}\b/g, "[REDACTED_SLACK_TOKEN]"],
  [/\beyJ[A-Za-z0-9_-]{12,}\.[A-Za-z0-9_-]{12,}\.[A-Za-z0-9_-]{8,}\b/g, "[REDACTED_JWT]"],
  [/(\b[A-Z0-9_]*(?:TOKEN|SECRET|API_KEY|PASSWORD|PRIVATE_KEY)\s*[=:]\s*)(?:"[^"]*"|'[^']*'|[^\s,;]+)/gi, "$1[REDACTED]"],
];

export function redactText(text, maxLen = 240) {
  let out = String(text || "").replace(/\s+/g, " ").trim();
  for (const [pattern, replacement] of SECRET_PATTERNS) {
    out = out.replace(pattern, replacement);
  }
  if (maxLen > 0 && out.length > maxLen) {
    return `${out.slice(0, Math.max(1, maxLen - 1)).trimEnd()}…`;
  }
  return out;
}

export function parseSinceMs(spec, fallbackMs = DEFAULT_SINCE_MS) {
  if (typeof spec === "number" && Number.isFinite(spec) && spec > 0) return spec;
  const raw = String(spec || "").trim().toLowerCase();
  if (!raw) return fallbackMs;
  const m = raw.match(/^(\d+(?:\.\d+)?)\s*(s|m|h|d)?$/);
  if (!m) return fallbackMs;
  const n = Number(m[1]);
  const unit = m[2] || "h";
  const mult = unit === "s" ? 1000 : unit === "m" ? 60_000 : unit === "d" ? 86_400_000 : 3_600_000;
  return Math.max(60_000, Math.round(n * mult));
}

function normalizeHost(host, fallback = "") {
  const s = String(host || "").trim().toLowerCase();
  if (!s) return String(fallback || "").trim().toLowerCase();
  return s.split(".")[0];
}

function parsePeerIdentity(peer, localHost) {
  const address = String(peer.address || peer.name || "").trim();
  const scope = peer.scope || (address.startsWith("worker:") ? "worker" : address.includes("/") ? "remote" : "local");
  const sendOnly = peer.sendOnly === true || address.startsWith("worker:");
  let host = normalizeHost(peer.host, localHost);
  let rawName = address;
  if (address.includes("/")) {
    const idx = address.indexOf("/");
    host = normalizeHost(address.slice(0, idx), host);
    rawName = address.slice(idx + 1);
  }
  const slug = rawName.replace(/^(?:pi|cc|worker):/i, "").toLowerCase();
  return { address, name: String(peer.name || rawName), host, slug, scope, sendOnly, state: peer.state || null, pid: peer.pid ?? null };
}

function basenameLower(p) {
  const s = String(p || "").trim();
  if (!s) return "";
  return path.basename(s).toLowerCase();
}

function safeJsonParse(raw, fallback = null) {
  if (!raw || typeof raw !== "string") return fallback;
  try { return JSON.parse(raw); } catch { return fallback; }
}

function toTimestampMs(val) {
  if (typeof val === "number" && Number.isFinite(val)) return val > 1e12 ? val : val * 1000;
  if (typeof val === "string" && val.trim()) {
    const t = Date.parse(val);
    return Number.isFinite(t) ? t : 0;
  }
  return 0;
}

function formatAge(tsMs, nowMs) {
  if (!tsMs) return "?";
  const diffSec = Math.max(0, Math.floor((nowMs - tsMs) / 1000));
  if (diffSec < 60) return `${diffSec}s`;
  const diffMin = Math.floor(diffSec / 60);
  if (diffMin < 60) return `${diffMin}m`;
  const diffHr = Math.floor(diffMin / 60);
  if (diffHr < 48) return `${diffHr}h`;
  return `${Math.floor(diffHr / 24)}d`;
}

export async function fetchPrimeRunner({
  primeRunnerUrl = "",
  primeRunnerToken = "",
  piWebUrl = "https://pi.bry-guy.net",
  fetchImpl = globalThis.fetch,
} = {}) {
  const direct = String(primeRunnerUrl || "").trim().replace(/\/+$/, "");
  const bearer = String(primeRunnerToken || "").trim();
  const headers = bearer ? { authorization: `Bearer ${bearer}` } : {};

  if (direct) {
    try {
      const [asksRes, runsRes] = await Promise.all([
        fetchImpl(`${direct}/v1/asks?status=pending&limit=100`, { headers, signal: AbortSignal.timeout(10_000) }),
        fetchImpl(`${direct}/v1/runs?limit=30`, { headers, signal: AbortSignal.timeout(10_000) }),
      ]);
      const asksBody = asksRes.ok ? await asksRes.json().catch(() => ({})) : {};
      const runsBody = runsRes.ok ? await runsRes.json().catch(() => ({})) : {};
      return {
        ok: asksRes.ok || runsRes.ok,
        source: "direct",
        asks: Array.isArray(asksBody.asks) ? asksBody.asks : [],
        runs: Array.isArray(runsBody.runs) ? runsBody.runs : [],
        error: asksRes.ok && runsRes.ok ? null : `status_${asksRes.status}_${runsRes.status}`,
      };
    } catch (err) {
      return { ok: false, source: "direct", asks: [], runs: [], error: err?.message || String(err) };
    }
  }

  const webRoot = String(piWebUrl || "").trim().replace(/\/+$/, "");
  if (!webRoot) return { ok: false, source: "none", asks: [], runs: [], error: "unconfigured" };
  try {
    const res = await fetchImpl(`${webRoot}/api/prime-runner/overview`, { signal: AbortSignal.timeout(10_000) });
    if (!res.ok) return { ok: false, source: "pi-web", asks: [], runs: [], error: `status_${res.status}` };
    const body = await res.json().catch(() => ({}));
    const runs = Array.isArray(body.runs) ? body.runs : [];
    const asks = [];
    for (const run of runs) {
      for (const a of Array.isArray(run.approvals) ? run.approvals : []) {
        if (a.status === "pending" && (a.mode || "live") === "live") {
          asks.push({
            ask_id: a.ask_id || `${run.run_id}:${a.step_id}`,
            prime: a.prime || run.prime,
            kind: a.kind || "workflow_gate",
            mode: a.mode || "live",
            run_id: a.run_id || run.run_id,
            step_id: a.step_id,
            subject: a.subject || `${run.prime}/${run.workflow}:${a.step_id}`,
            prompt: a.prompt || "",
            recommendation: a.recommendation || "",
            options: a.options || [{ id: "approve", label: "Approve" }, { id: "reject", label: "Reject" }],
            target: a.target || {},
            status: a.status,
            created_at: a.created_at || run.created_at,
          });
        }
      }
    }
    return { ok: true, source: "pi-web", asks, runs, primes: body.primes || [], error: body.error || null };
  } catch (err) {
    return { ok: false, source: "pi-web", asks: [], runs: [], error: err?.message || String(err) };
  }
}

export async function fetchPiWebState({ piWebUrl = "https://pi.bry-guy.net", fetchImpl = globalThis.fetch } = {}) {
  const webRoot = String(piWebUrl || "").trim().replace(/\/+$/, "");
  if (!webRoot) return { ok: false, remoteSessions: [], remoteMachines: [], error: "unconfigured" };
  try {
    const res = await fetchImpl(`${webRoot}/api/state`, { signal: AbortSignal.timeout(10_000) });
    if (!res.ok) return { ok: false, remoteSessions: [], remoteMachines: [], error: `status_${res.status}` };
    const body = await res.json().catch(() => ({}));
    return {
      ok: true,
      remoteSessions: Array.isArray(body.remoteSessions) ? body.remoteSessions : [],
      remoteMachines: Array.isArray(body.remoteMachines) ? body.remoteMachines : [],
      error: null,
    };
  } catch (err) {
    return { ok: false, remoteSessions: [], remoteMachines: [], error: err?.message || String(err) };
  }
}

export function defaultSwitchboardSocket() {
  if (process.env.SWITCHBOARD_SOCKET) return process.env.SWITCHBOARD_SOCKET;
  const uid = process.getuid?.();
  return uid === undefined ? "" : `/tmp/cc-socks-${uid}/bridge.sock`;
}

export async function switchboardRequest({ socketPath = defaultSwitchboardSocket(), op, args = {}, timeoutMs = 4000, as = "" } = {}) {
  if (!socketPath || !existsSync(socketPath)) {
    return { ok: false, error: "switchboard_socket_missing", result: null };
  }
  const uid = process.getuid?.();
  try {
    const st = lstatSync(socketPath);
    if (!st.isSocket() || (uid !== undefined && st.uid !== uid) || (st.mode & 0o077) !== 0) {
      return { ok: false, error: "switchboard_socket_invalid", result: null };
    }
  } catch (err) {
    return { ok: false, error: err?.message || "switchboard_stat_failed", result: null };
  }

  return await new Promise(resolve => {
    const sock = net.createConnection(socketPath);
    sock.setEncoding("utf8");
    const rand = randomBytes(4).toString("hex");
    const register = {
      op: "register",
      preferredName: as ? `pi:${as}` : `pi:inbox-${rand}`,
      name: `pi:inbox-${rand}`,
      sessionKey: createHash("sha256").update(`inbox:${process.pid}:${rand}`).digest("hex"),
      remote: true,
      displayName: as || "inbox",
    };
    let buffer = "";
    let settled = false;
    let sentReq = false;
    let host = "";
    const finish = out => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      sock.destroy();
      resolve(out);
    };
    const timer = setTimeout(() => finish({ ok: false, error: "switchboard_timeout", result: null }), timeoutMs);

    sock.on("connect", () => sock.write(`${JSON.stringify(register)}\n`));
    sock.on("error", err => finish({ ok: false, error: err?.message || String(err), result: null }));
    sock.on("close", () => finish({ ok: false, error: "switchboard_closed", result: null }));
    sock.on("data", chunk => {
      buffer += chunk;
      for (let nl = buffer.indexOf("\n"); nl !== -1; nl = buffer.indexOf("\n")) {
        const line = buffer.slice(0, nl);
        buffer = buffer.slice(nl + 1);
        const frame = safeJsonParse(line, null);
        if (!frame) continue;
        if (frame.event === "ready" && !sentReq) {
          sentReq = true;
          host = typeof frame.host === "string" ? frame.host : "";
          sock.write(`${JSON.stringify({ ...args, id: 1, op })}\n`);
        } else if (frame.event === "error") {
          finish({ ok: false, error: String(frame.error || "switchboard_error"), result: null });
          return;
        } else if (frame.id === 1) {
          if (typeof frame.error === "string") {
            finish({ ok: false, error: frame.error, result: null, host });
          } else {
            finish({ ok: true, error: null, result: frame.result, host });
          }
          return;
        }
      }
    });
  });
}

export async function listSwitchboardPeers({ socketPath = defaultSwitchboardSocket(), timeoutMs = 4000 } = {}) {
  const res = await switchboardRequest({ socketPath, op: "list", timeoutMs });
  return {
    ok: res.ok,
    host: res.host || "",
    peers: Array.isArray(res.result) ? res.result : [],
    error: res.error,
  };
}

export async function sendSwitchboardDM({ socketPath = defaultSwitchboardSocket(), to, text, timeoutMs = 6000, as = "" } = {}) {
  return await switchboardRequest({ socketPath, op: "send", args: { to, text }, timeoutMs, as });
}

export async function readMemSessions({
  dbPath = process.env.MEM_DB || path.join(os.homedir(), ".local", "share", "mem", "mem.db"),
  sinceMs = DEFAULT_SINCE_MS,
  nowMs = Date.now(),
  localHost = normalizeHost(os.hostname(), "tau"),
} = {}) {
  if (!dbPath || !existsSync(dbPath)) {
    return { ok: false, sessions: [], error: "mem_db_missing" };
  }
  let db = null;
  try {
    const { DatabaseSync } = await import("node:sqlite");
    db = new DatabaseSync(dbPath, { readOnly: true });
    const cutoffIso = new Date(nowMs - sinceMs).toISOString();

    const sessionRows = db.prepare(`
      SELECT session_id, harness, repo, cwd, branch, worktree, started_at, updated_at, origin
        FROM sessions
       WHERE (parent_session_id IS NULL OR parent_session_id = '')
         AND updated_at >= ?
       ORDER BY updated_at DESC
       LIMIT 250
    `).all(cutoffIso);

    const latestTurns = db.prepare(`
      SELECT t.session_id, t.turn_id, t.seq, t.role, t.ts, t.repo, t.worktree,
             substr(COALESCE(NULLIF(t.prose_text, ''), t.text), 1, 320) AS snippet
        FROM turns t
        JOIN (
          SELECT session_id, MAX(seq) AS max_seq
            FROM turns
           GROUP BY session_id
        ) m ON m.session_id = t.session_id AND m.max_seq = t.seq
    `).all();
    const turnBySession = new Map(latestTurns.map(r => [r.session_id, r]));

    const latestAssistantTurns = db.prepare(`
      SELECT t.session_id, t.turn_id, t.ts,
             CASE
               WHEN length(COALESCE(NULLIF(t.prose_text, ''), t.text)) > 2400
               THEN substr(COALESCE(NULLIF(t.prose_text, ''), t.text), -2400)
               ELSE COALESCE(NULLIF(t.prose_text, ''), t.text)
             END AS tail_text
        FROM turns t
        JOIN (
          SELECT session_id, MAX(seq) AS max_seq
            FROM turns
           WHERE role = 'assistant'
           GROUP BY session_id
        ) m ON m.session_id = t.session_id AND m.max_seq = t.seq
    `).all();
    const lastAssistantBySession = new Map(latestAssistantTurns.map(r => [r.session_id, r]));

    const latestUserTurns = db.prepare(`
      SELECT t.session_id, t.ts AS last_user_ts,
             CASE
               WHEN length(COALESCE(NULLIF(t.prose_text, ''), t.text)) > 1200
               THEN substr(COALESCE(NULLIF(t.prose_text, ''), t.text), -1200)
               ELSE COALESCE(NULLIF(t.prose_text, ''), t.text)
             END AS tail_text
        FROM turns t
        JOIN (
          SELECT session_id, MAX(seq) AS max_seq
            FROM turns
           WHERE role = 'user'
           GROUP BY session_id
        ) m ON m.session_id = t.session_id AND m.max_seq = t.seq
    `).all();
    const lastUserBySession = new Map(latestUserTurns.map(r => [r.session_id, r]));

    const keyTurnRows = db.prepare(`
      SELECT t.session_id, t.turn_id, t.seq, t.role, t.ts,
             substr(COALESCE(NULLIF(t.prose_text, ''), t.text), 1, 220) AS snippet,
             group_concat(j.question_id || '=' || printf('%.2f', j.scalar_value), ',') AS signals
        FROM turns t
        JOIN judgments j ON j.turn_id = t.turn_id
       WHERE j.question_id IN ('sets_direction', 'commits_decision', 'needs_input', 'redirects_or_overrules', 'flags_risk')
         AND j.scalar_value >= 0.65
         AND t.ts >= ?
       GROUP BY t.turn_id
       ORDER BY t.session_id, t.seq DESC
    `).all(cutoffIso);
    const keyTurnsBySession = new Map();
    for (const r of keyTurnRows) {
      let arr = keyTurnsBySession.get(r.session_id);
      if (!arr) { arr = []; keyTurnsBySession.set(r.session_id, arr); }
      if (arr.length < 4) {
        arr.push({
          turnId: r.turn_id,
          role: r.role,
          ts: r.ts,
          signals: String(r.signals || "").split(",").filter(Boolean),
          text: redactText(r.snippet, 180),
        });
      }
    }
    for (const arr of keyTurnsBySession.values()) arr.reverse();

    const latestManifests = db.prepare(`
      SELECT m.session_id, m.manifest_id, m.revision, m.status, m.repo, m.branch, m.created_at, m.contract_json
        FROM manifests m
        JOIN (
          SELECT session_id, MAX(revision) AS max_rev
            FROM manifests
           GROUP BY session_id
        ) x ON x.session_id = m.session_id AND x.max_rev = m.revision
    `).all();
    const manifestBySession = new Map(latestManifests.map(r => [r.session_id, r]));

    const needsInputRows = db.prepare(`
      SELECT turn_id, scalar_value
        FROM judgments
       WHERE question_id = 'needs_input'
    `).all();
    const needsInputByTurn = new Map(needsInputRows.map(r => [r.turn_id, Number(r.scalar_value)]));

    const sessions = sessionRows.map(s => {
      const turn = turnBySession.get(s.session_id) || null;
      const lastAssistant = lastAssistantBySession.get(s.session_id) || null;
      const lastUser = lastUserBySession.get(s.session_id) || null;
      const manifest = manifestBySession.get(s.session_id) || null;
      const contract = manifest ? safeJsonParse(manifest.contract_json, {}) : null;
      const host = normalizeHost(s.origin, localHost);
      const rawAssistant = lastAssistant?.tail_text ? redactText(lastAssistant.tail_text, 0) : "";
      const lastAssistantTail = rawAssistant.length > 2000 ? `…${rawAssistant.slice(-1999).trimStart()}` : rawAssistant;
      const rawUser = lastUser?.tail_text ? redactText(lastUser.tail_text, 0) : "";
      const lastUserText = rawUser.length > 1000 ? `…${rawUser.slice(-999).trimStart()}` : rawUser;
      return {
        sessionId: s.session_id,
        harness: s.harness,
        host,
        repo: s.repo || turn?.repo || manifest?.repo || "",
        cwd: s.cwd || s.worktree || turn?.worktree || "",
        worktree: s.worktree || turn?.worktree || s.cwd || "",
        branch: s.branch || manifest?.branch || "",
        updatedAt: s.updated_at,
        lastUserTs: lastUser?.last_user_ts || null,
        lastUserText,
        lastAssistantTail,
        recentKeyTurns: keyTurnsBySession.get(s.session_id) || [],
        latestTurn: turn
          ? {
              turnId: turn.turn_id,
              role: turn.role,
              ts: turn.ts,
              snippet: redactText(turn.snippet, 200),
              needsInput: needsInputByTurn.has(turn.turn_id) ? needsInputByTurn.get(turn.turn_id) : null,
            }
          : null,
        latestManifest: manifest
          ? {
              manifestId: manifest.manifest_id,
              revision: manifest.revision,
              status: manifest.status,
              createdAt: manifest.created_at,
              goal: redactText(contract?.goal || "", 160),
              summary: redactText(contract?.summary || "", 220),
              waitingOn: redactText(contract?.waiting_on || contract?.waitingOn || "", 180),
              decisions: Array.isArray(contract?.decisions) ? contract.decisions.slice(-4).map(d => redactText(d, 140)) : [],
            }
          : null,
      };
    });

    return { ok: true, sessions, error: null };
  } catch (err) {
    return { ok: false, sessions: [], error: err?.message || String(err) };
  } finally {
    try { db?.close?.(); } catch {}
  }
}

function matchUniqueCandidate(candidates) {
  return candidates.length === 1 ? candidates[0] : null;
}

function summarizeRemoteQuestion(rs) {
  const q = rs.pendingQuestion;
  if (typeof q === "string" && q.trim()) return redactText(q, 200);
  if (q && typeof q === "object") {
    const first = Array.isArray(q.questions) ? q.questions[0]?.question : (q.question || q.prompt || q.title);
    if (first) return redactText(first, 200);
  }
  const dlg = rs.waitingDialog;
  if (typeof dlg === "string" && dlg.trim()) return redactText(dlg, 200);
  if (dlg && typeof dlg === "object") {
    const text = dlg.title || dlg.message || dlg.prompt || dlg.question;
    if (text) return redactText(text, 200);
  }
  return "";
}

function isTerminalManifest(mem) {
  const status = String(mem?.latestManifest?.status || "").toUpperCase();
  if (status !== "DONE" && status !== "PARKED") return false;
  const manifestTs = toTimestampMs(mem.latestManifest.createdAt);
  const lastTurnTs = toTimestampMs(mem.latestTurn?.ts);
  // If a newer turn arrived after DONE/PARKED, the session resumed.
  return !lastTurnTs || lastTurnTs <= manifestTs + 5000;
}

function hasUnresolvedManifest(mem, cutoffMs) {
  const status = String(mem?.latestManifest?.status || "").toUpperCase();
  if (status !== "NEEDS_YOU" && status !== "BLOCKED") return false;
  const manifestTs = toTimestampMs(mem.latestManifest.createdAt);
  if (manifestTs < cutoffMs) return false;
  const lastUserTs = toTimestampMs(mem.lastUserTs);
  return !lastUserTs || lastUserTs <= manifestTs + 5000;
}

function matchPeerToRemote(peer, remoteSessions, hostAliases) {
  const sameHost = remoteSessions.filter(rs => {
    const rHost = normalizeHost(rs.device);
    return rHost === peer.host || hostAliases.get(rHost) === peer.host;
  });
  const bySlug = sameHost.filter(rs => {
    const proj = String(rs.project || "").toLowerCase();
    const title = String(rs.title || "").toLowerCase();
    const base = basenameLower(rs.cwd || rs.cwdShort);
    return proj === peer.slug || title === peer.slug || base === peer.slug;
  });
  return matchUniqueCandidate(bySlug);
}

function matchPeerToMem(peer, allMemSessions, claimedSessionIds) {
  const sameHost = allMemSessions.filter(m => m.host === peer.host);
  const allMatches = sameHost.filter(m => {
    const repo = String(m.repo || "").toLowerCase();
    const base = basenameLower(m.worktree || m.cwd);
    return repo === peer.slug || base === peer.slug;
  });
  // Require global 1:1 uniqueness across ALL recent mem sessions on this host (not just unclaimed)
  // so generic home-dir slugs like "brain" never guess across multiple sessions.
  const unique = matchUniqueCandidate(allMatches);
  if (!unique || claimedSessionIds.has(unique.sessionId)) return null;
  return unique;
}

export function buildInbox({
  asks = [],
  runs = [],
  remoteSessions = [],
  switchboardPeers = [],
  memSessions = [],
  nowMs = Date.now(),
  sinceMs = DEFAULT_SINCE_MS,
  localHost = normalizeHost(os.hostname(), "tau"),
} = {}) {
  const cutoffMs = nowMs - sinceMs;
  const needsYou = [];
  const active = [];
  const quiet = [];

  const memBySessionId = new Map(memSessions.map(m => [m.sessionId, m]));
  const claimedSessionIds = new Set();
  const claimedRemoteIds = new Set();

  // 1) Pending live prime-runner asks & workflow approvals
  for (const ask of asks) {
    if (ask.status !== "pending" || (ask.mode && ask.mode !== "live")) continue;
    needsYou.push({
      priority: ask.kind === "workflow_gate" ? 1 : 2,
      category: ask.kind === "workflow_gate" ? "workflow_approval" : "prime_ask",
      id: ask.ask_id || ask.run_id,
      runId: ask.run_id || null,
      prime: ask.prime || "",
      subject: redactText(ask.subject || `${ask.prime || "prime"}: pending ask`, 140),
      summary: redactText(ask.prompt || "", 220),
      recommendation: redactText(ask.recommendation || "", 180),
      target: ask.target || {},
      updatedAtMs: toTimestampMs(ask.updated_at || ask.created_at),
      actionHint: `inbox decide ${ask.run_id || ask.ask_id} approve`,
    });
  }

  // 2) Failed Prime runs (last 24h, grouped per prime/workflow) and running/queued Prime runs
  const failedByWorkflow = new Map();
  for (const run of runs) {
    const ts = toTimestampMs(run.completed_at || run.updated_at || run.created_at);
    if (run.status === "failed" && ts >= nowMs - FAILED_RUN_WINDOW_MS) {
      const key = `${run.prime}/${run.workflow}`;
      const existing = failedByWorkflow.get(key);
      if (!existing) {
        failedByWorkflow.set(key, { run, ts, count: 1 });
      } else {
        existing.count += 1;
        if (ts > existing.ts) {
          existing.run = run;
          existing.ts = ts;
        }
      }
    } else if (run.status === "running" || run.status === "queued") {
      active.push({
        category: "prime_running",
        id: run.run_id,
        prime: run.prime,
        subject: `${run.prime}/${run.workflow} (${run.status})`,
        updatedAtMs: ts,
      });
    }
  }
  for (const { run, ts, count } of failedByWorkflow.values()) {
    needsYou.push({
      priority: 2,
      category: "prime_failed",
      id: run.run_id,
      prime: run.prime,
      subject: `${run.prime}/${run.workflow} failed${count > 1 ? ` (×${count} in 24h)` : ""}`,
      summary: redactText(run.error || "workflow failed", 200),
      updatedAtMs: ts,
    });
  }

  // Learn host aliases dynamically from exact sessionId joins (e.g. pi-web "macbookpro" -> mem/switchboard "mac").
  const hostAliases = new Map();
  for (const rs of remoteSessions) {
    if (!rs.sessionId) continue;
    const mem = memBySessionId.get(rs.sessionId);
    if (!mem) continue;
    const rHost = normalizeHost(rs.device, localHost);
    if (rHost && mem.host && rHost !== mem.host) {
      hostAliases.set(rHost, mem.host);
    }
  }

  // 3) Live pi-web remoteSessions (exact sessionId join to mem.db)
  const peerByRemoteId = new Map();
  const parsedPeers = switchboardPeers.map(p => parsePeerIdentity(p, localHost));
  const unmatchedPeers = [];
  for (const peer of parsedPeers) {
    if (peer.sendOnly) {
      quiet.push({
        category: "worker_peer",
        peer: peer.address,
        host: peer.host,
        subject: `${peer.address} (${peer.state || "send-only"})`,
      });
      continue;
    }
    const rs = matchPeerToRemote(peer, remoteSessions.filter(r => r.online !== false), hostAliases);
    if (rs) {
      peerByRemoteId.set(rs.id || rs.sessionId, peer);
    } else {
      unmatchedPeers.push(peer);
    }
  }

  for (const rs of remoteSessions) {
    if (rs.online === false) continue;
    const remoteKey = rs.id || rs.sessionId;
    claimedRemoteIds.add(remoteKey);
    const mem = rs.sessionId ? memBySessionId.get(rs.sessionId) || null : null;
    if (mem) claimedSessionIds.add(mem.sessionId);
    const peer = peerByRemoteId.get(remoteKey) || null;
    const host = normalizeHost(rs.device, localHost);
    const label = rs.title || rs.project || basenameLower(rs.cwdShort || rs.cwd) || rs.sessionId || "session";
    const updatedAtMs = toTimestampMs(rs.updatedAt) || toTimestampMs(mem?.latestTurn?.ts);

    if (rs.waiting || rs.waitingDialog || rs.pendingQuestion) {
      needsYou.push({
        priority: 3,
        category: "session_waiting",
        host,
        sessionId: rs.sessionId || null,
        peer: peer?.address || null,
        repo: rs.project || mem?.repo || "",
        subject: `${host}/${label} waiting for input`,
        summary: summarizeRemoteQuestion(rs) || mem?.latestManifest?.waitingOn || mem?.latestTurn?.snippet || "Waiting for user input",
        needsInputScore: mem?.latestTurn?.needsInput ?? null,
        updatedAtMs,
        actionHint: peer ? `inbox reply ${peer.address} "..."` : null,
      });
    } else if (rs.streaming) {
      active.push({
        category: "session_streaming",
        host,
        sessionId: rs.sessionId || null,
        peer: peer?.address || null,
        repo: rs.project || mem?.repo || "",
        subject: `${host}/${label} streaming`,
        updatedAtMs,
      });
    } else if (mem && isTerminalManifest(mem)) {
      quiet.push({
        category: "session_quiet",
        host,
        sessionId: rs.sessionId || null,
        peer: peer?.address || null,
        repo: rs.project || mem.repo || "",
        subject: `${host}/${label} (${mem.latestManifest.status})`,
        summary: mem.latestManifest.summary || "",
        updatedAtMs,
      });
    } else {
      needsYou.push({
        priority: 4,
        category: "session_idle",
        host,
        sessionId: rs.sessionId || null,
        peer: peer?.address || null,
        repo: rs.project || mem?.repo || "",
        subject: `${host}/${label} idle`,
        summary: mem?.latestManifest?.waitingOn || mem?.latestManifest?.summary || mem?.latestTurn?.snippet || "Idle live session",
        manifestStatus: mem?.latestManifest?.status || null,
        lastRole: mem?.latestTurn?.role || null,
        needsInputScore: mem?.latestTurn?.needsInput ?? null,
        updatedAtMs,
        actionHint: peer ? `inbox reply ${peer.address} "..."` : null,
      });
    }
  }

  // 4) Unmatched live switchboard peers (strictly global 1:1 mem join only; ambiguous peers stay unjoined & visible)
  for (const peer of unmatchedPeers) {
    const mem = matchPeerToMem(peer, memSessions, claimedSessionIds);
    if (mem) claimedSessionIds.add(mem.sessionId);
    if (mem && isTerminalManifest(mem)) {
      quiet.push({
        category: "peer_quiet",
        host: peer.host,
        peer: peer.address,
        sessionId: mem.sessionId,
        repo: mem.repo,
        subject: `${peer.address} (${mem.latestManifest.status})`,
        summary: mem.latestManifest.summary || "",
        updatedAtMs: toTimestampMs(mem.latestTurn?.ts),
      });
    } else {
      needsYou.push({
        priority: 4,
        category: "peer_idle",
        host: peer.host,
        peer: peer.address,
        sessionId: mem?.sessionId || null,
        repo: mem?.repo || "",
        subject: `${peer.address} live idle`,
        summary: mem?.latestManifest?.waitingOn || mem?.latestManifest?.summary || mem?.latestTurn?.snippet || "Live switchboard peer (no unique mem match)",
        manifestStatus: mem?.latestManifest?.status || null,
        lastRole: mem?.latestTurn?.role || null,
        needsInputScore: mem?.latestTurn?.needsInput ?? null,
        updatedAtMs: toTimestampMs(mem?.latestTurn?.ts),
        actionHint: `inbox reply ${peer.address} "..."`,
      });
    }
  }

  // 5) Offline/unattached mem sessions with unresolved NEEDS_YOU or BLOCKED manifests
  for (const mem of memSessions) {
    if (claimedSessionIds.has(mem.sessionId)) continue;
    const ts = toTimestampMs(mem.latestManifest?.createdAt || mem.latestTurn?.ts || mem.updatedAt);
    if (hasUnresolvedManifest(mem, cutoffMs)) {
      needsYou.push({
        priority: 5,
        category: "mem_manifest",
        host: mem.host,
        sessionId: mem.sessionId,
        repo: mem.repo,
        subject: `${mem.host}/${mem.repo || basenameLower(mem.worktree) || mem.sessionId.slice(0, 8)} [${mem.latestManifest.status}]`,
        summary: mem.latestManifest.waitingOn || mem.latestManifest.summary || mem.latestTurn?.snippet || "",
        manifestStatus: mem.latestManifest.status,
        updatedAtMs: ts,
      });
    } else {
      quiet.push({
        category: "mem_quiet",
        host: mem.host,
        sessionId: mem.sessionId,
        repo: mem.repo,
        subject: `${mem.host}/${mem.repo || mem.sessionId.slice(0, 8)}${mem.latestManifest ? ` (${mem.latestManifest.status})` : ""}`,
        updatedAtMs: ts,
      });
    }
  }

  needsYou.sort((a, b) => (a.priority - b.priority) || ((b.updatedAtMs || 0) - (a.updatedAtMs || 0)));
  active.sort((a, b) => (b.updatedAtMs || 0) - (a.updatedAtMs || 0));
  quiet.sort((a, b) => (b.updatedAtMs || 0) - (a.updatedAtMs || 0));

  return {
    generatedAt: new Date(nowMs).toISOString(),
    counts: { needsYou: needsYou.length, active: active.length, quiet: quiet.length },
    needsYou,
    active,
    quiet,
  };
}

export function formatInboxText(inbox, { showAll = false, nowMs = Date.now(), sources = null } = {}) {
  const lines = [];
  lines.push(`INBOX — ${inbox.counts.needsYou} needs you · ${inbox.counts.active} active · ${inbox.counts.quiet} quiet`);
  if (sources) {
    const statusParts = Object.entries(sources).map(([k, v]) => `${k}:${v.ok ? "ok" : (v.error || "off")}`);
    lines.push(`Sources: ${statusParts.join(" | ")}`);
  }

  lines.push("");
  lines.push(`NEEDS YOU (${inbox.needsYou.length})`);
  if (inbox.needsYou.length === 0) {
    lines.push("  (nothing waiting on you)");
  } else {
    for (const item of inbox.needsYou) {
      const age = item.updatedAtMs ? ` (${formatAge(item.updatedAtMs, nowMs)})` : "";
      const tag = `[${item.category}]`;
      lines.push(`  • ${tag} ${item.subject}${age}`);
      if (item.summary) lines.push(`    ${item.summary}`);
      if (item.recommendation) lines.push(`    Rec: ${item.recommendation}`);
      const meta = [
        item.id ? `id=${item.id}` : null,
        item.peer ? `peer=${item.peer}` : null,
        item.sessionId ? `session=${item.sessionId.slice(0, 12)}` : null,
        item.needsInputScore != null ? `needs_input=${item.needsInputScore.toFixed(2)}` : null,
        item.actionHint ? `next: ${item.actionHint}` : null,
      ].filter(Boolean);
      if (meta.length) lines.push(`    ${meta.join(" · ")}`);
    }
  }

  if (inbox.active.length > 0) {
    lines.push("");
    lines.push(`ACTIVE (${inbox.active.length})`);
    for (const item of inbox.active) {
      const age = item.updatedAtMs ? ` (${formatAge(item.updatedAtMs, nowMs)})` : "";
      lines.push(`  • [${item.category}] ${item.subject}${age}`);
    }
  }

  if (showAll && inbox.quiet.length > 0) {
    lines.push("");
    lines.push(`QUIET / PARKED (${inbox.quiet.length})`);
    for (const item of inbox.quiet.slice(0, 30)) {
      const age = item.updatedAtMs ? ` (${formatAge(item.updatedAtMs, nowMs)})` : "";
      lines.push(`  • [${item.category}] ${item.subject}${age}`);
    }
    if (inbox.quiet.length > 30) lines.push(`  … +${inbox.quiet.length - 30} more`);
  }

  return lines.join("\n");
}

export function buildBoundedSnapshot(inbox, { maxBytes = DEFAULT_MAX_SNAPSHOT_BYTES } = {}) {
  const sanitizeItem = (item, maxSummary) => ({
    category: item.category,
    ...(item.id ? { id: item.id } : {}),
    ...(item.prime ? { prime: item.prime } : {}),
    ...(item.host ? { host: item.host } : {}),
    ...(item.peer ? { peer: item.peer } : {}),
    ...(item.repo ? { repo: item.repo } : {}),
    ...(item.sessionId ? { sessionId: item.sessionId } : {}),
    subject: redactText(item.subject || "", 120),
    ...(item.summary ? { summary: redactText(item.summary, maxSummary) } : {}),
    ...(item.recommendation ? { recommendation: redactText(item.recommendation, 140) } : {}),
    ...(item.manifestStatus ? { manifestStatus: item.manifestStatus } : {}),
    ...(item.needsInputScore != null ? { needsInputScore: item.needsInputScore } : {}),
    ...(item.updatedAtMs ? { updatedAt: new Date(item.updatedAtMs).toISOString() } : {}),
  });

  const makePayload = (needsLimit, activeLimit, maxSummary) => ({
    schema: "prime-runner.inbox-snapshot.v1",
    untrusted_evidence: true,
    generatedAt: inbox.generatedAt,
    counts: inbox.counts,
    needsYou: inbox.needsYou.slice(0, needsLimit).map(i => sanitizeItem(i, maxSummary)),
    active: inbox.active.slice(0, activeLimit).map(i => sanitizeItem(i, 80)),
  });

  for (const [needsLimit, activeLimit, maxSummary] of [
    [40, 20, 180],
    [25, 15, 120],
    [15, 10, 80],
    [8, 5, 50],
  ]) {
    const payload = makePayload(needsLimit, activeLimit, maxSummary);
    const json = JSON.stringify(payload);
    if (Buffer.byteLength(json, "utf8") <= maxBytes) return payload;
  }
  return makePayload(5, 0, 40);
}

export async function decideRemoteAsk({
  id,
  choice,
  note = "",
  by = "cli",
  primeRunnerUrl = "",
  primeRunnerToken = "",
  piWebUrl = "https://pi.bry-guy.net",
  fetchImpl = globalThis.fetch,
} = {}) {
  const direct = String(primeRunnerUrl || "").trim().replace(/\/+$/, "");
  const bearer = String(primeRunnerToken || "").trim();
  const headers = {
    "content-type": "application/json",
    ...(bearer ? { authorization: `Bearer ${bearer}` } : {}),
  };

  if (direct) {
    const isRun = String(id).startsWith("run_") && (choice === "approve" || choice === "reject");
    const url = isRun
      ? `${direct}/v1/runs/${encodeURIComponent(id)}/${choice}`
      : `${direct}/v1/asks/${encodeURIComponent(id)}/decide`;
    const body = isRun ? { by, note } : { choice, by, note };
    const res = await fetchImpl(url, { method: "POST", headers, body: JSON.stringify(body), signal: AbortSignal.timeout(15_000) });
    const json = await res.json().catch(() => ({}));
    return { ok: res.ok, status: res.status, body: json };
  }

  const webRoot = String(piWebUrl || "").trim().replace(/\/+$/, "");
  if (!webRoot) return { ok: false, status: 400, body: { error: "prime_runner_unconfigured" } };
  if (choice !== "approve" && choice !== "reject") {
    return { ok: false, status: 400, body: { error: "direct_prime_runner_required_for_custom_choice" } };
  }
  const res = await fetchImpl(`${webRoot}/api/prime-runner/runs/${encodeURIComponent(id)}/${choice}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ by, note }),
    signal: AbortSignal.timeout(15_000),
  });
  const json = await res.json().catch(() => ({}));
  return { ok: res.ok, status: res.status, body: json };
}

export async function dismissRemoteAsk({
  id,
  note = "",
  by = "cli",
  primeRunnerUrl = "",
  primeRunnerToken = "",
  fetchImpl = globalThis.fetch,
} = {}) {
  const direct = String(primeRunnerUrl || "").trim().replace(/\/+$/, "");
  if (!direct) return { ok: false, status: 400, body: { error: "prime_runner_url_required" } };
  const bearer = String(primeRunnerToken || "").trim();
  const res = await fetchImpl(`${direct}/v1/asks/${encodeURIComponent(id)}/dismiss`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      ...(bearer ? { authorization: `Bearer ${bearer}` } : {}),
    },
    body: JSON.stringify({ by, note }),
    signal: AbortSignal.timeout(15_000),
  });
  const json = await res.json().catch(() => ({}));
  return { ok: res.ok, status: res.status, body: json };
}
