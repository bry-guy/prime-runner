#!/usr/bin/env node
// Unified CLI for live session + prime-runner ask triage, shadow secretary runs, and Herdr sync.
// Usage:
//   inbox [--all] [--since 72h] [--json]
//   inbox snapshot [--since 72h]
//   inbox triage [--prime secretary] [--mode shadow] [--dry-run] [--force] [--max 5] [--min-idle 3m] [--json]
//   inbox triage --mode live [--no-send]
//   inbox handled [--since 24h]
//   inbox dm [on|off|status]
//   inbox herdr-sync [--dry-run] [--ttl-ms 120000]
//   inbox decide <ask_id_or_run_id> <approve|reject|choice> [--note "..."] [--by cli]
//   inbox dismiss <ask_id> [--note "..."] [--by cli]
//   inbox reply <peer> "<text>"
import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import {
  buildBoundedSnapshot,
  buildInbox,
  decideRemoteAsk,
  defaultSwitchboardSocket,
  dismissRemoteAsk,
  fetchPiWebState,
  fetchPrimeRunner,
  formatInboxText,
  listSwitchboardPeers,
  parseSinceMs,
  readMemSessions,
  sendSwitchboardDM,
} from "../src/inbox.js";
import {
  buildTriageBatchPayload,
  computeHerdrEscalations,
  countTriageRun,
  DEFAULT_DISMISSED_PATH,
  DEFAULT_MAX_BATCH,
  DEFAULT_MAX_DAILY_RUNS,
  DEFAULT_STATE_PATH,
  loadJsonFile,
  loadTriageState,
  markTriaged,
  parseMinIdleMs,
  recordAutoDM,
  saveJsonFile,
  selectTriageCandidates,
  triggerSecretaryTriage,
} from "../src/triage.js";
import {
  acquireLock,
  appendReceipt,
  DEFAULT_DM_OFF_PATH,
  DEFAULT_LOCK_PATH,
  DEFAULT_MAX_DAILY_DMS,
  DEFAULT_RECEIPTS_PATH,
  fetchLiveSession,
  gateDecision,
  parseDecisions,
  parseDeployMergeOk,
  quotaResetAt,
  readReceipts,
  waitForRun,
} from "../src/secretary-dm.js";

const BOOL_FLAGS = new Set(["--all", "--json", "--help", "-h", "--dry-run", "--force", "--no-send"]);

function parseArgs(argv) {
  const positional = [];
  const flags = {};
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (BOOL_FLAGS.has(arg)) {
      flags[arg.replace(/^-+/, "")] = true;
    } else if (arg.startsWith("--") && i + 1 < argv.length) {
      flags[arg.slice(2)] = argv[++i];
    } else {
      positional.push(arg);
    }
  }
  return { positional, flags };
}

function usage() {
  console.log([
    "Usage:",
    "  inbox [--all] [--since 72h] [--json]            Show unified needs-you / active triage inbox",
    "  inbox snapshot [--since 72h]                    Emit bounded (<32 KB) redacted JSON snapshot",
    "  inbox triage [--prime secretary] [--mode shadow] [--dry-run] [--force] [--max 5] [--min-idle 3m]",
    "                                                  Filter & send changed sessions to secretary/triage",
    "  inbox triage --mode live [--no-send]            Same, then DM sessions whose routine asks pass every check",
    "  inbox handled [--since 24h]                     What secretary sent, and what it wanted to send but was blocked",
    "  inbox dm [on|off|status]                        Kill switch for secretary DMs",
    "  inbox herdr-sync [--dry-run] [--ttl-ms 120000]  Stamp custom:secretary esc token on matching Herdr panes",
    "  inbox decide <id> <approve|reject|choice> [--note '...'] [--by cli]",
    "  inbox dismiss <ask_id> [--note '...'] [--by cli]",
    "  inbox reply <peer> <text>                       Send DM via switchboard & auto-dismiss matching ask",
    "",
    "Environment:",
    "  PRIME_RUNNER_URL / PRIME_RUNNER_TOKEN           Direct prime-runner API (optional)",
    "  PI_WEB_URL                                      pi-web base URL (default: https://pi.bry-guy.net)",
    "  SWITCHBOARD_SOCKET                              Local switchboard Unix socket",
    "  MEM_DB                                          Read-only mem.db path (default: ~/.local/share/mem/mem.db)",
    "  INBOX_STATE_FILE                                Dedupe/daily-cap state JSON path",
    "  INBOX_MAX_DAILY_DMS                             Daily secretary DM ceiling (default: 20)",
    "  INBOX_DEPLOY_MERGE_OK                           Comma-separated owner/repo list whose merges may deploy without Bryan (default: bry-guy/pi-web,bry-guy/pi-sync,bry-guy/prime-runner)",
    "  INBOX_MAX_DAILY_RUNS                            Daily triage run ceiling (default: 40)",
  ].join("\n"));
}

async function loadAllSources({ env, sinceMs }) {
  const primeRunnerUrl = env.PRIME_RUNNER_URL || "";
  const primeRunnerToken = env.PRIME_RUNNER_TOKEN || "";
  const piWebUrl = env.PI_WEB_URL ?? "https://pi.bry-guy.net";
  const socketPath = env.SWITCHBOARD_SOCKET || defaultSwitchboardSocket();
  const dbPath = env.MEM_DB || undefined;

  const [pr, web, sb, mem] = await Promise.all([
    fetchPrimeRunner({ primeRunnerUrl, primeRunnerToken, piWebUrl }),
    fetchPiWebState({ piWebUrl }),
    listSwitchboardPeers({ socketPath }),
    readMemSessions({ dbPath, sinceMs }),
  ]);

  const inbox = buildInbox({
    asks: pr.asks,
    runs: pr.runs,
    remoteSessions: web.remoteSessions,
    switchboardPeers: sb.peers,
    memSessions: mem.sessions,
    sinceMs,
    localHost: sb.host || undefined,
  });

  return {
    inbox,
    asks: pr.asks,
    memSessions: mem.sessions,
    sources: {
      primeRunner: { ok: pr.ok, source: pr.source, error: pr.error },
      piWeb: { ok: web.ok, count: web.remoteSessions.length, error: web.error },
      switchboard: { ok: sb.ok, count: sb.peers.length, error: sb.error },
      mem: { ok: mem.ok, count: mem.sessions.length, error: mem.error },
    },
  };
}

function dmPaths(env) {
  return {
    receipts: env.INBOX_RECEIPTS_FILE || DEFAULT_RECEIPTS_PATH,
    off: env.INBOX_DM_OFF_FILE || DEFAULT_DM_OFF_PATH,
    lock: env.INBOX_LOCK_FILE || DEFAULT_LOCK_PATH,
  };
}

async function applyDecision({ env, flags, state, statePath, decision, candidate }) {
  const paths = dmPaths(env);
  const base = {
    at: new Date().toISOString(),
    sessionId: decision.sessionId,
    peer: candidate?.peer || null,
    kind: decision.kind || null,
    quote: String(decision.quote || "").slice(0, 300),
    reason: String(decision.reason || "").slice(0, 300),
  };
  let gate;
  try {
    const live = candidate ? await fetchLiveSession({ sessionId: candidate.sessionId, piWebUrl: env.PI_WEB_URL ?? undefined }) : null;
    gate = await gateDecision({
      decision,
      candidate,
      live,
      state,
      maxDailyDms: Number(env.INBOX_MAX_DAILY_DMS || DEFAULT_MAX_DAILY_DMS),
      deployOk: parseDeployMergeOk(env.INBOX_DEPLOY_MERGE_OK),
    });
  } catch (err) {
    gate = { send: false, reasons: [`check_failed: ${err?.message || err}`.slice(0, 200)] };
  }
  let receipt;
  if (!gate.send) receipt = { ...base, status: "blocked", reasons: gate.reasons };
  else if (flags["no-send"]) receipt = { ...base, status: "would_send", text: gate.text };
  else if (existsSync(paths.off)) receipt = { ...base, status: "blocked", reasons: ["dms_off"] };
  else {
    // Recorded before sending: a crash may lose a DM but can never repeat one.
    recordAutoDM({ state, sessionId: candidate.sessionId, turnId: gate.turnId });
    saveJsonFile(statePath, state);
    const sent = await sendSwitchboardDM({ socketPath: env.SWITCHBOARD_SOCKET || defaultSwitchboardSocket(), to: candidate.peer, text: gate.text, as: "secretary" });
    receipt = { ...base, status: sent.ok ? "sent" : "send_failed", text: gate.text, ...(sent.ok ? { delivery: sent.result } : { reasons: [sent.error] }) };
  }
  if (!flags["no-send"]) appendReceipt(paths.receipts, receipt);
  return receipt;
}

async function handleTriage({ env, flags }) {
  const mode = flags.mode || "shadow";
  if (!["shadow", "live"].includes(mode)) throw new Error("--mode must be shadow or live");
  if (flags["dry-run"]) return await runTriage({ env, flags, mode });
  const paths = dmPaths(env);
  if (mode === "live" && !flags["no-send"] && existsSync(paths.off)) {
    console.log("triage: skipped (secretary DMs are off; `inbox dm on` to resume)");
    return;
  }
  const release = acquireLock(paths.lock);
  if (!release) {
    console.log("triage: skipped (another run is in progress)");
    return;
  }
  try {
    await runTriage({ env, flags, mode });
  } finally {
    release();
  }
}

/** Quota notices need no model: skip them until the reset, then nudge. */
function splitQuota(selection, memSessions, nowMs = Date.now()) {
  const mem = new Map(memSessions.map(m => [m.sessionId, m]));
  const ready = [];
  const rest = [];
  for (const c of selection.candidates) {
    const turn = mem.get(c.sessionId)?.latestTurn;
    const resetAt = turn?.role === "assistant" ? quotaResetAt(c.lastAssistantTail, Date.parse(turn.ts)) : null;
    if (resetAt === null) rest.push(c);
    else if (resetAt <= nowMs) ready.push(c);
  }
  return { ready, rest };
}

async function runTriage({ env, flags, mode }) {
  const sinceMs = parseSinceMs(flags.since);
  const minIdleMs = parseMinIdleMs(flags["min-idle"]);
  const maxBatch = Number(flags.max || DEFAULT_MAX_BATCH);
  const maxDailyRuns = Number(env.INBOX_MAX_DAILY_RUNS || DEFAULT_MAX_DAILY_RUNS);
  const statePath = env.INBOX_STATE_FILE || DEFAULT_STATE_PATH;
  const prime = flags.prime || "secretary";
  const force = Boolean(flags.force);
  const dryRun = Boolean(flags["dry-run"]);

  const { inbox, memSessions } = await loadAllSources({ env, sinceMs });
  const state = loadTriageState(statePath);
  const selection = selectTriageCandidates({
    inbox,
    memSessions,
    state,
    minIdleMs,
    maxBatch,
    maxDailyRuns,
    force,
  });

  if (selection.skippedReason) {
    const out = {
      ok: true,
      triggered: false,
      reason: selection.skippedReason,
      runsToday: selection.runsToday,
      maxDailyRuns: selection.maxDailyRuns,
      skippedSeen: selection.skippedCount,
    };
    console.log(flags.json ? JSON.stringify(out, null, 2) : `triage: skipped (${selection.skippedReason}; runsToday=${selection.runsToday}/${selection.maxDailyRuns}, unchanged=${selection.skippedCount})`);
    return;
  }

  const receipts = [];
  const quota = splitQuota(selection, memSessions);
  selection.candidates = quota.rest;
  if (mode === "live" && !dryRun) {
    for (const c of quota.ready) {
      const decision = { sessionId: c.sessionId, action: "reply", kind: "resume", confidence: "high", quote: c.lastAssistantTail, reason: "quota has reset" };
      receipts.push(await applyDecision({ env, flags, state, statePath, decision, candidate: c }));
    }
    if (!flags["no-send"]) {
      markTriaged({ state, candidates: quota.ready });
      saveJsonFile(statePath, state);
    }
  }
  if (selection.candidates.length === 0) {
    console.log(JSON.stringify({ ok: true, triggered: false, reason: "quota_only", quotaReady: quota.ready.length, receipts }, null, 2));
    return;
  }

  const payload = buildTriageBatchPayload({ candidates: selection.candidates, mode });
  const payloadBytes = Buffer.byteLength(JSON.stringify(payload), "utf8");

  if (dryRun) {
    const summary = {
      ok: true,
      dryRun: true,
      prime,
      mode,
      payloadBytes,
      runsToday: selection.runsToday,
      maxDailyRuns: selection.maxDailyRuns,
      candidates: selection.candidates.map(c => ({
        sessionId: c.sessionId,
        host: c.host,
        peer: c.peer,
        repo: c.repo,
        category: c.category,
        idleMinutes: c.idleMinutes,
        needsInputScore: c.needsInputScore,
        hardEscalate: c.hardEscalate,
        hardEscalateReasons: c.hardEscalateReasons,
        tailChars: c.lastAssistantTail.length,
        keyTurns: c.recentKeyTurns.length,
      })),
    };
    if (flags.json) {
      console.log(JSON.stringify({ ...summary, payload }, null, 2));
    } else {
      console.log(`triage [dry-run]: ${selection.candidates.length}/${selection.totalEligible} eligible sessions (${payloadBytes} bytes, runsToday=${selection.runsToday}/${selection.maxDailyRuns})`);
      for (const c of summary.candidates) {
        const guard = c.hardEscalate ? ` [HARD_ESCALATE: ${c.hardEscalateReasons.join(",")}]` : "";
        console.log(`  • ${c.host}/${c.repo || c.sessionId.slice(0, 8)} (${c.category}, idle=${c.idleMinutes ?? "?"}m, needs_input=${c.needsInputScore ?? "-"}, tail=${c.tailChars}c, keys=${c.keyTurns})${guard}`);
      }
    }
    return;
  }

  const res = await triggerSecretaryTriage({
    prime,
    mode,
    payload,
    primeRunnerUrl: env.PRIME_RUNNER_URL || "",
    primeRunnerToken: env.PRIME_RUNNER_TOKEN || "",
    piWebUrl: env.PI_WEB_URL ?? "https://pi.bry-guy.net",
  });
  if (!res.ok) {
    console.error(`triage trigger failed (${res.status}): ${JSON.stringify(res.body)}`);
    process.exitCode = 1;
    return;
  }

  countTriageRun({ state });
  saveJsonFile(statePath, state);
  if (mode === "live") {
    // Marked seen only after the reply parses, so a failed run retries within the daily cap.
    const reply = await waitForRun({ runId: res.body.runId, prime, piWebUrl: env.PI_WEB_URL ?? undefined });
    const bySession = new Map(selection.candidates.map(c => [c.sessionId, c]));
    for (const decision of parseDecisions(reply)) {
      if (decision.action !== "reply") continue;
      receipts.push(await applyDecision({ env, flags, state, statePath, decision, candidate: bySession.get(decision.sessionId) }));
    }
  }
  if (!flags["no-send"]) markTriaged({ state, candidates: selection.candidates });
  saveJsonFile(statePath, state);
  const out = {
    ok: true,
    triggered: true,
    prime,
    mode,
    candidates: selection.candidates.length,
    payloadBytes,
    run: res.body,
    ...(mode === "live" ? { receipts } : {}),
  };
  console.log(JSON.stringify(out, null, 2));
}

async function handleHerdrSync({ env, flags }) {
  const herdrBin = env.HERDR_BIN_PATH || "herdr";
  const ttlMs = Math.max(10_000, Number(flags["ttl-ms"] || 120_000));
  const dryRun = Boolean(flags["dry-run"]);
  const dismissedPath = env.INBOX_DISMISSED_FILE || DEFAULT_DISMISSED_PATH;

  const rawPanes = execFileSync(herdrBin, ["pane", "list"], { encoding: "utf8", timeout: 5000 });
  const panes = JSON.parse(rawPanes || "{}")?.result?.panes || [];
  const sinceMs = parseSinceMs(flags.since);
  const { inbox, asks, memSessions } = await loadAllSources({ env, sinceMs });
  const selection = selectTriageCandidates({
    inbox,
    memSessions,
    minIdleMs: parseMinIdleMs(flags["min-idle"]),
    maxBatch: 50,
    force: true,
  });
  const dismissed = loadJsonFile(dismissedPath, {});
  const { setPanes, clearPanes } = computeHerdrEscalations({
    asks,
    candidates: selection.candidates,
    panes,
    dismissed,
  });

  if (!dryRun) {
    for (const p of setPanes) {
      execFileSync(herdrBin, [
        "pane", "report-metadata", p.paneId,
        "--source", "custom:secretary",
        "--token", "esc=⚑",
        "--token", `esc_turn=${p.turnId}`,
        "--ttl-ms", String(ttlMs),
      ], { encoding: "utf8", timeout: 5000 });
    }
    for (const p of clearPanes) {
      execFileSync(herdrBin, [
        "pane", "report-metadata", p.paneId,
        "--source", "custom:secretary",
        "--clear-token", "esc",
        "--clear-token", "esc_turn",
      ], { encoding: "utf8", timeout: 5000 });
    }
  }

  console.log(JSON.stringify({ ok: true, dryRun, ttlMs, setPanes, clearPanes }, null, 2));
}

async function main() {
  const { positional, flags } = parseArgs(process.argv.slice(2));
  if (flags.help || flags.h) {
    usage();
    return;
  }

  const cmd = positional[0] || "list";
  const env = process.env;

  if (cmd === "list" || cmd === "inbox" || cmd === "snapshot") {
    const sinceMs = parseSinceMs(flags.since);
    const { inbox, sources } = await loadAllSources({ env, sinceMs });
    if (cmd === "snapshot") {
      console.log(JSON.stringify(buildBoundedSnapshot(inbox), null, 2));
      return;
    }
    if (flags.json) {
      console.log(JSON.stringify({ ...inbox, sources }, null, 2));
      return;
    }
    console.log(formatInboxText(inbox, { showAll: Boolean(flags.all), sources }));
    return;
  }

  if (cmd === "triage") {
    await handleTriage({ env, flags });
    return;
  }

  if (cmd === "handled") {
    const rows = readReceipts(dmPaths(env).receipts, Date.now() - parseSinceMs(flags.since, 24 * 3_600_000));
    if (flags.json) console.log(JSON.stringify(rows, null, 2));
    else if (!rows.length) console.log("secretary: nothing sent or blocked");
    else for (const r of rows) console.log(`${r.at.slice(0, 16)}Z ${r.status.toUpperCase()} ${r.peer || r.sessionId} ${r.kind}: "${r.quote.slice(0, 100)}"${r.reasons ? ` [${r.reasons.join(", ")}]` : ""}`);
    return;
  }

  if (cmd === "dm") {
    const { off } = dmPaths(env);
    if (positional[1] === "off") {
      mkdirSync(path.dirname(off), { recursive: true });
      writeFileSync(off, `${new Date().toISOString()}\n`);
    } else if (positional[1] === "on") rmSync(off, { force: true });
    console.log(`secretary DMs: ${existsSync(off) ? "off" : "on"}`);
    return;
  }

  if (cmd === "herdr-sync") {
    await handleHerdrSync({ env, flags });
    return;
  }

  if (cmd === "decide") {
    const id = positional[1];
    const choice = positional[2];
    if (!id || !choice) {
      console.error("Usage: inbox decide <ask_id_or_run_id> <approve|reject|choice> [--note '...']");
      process.exitCode = 2;
      return;
    }
    const res = await decideRemoteAsk({
      id,
      choice,
      note: flags.note || "",
      by: flags.by || "cli",
      primeRunnerUrl: env.PRIME_RUNNER_URL || "",
      primeRunnerToken: env.PRIME_RUNNER_TOKEN || "",
      piWebUrl: env.PI_WEB_URL ?? "https://pi.bry-guy.net",
    });
    if (!res.ok) {
      console.error(`decide failed (${res.status}): ${JSON.stringify(res.body)}`);
      process.exitCode = 1;
      return;
    }
    console.log(JSON.stringify(res.body, null, 2));
    return;
  }

  if (cmd === "dismiss") {
    const id = positional[1];
    if (!id) {
      console.error("Usage: inbox dismiss <ask_id> [--note '...']");
      process.exitCode = 2;
      return;
    }
    const res = await dismissRemoteAsk({
      id,
      note: flags.note || "",
      by: flags.by || "cli",
      primeRunnerUrl: env.PRIME_RUNNER_URL || "",
      primeRunnerToken: env.PRIME_RUNNER_TOKEN || "",
    });
    if (!res.ok) {
      console.error(`dismiss failed (${res.status}): ${JSON.stringify(res.body)}`);
      process.exitCode = 1;
      return;
    }
    console.log(JSON.stringify(res.body, null, 2));
    return;
  }

  if (cmd === "reply") {
    const peer = positional[1];
    const text = positional.slice(2).join(" ").trim();
    if (!peer || !text) {
      console.error("Usage: inbox reply <peer> <text>");
      process.exitCode = 2;
      return;
    }
    const sent = await sendSwitchboardDM({
      socketPath: env.SWITCHBOARD_SOCKET || defaultSwitchboardSocket(),
      to: peer,
      text,
    });
    if (!sent.ok) {
      console.error(`reply failed: ${sent.error}`);
      process.exitCode = 1;
      return;
    }

    const dismissed = [];
    if (env.PRIME_RUNNER_URL) {
      const pr = await fetchPrimeRunner({
        primeRunnerUrl: env.PRIME_RUNNER_URL,
        primeRunnerToken: env.PRIME_RUNNER_TOKEN || "",
        piWebUrl: "",
      });
      for (const ask of pr.asks) {
        if (ask.status === "pending" && ask.target?.peer === peer) {
          const d = await dismissRemoteAsk({
            id: ask.ask_id,
            note: "replied via switchboard",
            by: flags.by || "cli",
            primeRunnerUrl: env.PRIME_RUNNER_URL,
            primeRunnerToken: env.PRIME_RUNNER_TOKEN || "",
          });
          if (d.ok) dismissed.push(ask.ask_id);
        }
      }
    }
    console.log(JSON.stringify({ ok: true, sent: sent.result, dismissedAsks: dismissed }, null, 2));
    return;
  }

  console.error(`Unknown subcommand: ${cmd}`);
  usage();
  process.exitCode = 2;
}

main().catch(err => {
  console.error(err?.message || String(err));
  process.exitCode = 1;
});
