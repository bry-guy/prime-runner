#!/usr/bin/env node
// Unified CLI for live session + prime-runner ask triage.
// Usage:
//   inbox [--all] [--since 72h] [--json]
//   inbox snapshot [--since 72h]
//   inbox decide <ask_id_or_run_id> <approve|reject|choice> [--note "..."] [--by cli]
//   inbox dismiss <ask_id> [--note "..."] [--by cli]
//   inbox reply <peer> "<text>"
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

function parseArgs(argv) {
  const positional = [];
  const flags = {};
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--all" || arg === "--json" || arg === "--help" || arg === "-h") {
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
    "  inbox decide <id> <approve|reject|choice> [--note '...'] [--by cli]",
    "  inbox dismiss <ask_id> [--note '...'] [--by cli]",
    "  inbox reply <peer> <text>                       Send DM via switchboard & auto-dismiss matching ask",
    "",
    "Environment:",
    "  PRIME_RUNNER_URL / PRIME_RUNNER_TOKEN           Direct prime-runner API (optional)",
    "  PI_WEB_URL                                      pi-web base URL (default: https://pi.bry-guy.net)",
    "  SWITCHBOARD_SOCKET                              Local switchboard Unix socket",
    "  MEM_DB                                          Read-only mem.db path (default: ~/.local/share/mem/mem.db)",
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
    sources: {
      primeRunner: { ok: pr.ok, source: pr.source, error: pr.error },
      piWeb: { ok: web.ok, count: web.remoteSessions.length, error: web.error },
      switchboard: { ok: sb.ok, count: sb.peers.length, error: sb.error },
      mem: { ok: mem.ok, count: mem.sessions.length, error: mem.error },
    },
  };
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
