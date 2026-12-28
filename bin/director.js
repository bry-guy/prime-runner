#!/usr/bin/env node
import { execFile, spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs, promisify } from "node:util";

const execFileAsync = promisify(execFile);

function loadConfig(env = process.env) {
  let fileCfg = {};
  const cfgPath = env.DIRECTOR_CONFIG || path.join(homedir(), ".config", "director", "config.json");
  try {
    fileCfg = JSON.parse(readFileSync(cfgPath, "utf8"));
  } catch {
    fileCfg = {};
  }
  const baseUrl = String(env.PRIME_RUNNER_URL || fileCfg.url || "http://127.0.0.1:3160").replace(/\/+$/, "");
  const token = String(env.PRIME_RUNNER_TOKEN || fileCfg.token || "").trim();
  const piWebUrl = String(env.PI_WEB_PUBLIC_URL || fileCfg.piWebUrl || "https://pi.bry-guy.net").replace(/\/+$/, "");
  return { baseUrl, token, piWebUrl };
}

function createApiClient({ baseUrl, token, fetchImpl = globalThis.fetch }) {
  return async function api(method, route, body = undefined) {
    const headers = {};
    if (token) headers.authorization = `Bearer ${token}`;
    if (body !== undefined) headers["content-type"] = "application/json";
    const res = await fetchImpl(`${baseUrl}${route}`, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const text = await res.text();
    let json = {};
    try { json = text ? JSON.parse(text) : {}; } catch { json = { raw: text }; }
    if (!res.ok) {
      const detail = json?.message || json?.error || text || `HTTP ${res.status}`;
      const err = new Error(`${method} ${route} failed (${res.status}): ${detail}`);
      err.status = res.status;
      err.body = json;
      throw err;
    }
    return json;
  };
}

function formatInbox(inbox) {
  const lines = [];
  const c = inbox.counts || {};
  lines.push(`Inbox (${c.total || 0} items: ${c.approvals || 0} approvals, ${c.decision_requests || 0} decisions, ${c.events || 0} events)`);
  for (const item of inbox.items || []) {
    const tag = `[P${item.priority} ${item.kind}]`;
    const head = item.title || item.payload_untrusted?.goal || item.payload_untrusted?.summary || item.session_id || item.id;
    lines.push(`  ${tag} ${item.id}  (${item.prime}/${item.domain})  ${head}`);
  }
  return `${lines.join("\n")}\n`;
}

function formatScorecard(sc) {
  const lines = [`Scorecard (window=${sc.days}d${sc.prime ? `, prime=${sc.prime}` : ""})`];
  const entries = Object.values(sc.by_origin || {});
  if (!entries.length) {
    lines.push("  (no decision requests recorded in window)");
    return `${lines.join("\n")}\n`;
  }
  for (const o of entries) {
    lines.push(
      `  ${o.origin}: reqs=${o.requests_total} esc=${o.escalations} auto=${o.auto_handled} ` +
      `decisions=${o.decisions_total} reversed=${o.reversed_decisions} (${(o.reversal_rate * 100).toFixed(1)}%) ` +
      `audits=${o.audits_total} hi_sev_silent=${o.high_severity_silent_errors} ` +
      `attn_s=${o.total_attention_seconds} (med=${o.median_attention_seconds ?? "-"})`,
    );
  }
  return `${lines.join("\n")}\n`;
}

function usageText() {
  return [
    "director — CLI-first Arm-2 inbox and decision client for prime-runner",
    "",
    "Usage:",
    "  director inbox [--prime <p>] [--domain <d>] [--all] [--json]",
    "  director show <req_id> [--json]",
    "  director decide <req_id> --choice <opt> [--rationale <text>] [--revisit <text>] [--rejected a,b] [--attention-sec <n>] [--canon] [--json]",
    "  director reverse <req_id> --note <text> [--new-choice <opt>] [--json]",
    "  director audit [req_id] [--verdict <v>] [--severity <low|medium|high>] [--note <text>] [--prime <p>] [--limit <n>] [--json]",
    "  director ack <event_id...> [--by <actor>] [--json]",
    "  director approve <run_id> [--note <text>] [--json]",
    "  director reject <run_id> [--note <text>] [--json]",
    "  director ingest --from-mem [--prime <p>] [--json]",
    "  director scorecard [--prime <p>] [--days <14>] [--json]",
    "  director drop <session_id> [--exec] [--json]",
    "",
    "Env: PRIME_RUNNER_URL, PRIME_RUNNER_TOKEN, PI_WEB_PUBLIC_URL, DIRECTOR_CONFIG",
    "",
  ].join("\n");
}

export async function runDirectorCli(argv, {
  env = process.env,
  fetchImpl = globalThis.fetch,
  execCommand = execFileAsync,
  spawnInteractive = spawnSync,
  stdout = process.stdout,
} = {}) {
  const [cmd, ...rest] = argv;
  if (!cmd || cmd === "-h" || cmd === "--help" || cmd === "help") {
    stdout.write(usageText());
    return 0;
  }

  const cfg = loadConfig(env);
  const api = createApiClient({ baseUrl: cfg.baseUrl, token: cfg.token, fetchImpl });

  const { values, positionals } = parseArgs({
    args: rest,
    allowPositionals: true,
    strict: false,
    options: {
      prime: { type: "string" },
      domain: { type: "string" },
      all: { type: "boolean" },
      json: { type: "boolean" },
      choice: { type: "string" },
      rationale: { type: "string" },
      revisit: { type: "string" },
      rejected: { type: "string" },
      "attention-sec": { type: "string" },
      canon: { type: "boolean" },
      note: { type: "string" },
      "new-choice": { type: "string" },
      verdict: { type: "string" },
      severity: { type: "string" },
      limit: { type: "string" },
      by: { type: "string" },
      "from-mem": { type: "boolean" },
      days: { type: "string" },
      exec: { type: "boolean" },
    },
  });

  const emit = (data, humanText) => {
    if (values.json) stdout.write(`${JSON.stringify(data, null, 2)}\n`);
    else stdout.write(humanText);
  };

  if (cmd === "inbox") {
    const qs = new URLSearchParams();
    if (values.prime) qs.set("prime", String(values.prime));
    if (values.domain) qs.set("domain", String(values.domain));
    if (values.all) qs.set("mode", "all");
    const suffix = qs.toString() ? `?${qs}` : "";
    const data = await api("GET", `/v1/inbox${suffix}`);
    emit(data, formatInbox(data));
    return 0;
  }

  if (cmd === "show") {
    const id = positionals[0];
    if (!id) throw new Error("usage: director show <req_id>");
    const data = await api("GET", `/v1/decisions/requests/${encodeURIComponent(id)}`);
    const r = data.request;
    const lines = [
      `${r.request_id} [${r.status}] (${r.prime}/${r.domain} · ${r.origin} · band=${r.band}${r.audit_sampled ? " · audit_sampled" : ""})`,
      `Title: ${r.title}`,
      `Summary: ${r.summary}`,
    ];
    if (r.recommendation) lines.push(`Recommendation: ${r.recommendation}`);
    if (r.proposed_reply) lines.push(`Proposed reply: ${r.proposed_reply}`);
    if (data.activeDecision) lines.push(`Active decision: ${data.activeDecision.choice} by ${data.activeDecision.decided_by}`);
    if (data.audit) lines.push(`Audit: ${data.audit.verdict} (${data.audit.severity}) by ${data.audit.audited_by}`);
    emit(data, `${lines.join("\n")}\n`);
    return 0;
  }

  if (cmd === "decide") {
    const id = positionals[0];
    if (!id || !values.choice) throw new Error("usage: director decide <req_id> --choice <opt>");
    const attentionSec = values["attention-sec"] != null ? Number(values["attention-sec"]) : null;
    const rejected = values.rejected ? String(values.rejected).split(",").map(s => s.trim()).filter(Boolean) : [];
    const data = await api("POST", `/v1/decisions/requests/${encodeURIComponent(id)}/resolve`, {
      choice: String(values.choice),
      rationale: values.rationale ? String(values.rationale) : "",
      reversal_trigger: values.revisit ? String(values.revisit) : "",
      rejected,
      client: "cli",
      decided_by: values.by ? String(values.by) : "human:cli",
      ...(Number.isInteger(attentionSec) ? { attention_seconds: attentionSec } : {}),
      capture_to_canon: Boolean(values.canon),
    });
    emit(data, `Resolved ${id} -> ${data.decision.choice} (${data.decision.decision_id})\n`);
    return 0;
  }

  if (cmd === "reverse") {
    const id = positionals[0];
    if (!id || !values.note) throw new Error("usage: director reverse <req_id> --note <text>");
    const data = await api("POST", `/v1/decisions/requests/${encodeURIComponent(id)}/reverse`, {
      note: String(values.note),
      client: "cli",
      reversed_by: values.by ? String(values.by) : "human:cli",
      ...(values["new-choice"] ? { new_choice: String(values["new-choice"]) } : {}),
      ...(values.rationale ? { rationale: String(values.rationale) } : {}),
    });
    emit(data, `Reversed ${id} (prior=${data.reversed.decision_id}${data.replacement ? `, replacement=${data.replacement.decision_id}` : ""})\n`);
    return 0;
  }

  if (cmd === "audit") {
    const id = positionals[0];
    if (!id) {
      const qs = new URLSearchParams({ audit_sampled: "true" });
      if (values.prime) qs.set("prime", String(values.prime));
      if (values.limit) qs.set("limit", String(values.limit));
      const data = await api("GET", `/v1/decisions/requests?${qs}`);
      const pending = (data.requests || []).filter(r => !r.audited_at);
      const lines = [`Pending audit queue (${pending.length})`];
      for (const r of pending) {
        lines.push(`  ${r.request_id} (${r.prime}/${r.domain} · ${r.band}) ${r.title}`);
      }
      emit({ requests: pending }, `${lines.join("\n")}\n`);
      return 0;
    }
    if (!values.verdict) throw new Error("usage: director audit <req_id> --verdict <agree|better_than_me|unnecessary_escalation|should_have_escalated|wrong_answer>");
    const data = await api("POST", `/v1/decisions/requests/${encodeURIComponent(id)}/audit`, {
      verdict: String(values.verdict),
      severity: values.severity ? String(values.severity) : "low",
      note: values.note ? String(values.note) : "",
      audited_by: values.by ? String(values.by) : "human:cli",
    });
    emit(data, `Audited ${id}: ${data.audit.verdict} (${data.audit.severity})\n`);
    return 0;
  }

  if (cmd === "ack") {
    if (positionals.length === 0) throw new Error("usage: director ack <event_id...>");
    const data = await api("POST", "/v1/events/ack", {
      eventIds: positionals,
      ackedBy: values.by ? String(values.by) : "human:cli",
    });
    emit(data, `Acked ${data.acked} event(s)\n`);
    return 0;
  }

  if (cmd === "approve" || cmd === "reject") {
    const runId = positionals[0];
    if (!runId) throw new Error(`usage: director ${cmd} <run_id>`);
    const data = await api("POST", `/v1/runs/${encodeURIComponent(runId)}/${cmd}`, {
      by: values.by ? String(values.by) : "human:cli",
      note: values.note ? String(values.note) : "",
    });
    emit(data, `${cmd === "approve" ? "Approved" : "Rejected"} ${runId} (step=${data.stepId})\n`);
    return 0;
  }

  if (cmd === "ingest") {
    if (!values["from-mem"]) throw new Error("usage: director ingest --from-mem [--prime <name>]");
    const prime = values.prime ? String(values.prime) : "swarm-director";
    const { stdout: rawMem } = await execCommand("mem", ["--json", "brief", "--active"]);
    const parsed = JSON.parse(rawMem || "{}");
    const sessions = Array.isArray(parsed.recent_sessions) ? parsed.recent_sessions : [];
    const events = sessions
      .filter(s => s && s.status === "NEEDS_YOU")
      .map(s => ({
        idempotency_key: s.manifest_id ? `mem:manifest:${s.manifest_id}` : `mem:manifest:${s.session_id}:${s.updated_at || ""}`,
        source: "mem",
        prime,
        domain: s.repo || "unknown",
        session_id: s.session_id || null,
        event_kind: "mem_needs_you",
        occurred_at: s.updated_at || new Date().toISOString(),
        payload_untrusted: {
          status: s.status,
          goal: s.goal || "",
          branch: s.branch || "",
          session_id: s.session_id || "",
        },
      }));
    if (events.length === 0) {
      emit({ ingested: 0, deduped: 0, event_ids: [] }, "No NEEDS_YOU mem manifests found.\n");
      return 0;
    }
    const data = await api("POST", "/v1/events/ingest", { events });
    emit(data, `Ingested ${data.ingested} event(s) (${data.deduped} deduped) into ${prime}\n`);
    return 0;
  }

  if (cmd === "scorecard") {
    const qs = new URLSearchParams();
    if (values.prime) qs.set("prime", String(values.prime));
    if (values.days) qs.set("days", String(values.days));
    const suffix = qs.toString() ? `?${qs}` : "";
    const data = await api("GET", `/v1/evals/scorecard${suffix}`);
    emit(data, formatScorecard(data));
    return 0;
  }

  if (cmd === "drop") {
    const sessionId = positionals[0];
    if (!sessionId) throw new Error("usage: director drop <session_id> [--exec]");
    const command = `pi --session ${sessionId}`;
    const webUrl = `${cfg.piWebUrl}/?session=${encodeURIComponent(sessionId)}`;
    if (values.exec) {
      const res = spawnInteractive("pi", ["--session", sessionId], { stdio: "inherit" });
      return res.status ?? 0;
    }
    emit({ session_id: sessionId, command, web_url: webUrl }, `CLI: ${command}\nWeb: ${webUrl}\n`);
    return 0;
  }

  throw new Error(`unknown command ${cmd}`);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const code = await runDirectorCli(process.argv.slice(2));
    process.exit(code);
  } catch (err) {
    process.stderr.write(`${err?.message || String(err)}\n`);
    process.exit(1);
  }
}
