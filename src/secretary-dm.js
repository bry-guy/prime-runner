// Live secretary DMs. The model only proposes; every authority check here is deterministic,
// and re-reads the live session and PR immediately before sending.
import { appendFileSync, closeSync, existsSync, mkdirSync, openSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { execFile } from "node:child_process";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { redactText } from "./inbox.js";
import { canAutoDM, HARD_ESCALATE_RULES } from "./triage.js";

const execFileAsync = promisify(execFile);
const STATE_DIR = path.join(os.homedir(), ".local", "state", "prime-runner");
export const DEFAULT_RECEIPTS_PATH = path.join(STATE_DIR, "secretary-dms.jsonl");
export const DEFAULT_DM_OFF_PATH = path.join(STATE_DIR, "secretary-dm-off");
export const DEFAULT_LOCK_PATH = path.join(STATE_DIR, "secretary-triage.lock");
export const DEFAULT_MAX_DAILY_DMS = 20;
export const KINDS = new Set(["merge_pr", "resume", "proceed"]);

// Merging to main in these repos can reach production; override with INBOX_DEPLOY_MERGE_OK.
export const DEPLOY_ON_MERGE = new Set(["infra", "library", "pi-sync", "pi-web", "prime-runner", "switchboard"].map(r => `bry-guy/${r}`));
export const DEFAULT_DEPLOY_MERGE_OK = ["bry-guy/pi-web", "bry-guy/pi-sync", "bry-guy/prime-runner"];

export function parseDeployMergeOk(raw) {
  const src = raw === undefined ? DEFAULT_DEPLOY_MERGE_OK.join(",") : String(raw);
  return new Set(src.split(",").map(s => s.trim()).filter(Boolean));
}

const ACTION_RULES = [
  ...HARD_ESCALATE_RULES,
  ["deploy", /\b(?:deploy\w*|prod(?:uction)?|roll\s?out|release|publish\w*|go\s+live|cutover)\b/i],
  ["destructive", /\b(?:delet\w*|remov\w*|destroy\w*|drop|prune|purge|wipe|overwrite|revert|uninstall|clean\s?up)\b/i],
  ["credentials_or_secrets", /\b(?:credential\w*|passwords?|tokens?|log[- ]?in|sign[- ]?in|auth\w*|grants?|permissions?)\b/i],
  ["infra_admin", /\b(?:admin|sudo|kubectl|cluster|apply|migrat\w*|dns|restart|reboot)\b/i],
  ["external", /\b(?:e-?mail|post|tweet|announce|public|buy|pay|install)\b/i],
];
const PROTECTED_FILE_RE = /(?:^|\/)(?:\.github|\.pi|deploy|agents|primes|selfhost|migrations?)\/|CODEOWNERS|AGENTS\.md|CLAUDE\.md|\.sql$|deploy|auth|oauth|log-?in|sign-?in|credential|secret|token|grant|permission/i;
const FOOTER = "Automated message from secretary, sent under Bryan's standing delegation; he did not type it. It covers only the item above. Anything else you're waiting on still needs Bryan. If this doesn't match your current state, ignore it. No reply needed; I can't receive one.";

const squash = s => String(s || "").replace(/\s+/g, " ").trim();

export function parseDecisions(reply) {
  const fences = [...String(reply || "").matchAll(/```json\s*\n([\s\S]*?)```/g)];
  if (fences.length === 0) throw new Error("secretary reply has no decisions JSON");
  const parsed = JSON.parse(fences.at(-1)[1]);
  if (!Array.isArray(parsed?.decisions)) throw new Error("secretary decisions JSON is malformed");
  return parsed.decisions.filter(d => d && typeof d === "object").slice(0, 20);
}

/** Lines of the live message that contain the quoted ask plus the line before, or null if absent. */
export function askContext(liveText, quote) {
  const q = squash(quote);
  if (q.length < 12) return null;
  const lines = String(liveText || "").split("\n").map(squash).filter(Boolean);
  const at = lines.join(" ").indexOf(q);
  if (at === -1) return null;
  let pos = 0;
  const hit = [];
  lines.forEach((line, i) => {
    if (pos < at + q.length && pos + line.length > at) hit.push(i);
    pos += line.length + 1;
  });
  return lines.slice(Math.max(0, hit[0] - 1), hit.at(-1) + 1).join("\n");
}

export function actionRisks(text) {
  return [...new Set(ACTION_RULES.filter(([, re]) => re.test(text)).map(([name]) => name))];
}

function prRefs(text) {
  const refs = new Map();
  for (const m of String(text).matchAll(/github\.com\/([\w.-]+\/[\w.-]+)\/pull\/(\d+)|\b([\w.-]+\/[\w.-]+)#(\d+)/g)) {
    const repo = m[1] || m[3];
    const number = Number(m[2] || m[4]);
    refs.set(`${repo}#${number}`, { repo, number });
  }
  return refs;
}

/** The single PR an ask refers to; bare "#12" resolves only through a unique full reference in the same message. */
export function resolvePr(context, liveText) {
  const refs = prRefs(context);
  const known = [...prRefs(liveText).values()];
  for (const m of context.matchAll(/(?<![\w/.-])#(\d+)\b/g)) {
    const matches = known.filter(r => r.number === Number(m[1]));
    if (matches.length !== 1) return null;
    refs.set(`${matches[0].repo}#${matches[0].number}`, matches[0]);
  }
  return refs.size === 1 ? [...refs.values()][0] : null;
}

export async function fetchPr({ repo, number }, { ghBin = "gh", retries = 2 } = {}) {
  const { stdout } = await execFileAsync(ghBin, [
    "pr", "view", String(number), "-R", repo, "--json",
    "url,state,isDraft,author,baseRefName,headRefOid,mergeable,mergeStateStatus,files,changedFiles,statusCheckRollup",
  ], { encoding: "utf8", timeout: 20_000 });
  const pr = JSON.parse(stdout);
  // GitHub computes mergeability lazily, so the first read is often UNKNOWN.
  if (pr.state === "OPEN" && pr.mergeable === "UNKNOWN" && retries > 0) {
    await new Promise(r => setTimeout(r, 3000));
    return await fetchPr({ repo, number }, { ghBin, retries: retries - 1 });
  }
  return pr;
}

export function prBlockers(pr, { repo, deployOk = new Set() }) {
  const out = [];
  const files = pr.files || [];
  const checks = pr.statusCheckRollup || [];
  const passed = c => ["SUCCESS", "SKIPPED", "NEUTRAL"].includes(c.conclusion || c.state);
  if (!repo.startsWith("bry-guy/") || pr.author?.login !== "bry-guy") out.push("not_bryans_pr");
  if (pr.state !== "OPEN" || pr.isDraft) out.push("pr_not_open");
  if (!["main", "master"].includes(pr.baseRefName)) out.push("stacked_pr");
  if (pr.mergeable !== "MERGEABLE" || pr.mergeStateStatus !== "CLEAN") out.push("pr_not_clean");
  if (!checks.some(c => (c.conclusion || c.state) === "SUCCESS") || !checks.every(passed)) out.push("ci_not_green");
  if (!files.length || files.length !== pr.changedFiles) out.push("files_unverified");
  if (files.some(f => PROTECTED_FILE_RE.test(f.path))) out.push("protected_files");
  if (DEPLOY_ON_MERGE.has(repo) && !deployOk.has(repo)) out.push("deploys_on_merge");
  return out;
}

export async function fetchLiveSession({ sessionId, piWebUrl = "https://pi.bry-guy.net", fetchImpl = globalThis.fetch }) {
  const res = await fetchImpl(`${piWebUrl.replace(/\/+$/, "")}/api/sessions/${encodeURIComponent(sessionId)}/transcript`, { signal: AbortSignal.timeout(15_000) });
  if (!res.ok) throw new Error(`transcript HTTP ${res.status}`);
  const body = await res.json();
  const spoken = (body.records || []).filter(r => ["user", "assistant"].includes(r.role) && squash(r.text) && !/^Peer message from /.test(r.text));
  const last = spoken.at(-1);
  const lastUser = spoken.filter(r => r.role === "user").at(-1);
  const queue = body.queue;
  return {
    busy: Boolean(body.streaming || body.compacting || (Array.isArray(queue) ? queue.length : Object.values(queue || {}).some(v => Array.isArray(v) && v.length))),
    lastRole: last?.role || null,
    lastText: last?.role === "assistant" ? last.text : "",
    turnId: last ? String(last.id || last.at) : null,
    lastUserTs: lastUser?.at ? new Date(Number(lastUser.at) || lastUser.at).toISOString() : null,
  };
}

/** Returns { send: true, text } or { send: false, reasons }. */
export async function gateDecision({ decision, candidate, live, state, nowMs = Date.now(), maxDailyDms = DEFAULT_MAX_DAILY_DMS, deployOk = new Set(), getPr = fetchPr }) {
  const no = (...reasons) => ({ send: false, reasons });
  if (!candidate) return no("unknown_session");
  if (decision.action !== "reply") return no("not_a_reply");
  if (!KINDS.has(decision.kind)) return no("unknown_kind");
  if (decision.confidence !== "high") return no("not_high_confidence");
  if (!candidate.peer || candidate.peer.startsWith("worker:")) return no("no_dm_address");
  if (candidate.category === "session_waiting") return no("open_dialog");
  if (!live || live.busy || live.lastRole !== "assistant" || !live.lastUserTs) return no("session_moved_on");

  const context = askContext(live.lastText, decision.quote);
  if (!context) return no("ask_not_in_live_message");
  const cap = canAutoDM({ state, sessionId: candidate.sessionId, turnId: live.turnId, lastUserTs: live.lastUserTs });
  if (!cap.allowed) return no(cap.reason);
  const dayStart = Date.parse(new Date(nowMs).toISOString().slice(0, 10));
  const sentToday = Object.values(state.autoDms || {}).flatMap(e => e.sent || []).filter(ms => ms >= dayStart).length;
  if (sentToday >= maxDailyDms) return no("daily_dm_cap_reached");

  const wrap = body => ({ send: true, turnId: live.turnId, text: `${body}\n\n${FOOTER}` });
  if (decision.kind === "resume") {
    return wrap("Your last turn was interrupted. Please continue the work Bryan last asked for. This isn't approval for anything you were waiting on.");
  }
  if (decision.kind === "merge_pr") {
    const ref = resolvePr(context, live.lastText);
    if (!ref) return no("pr_ambiguous");
    const blockers = prBlockers(await getPr(ref).then(pr => (ref.pr = pr)), { repo: ref.repo, deployOk });
    if (blockers.length) return no(...blockers);
    return wrap(`Go ahead and squash-merge ${ref.pr.url} at head ${ref.pr.headRefOid.slice(0, 10)}. CI was green when I checked. If the head has moved or checks aren't green, stop and ask Bryan.`);
  }
  const answer = squash(decision.reply);
  if (!answer || answer.length > 300) return no("bad_reply");
  const risks = actionRisks(`${context}\n${answer}`);
  if (/\bmerg(?:e|ing)\b/i.test(`${context}\n${answer}`)) risks.push("merge_needs_pr_check");
  if (risks.length) return no(...risks);
  return wrap(`Re: "${squash(decision.quote).slice(0, 200)}"\n${answer}`);
}

/** Epoch ms when a short quota notice says it resets, or null when the text isn't one. */
export function quotaResetAt(text, tsMs) {
  const t = squash(text);
  if (!tsMs || t.length > 300 || !/\b(?:quota|usage limit|rate limit)\b/i.test(t)) return null;
  const m = t.match(/resets in\s+((?:\d+\s*[dhms]\s*)+)/i);
  if (!m) return null;
  const unit = { d: 86_400_000, h: 3_600_000, m: 60_000, s: 1000 };
  return tsMs + [...m[1].matchAll(/(\d+)\s*([dhms])/gi)].reduce((sum, [, n, u]) => sum + Number(n) * unit[u.toLowerCase()], 0);
}

export async function waitForRun({ runId, prime = "secretary", piWebUrl = "https://pi.bry-guy.net", timeoutMs = 300_000, pollMs = 4000, fetchImpl = globalThis.fetch }) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const res = await fetchImpl(`${piWebUrl.replace(/\/+$/, "")}/api/prime-runner/overview?prime=${encodeURIComponent(prime)}`, { signal: AbortSignal.timeout(15_000) }).catch(() => null);
    const run = res?.ok ? (await res.json()).runs?.find(r => r.run_id === runId) : null;
    if (run?.status === "completed") return run.steps?.triage?.reply || "";
    if (run && !["queued", "running", "pending"].includes(run.status)) throw new Error(`secretary run ${run.status}: ${redactText(run.error || "", 200)}`);
    await new Promise(r => setTimeout(r, pollMs));
  }
  throw new Error("secretary run timed out");
}

export function appendReceipt(filePath, receipt) {
  mkdirSync(path.dirname(filePath), { recursive: true });
  appendFileSync(filePath, `${JSON.stringify(receipt)}\n`, { mode: 0o600 });
}

export function readReceipts(filePath, sinceMs = 0) {
  if (!existsSync(filePath)) return [];
  return readFileSync(filePath, "utf8").split("\n").filter(Boolean).map(l => JSON.parse(l)).filter(r => Date.parse(r.at) >= sinceMs);
}

/** Exclusive lock so overlapping timer ticks can't double-send; stale after 15 minutes. */
export function acquireLock(lockPath = DEFAULT_LOCK_PATH) {
  mkdirSync(path.dirname(lockPath), { recursive: true });
  if (existsSync(lockPath) && Date.now() - statSync(lockPath).mtimeMs > 15 * 60_000) rmSync(lockPath, { force: true });
  try {
    const fd = openSync(lockPath, "wx", 0o600);
    writeFileSync(fd, String(process.pid));
    closeSync(fd);
    return () => rmSync(lockPath, { force: true });
  } catch (err) {
    if (err.code === "EEXIST") return null;
    throw err;
  }
}
