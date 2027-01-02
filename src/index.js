// Runtime entrypoint for prime-runner.
import { serve } from "@hono/node-server";
import { Absurd } from "absurd-sdk";
import pg from "pg";
import { bootstrapDatabase, createRunStore } from "./db.js";
import { createDiscordNotifier } from "./discord.js";
import { drainWorkerFollowUps, FOLLOW_UP_WORKFLOW } from "./follow-ups.js";
import { createPrimesStore } from "./primes.js";
import { createScheduler } from "./scheduler.js";
import { createApp } from "./server.js";
import { createConsolidationDebouncer, registerWorkflowTask, resolveConsolidateModel } from "./workflow.js";
import { createWorkspacedClient } from "./workspaced.js";

const env = process.env;
const port = Number(env.PORT || 3160);
const host = env.HOST || "0.0.0.0";
const queueName = env.ABSURD_QUEUE || "primes";
const primesDir = env.PRIMES_DIR || "/etc/prime-runner/primes";
const schedulesEnabled = env.PRIME_RUNNER_SCHEDULES === "1";
const defaultConsolidateModel = String(env.PRIME_CONSOLIDATE_MODEL || "").trim() || null;

if (!env.DATABASE_URL) throw new Error("DATABASE_URL is required");
if (!env.WORKSPACED_URL) throw new Error("WORKSPACED_URL is required");

const pool = new pg.Pool({ connectionString: env.DATABASE_URL, max: 10 });
await bootstrapDatabase(pool, { queueName });

const primes = createPrimesStore(primesDir);
primes.reload();
const store = createRunStore(pool);
const workspaced = createWorkspacedClient({
  baseUrl: env.WORKSPACED_URL,
  token: String(env.WORKSPACED_TOKEN || "").trim(),
});
const consolidator = createConsolidationDebouncer({
  workspaced,
  delayMs: Number(env.CONSOLIDATE_DEBOUNCE_MS || 30_000),
});
const absurd = new Absurd({ db: pool, queueName });

let decideFn = null;
let spawnWorkflowFn = null;
let cancelRunFn = null;

async function drainFollowUps({ prime, workspace, depth = 0 }) {
  if (!spawnWorkflowFn || !cancelRunFn) return { drained: 0, scheduled: [], cancelled: [], refused: [] };
  return drainWorkerFollowUps({
    prime,
    workspace,
    depth,
    workspaced,
    store,
    spawnWorkflow: spawnWorkflowFn,
    cancelRun: cancelRunFn,
  });
}

async function onAskDecided(ask) {
  if (!ask || ask.kind !== "ask" || ask.mode !== "live" || !ask.prime) return;
  const prime = primes.get(ask.prime);
  if (!prime) return;
  const shouldWake = ask.target?.wakePrime === true || (Boolean(ask.note) && ask.target?.wakeOnNote === true);
  if (!shouldWake || !spawnWorkflowFn) return;
  const summary = [
    `Human decision recorded for ask ${ask.ask_id} (${ask.subject || "untitled"}):`,
    `Choice: ${ask.choice || ask.status}`,
    ask.recommendation ? `Original recommendation: ${ask.recommendation}` : null,
    ask.note ? `Note: ${ask.note}` : null,
    "Record any durable preference or lesson in your canonical memory inbox.",
  ].filter(Boolean).join("\n");
  await spawnWorkflowFn({
    prime,
    workflowName: FOLLOW_UP_WORKFLOW,
    kind: "follow_up",
    input: { note: summary, delaySeconds: 0, depth: 0 },
    dedupeKey: `ask-decided:${ask.ask_id}`,
  });
}

const notifier = createDiscordNotifier({
  token: env.DISCORD_BOT_TOKEN || "",
  ownerUserId: env.DISCORD_OWNER_USER_ID || "",
  guildId: env.DISCORD_GUILD_ID || "",
  categoryName: env.DISCORD_CATEGORY_NAME || "Primes",
  publicUrl: env.PI_WEB_PUBLIC_URL || "",
  urlTemplate: env.PRIME_UI_URL_TEMPLATE || "",
  primes,
  onDecision: async ({ runId, approved, by, note }) => Boolean(decideFn && await decideFn(runId, approved, { by, note })),
  pendingApprovalForPrime: primeName => store.pendingApprovalForPrime(primeName),
  onChat: async ({ prime: primeName, text, messageId, onDelivered }) => {
    const prime = primes.get(primeName);
    if (!prime) throw new Error(`unknown prime ${primeName}`);
    const existingSessionId = await store.getConversation(prime.name);
    const out = await workspaced.sendConversationMessage({
      project: prime.name,
      grant: prime.grant,
      agent: prime.name,
      model: prime.model,
      existingSessionId,
      text,
      clientMessageId: messageId ? `discord:${messageId}` : null,
      onDelivered,
    });
    if (out.sessionId && out.sessionId !== existingSessionId) {
      await store.setConversation(prime.name, out.sessionId);
    }
    if (out.workspace) {
      await drainFollowUps({ prime, workspace: out.workspace, depth: 0 }).catch(err => {
        console.log(`prime-runner: follow-up drain failed for ${prime.name}: ${err?.message || err}`);
      });
    }
    if (prime.memory) consolidator.trigger(prime.name, { model: resolveConsolidateModel(prime, { defaultConsolidateModel }) });
    return out;
  },
});

registerWorkflowTask(absurd, { primes, workspaced, store, notifier, consolidator, onFollowUps: drainFollowUps, defaultConsolidateModel });

const { app, decide, spawnWorkflow, cancelRun } = createApp({
  primes,
  absurd,
  store,
  workspaced,
  queueName,
  token: String(env.PRIME_RUNNER_TOKEN || "").trim(),
  commentTriggerToken: String(env.PRIME_RUNNER_COMMENT_TRIGGER_TOKEN || "").trim(),
  defaultConsolidateModel,
  onAskDecided,
});
decideFn = decide;
spawnWorkflowFn = spawnWorkflow;
cancelRunFn = cancelRun;

const scheduler = createScheduler({
  primes,
  enabled: schedulesEnabled,
  triggerBrief: async (primeName, { dedupeKey, workflow }) => {
    const prime = primes.get(primeName);
    if (!prime) return;
    await spawnWorkflow({ prime, workflowName: workflow || prime.scheduleWorkflow || "__brief__", kind: "schedule", dedupeKey });
  },
});
scheduler.sync();
const syncInterval = setInterval(() => {
  scheduler.sync();
  notifier.syncChannels?.().catch(() => {});
}, 30_000);
syncInterval.unref?.();

notifier.start();
const worker = await absurd.startWorker({ concurrency: Number(env.ABSURD_CONCURRENCY || 4), claimTimeout: 180 });
const server = serve({ fetch: app.fetch, port, hostname: host });
console.log(`prime-runner listening on ${host}:${port} (primes=${Object.keys(primes.all()).length}, schedules=${schedulesEnabled ? "on" : "off"}, discord=${notifier.enabled ? (env.DISCORD_GUILD_ID ? "guild" : "dm") : "off"})`);

async function shutdown() {
  clearInterval(syncInterval);
  scheduler.stop();
  consolidator.clear();
  notifier.stop();
  server.close();
  await worker?.close?.().catch(() => {});
  await pool.end().catch(() => {});
  process.exit(0);
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
