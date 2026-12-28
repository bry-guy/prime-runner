// Runtime entrypoint for prime-runner.
import { serve } from "@hono/node-server";
import { Absurd } from "absurd-sdk";
import pg from "pg";
import { bootstrapDatabase, createRunStore } from "./db.js";
import { createDirectorStore } from "./director-store.js";
import { createDiscordNotifier } from "./discord.js";
import { drainWorkerFollowUps } from "./follow-ups.js";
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
const directorEnabled = env.PRIME_RUNNER_DIRECTOR === "1";

if (!env.DATABASE_URL) throw new Error("DATABASE_URL is required");
if (!env.WORKSPACED_URL) throw new Error("WORKSPACED_URL is required");

const pool = new pg.Pool({ connectionString: env.DATABASE_URL, max: 10 });
await bootstrapDatabase(pool, { queueName, directorEnabled });

const primes = createPrimesStore(primesDir);
primes.reload();
const store = createRunStore(pool);
const directorStore = directorEnabled ? createDirectorStore(pool) : null;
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
  defaultConsolidateModel,
  directorEnabled,
  directorStore,
});
decideFn = decide;
spawnWorkflowFn = spawnWorkflow;
cancelRunFn = cancelRun;

const scheduler = createScheduler({
  primes,
  enabled: schedulesEnabled,
  triggerBrief: async (primeName, { dedupeKey }) => {
    const prime = primes.get(primeName);
    if (!prime) return;
    await spawnWorkflow({ prime, workflowName: "__brief__", kind: "schedule", dedupeKey });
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
console.log(`prime-runner listening on ${host}:${port} (primes=${Object.keys(primes.all()).length}, schedules=${schedulesEnabled ? "on" : "off"}, director=${directorEnabled ? "on" : "off"}, discord=${notifier.enabled ? (env.DISCORD_GUILD_ID ? "guild" : "dm") : "off"})`);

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
