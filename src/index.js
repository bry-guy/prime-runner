// Runtime entrypoint for prime-runner.
import { serve } from "@hono/node-server";
import { Absurd } from "absurd-sdk";
import pg from "pg";
import { bootstrapDatabase, createRunStore } from "./db.js";
import { createDiscordNotifier } from "./discord.js";
import { createPrimesStore } from "./primes.js";
import { createScheduler } from "./scheduler.js";
import { createApp } from "./server.js";
import { createConsolidationDebouncer, registerWorkflowTask } from "./workflow.js";
import { createWorkspacedClient } from "./workspaced.js";

const env = process.env;
const port = Number(env.PORT || 3160);
const host = env.HOST || "0.0.0.0";
const queueName = env.ABSURD_QUEUE || "primes";
const primesDir = env.PRIMES_DIR || "/etc/prime-runner/primes";
const schedulesEnabled = env.PRIME_RUNNER_SCHEDULES === "1";

if (!env.DATABASE_URL) throw new Error("DATABASE_URL is required");
if (!env.WORKSPACED_URL) throw new Error("WORKSPACED_URL is required");

const pool = new pg.Pool({ connectionString: env.DATABASE_URL, max: 10 });
await bootstrapDatabase(pool, { queueName });

const primes = createPrimesStore(primesDir);
primes.reload();
const store = createRunStore(pool);
const workspaced = createWorkspacedClient({
  baseUrl: env.WORKSPACED_URL,
  token: env.WORKSPACED_TOKEN || "",
});
const consolidator = createConsolidationDebouncer({
  workspaced,
  delayMs: Number(env.CONSOLIDATE_DEBOUNCE_MS || 30_000),
});
const absurd = new Absurd({ db: pool, queueName });

let decideFn = null;
const notifier = createDiscordNotifier({
  token: env.DISCORD_BOT_TOKEN || "",
  ownerUserId: env.DISCORD_OWNER_USER_ID || "",
  publicUrl: env.PI_WEB_PUBLIC_URL || "",
  onDecision: async ({ runId, approved, by, note }) => Boolean(decideFn && await decideFn(runId, approved, { by, note })),
});

registerWorkflowTask(absurd, { primes, workspaced, store, notifier, consolidator });

const { app, decide, spawnWorkflow } = createApp({ primes, absurd, store, workspaced, queueName });
decideFn = decide;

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
const syncInterval = setInterval(() => scheduler.sync(), 30_000);
syncInterval.unref?.();

notifier.start();
const worker = await absurd.startWorker({ concurrency: Number(env.ABSURD_CONCURRENCY || 4), claimTimeout: 180 });
const server = serve({ fetch: app.fetch, port, hostname: host });
console.log(`prime-runner listening on ${host}:${port} (primes=${Object.keys(primes.all()).length}, schedules=${schedulesEnabled ? "on" : "off"}, discord=${notifier.enabled ? "on" : "off"})`);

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
