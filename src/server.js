// Read/control HTTP API for prime-runner.
import { randomUUID, timingSafeEqual } from "node:crypto";
import { Hono } from "hono";
import { registerDirectorRoutes } from "./director.js";
import { renderTemplate } from "./template.js";
import { resolveConsolidateModel, WORKFLOW_TASK_NAME } from "./workflow.js";

function bearerMatches(header, token) {
  const raw = String(header || "");
  if (!raw.startsWith("Bearer ")) return false;
  const given = Buffer.from(raw.slice(7));
  const want = Buffer.from(token);
  return given.length === want.length && timingSafeEqual(given, want);
}

export function createApp({ primes, absurd, store, workspaced, queueName = "primes", token = "", defaultConsolidateModel = null, directorEnabled = false, directorStore = null }) {
  const app = new Hono();

  app.get("/healthz", c => c.json({ ok: true }));
  if (token) {
    app.use("/v1/*", async (c, next) => {
      if (!bearerMatches(c.req.header("authorization"), token)) return c.json({ error: "unauthorized" }, 401);
      await next();
    });
  }

  app.get("/v1/primes", c => {
    const list = Object.values(primes.all()).map(p => ({
      name: p.name,
      description: p.description,
      model: p.model,
      consolidateModel: p.consolidateModel,
      schedule: p.schedule,
      timeZone: p.timeZone,
      memory: p.memory,
      roles: p.roles,
      hasBrief: Boolean(p.brief),
      workflows: Object.values(p.workflows).map(w => ({
        name: w.name,
        description: w.description,
        dedupe: w.dedupe,
        steps: w.steps.map(s => ({ id: s.id, type: s.type })),
      })),
    }));
    return c.json({ primes: list, ...(primes.error() ? { error: primes.error() } : {}) });
  });

  app.get("/v1/workflows", c => {
    const workflows = [];
    for (const p of Object.values(primes.all())) {
      for (const w of Object.values(p.workflows)) {
        workflows.push({ prime: p.name, name: w.name, description: w.description, dedupe: w.dedupe, steps: w.steps.map(s => ({ id: s.id, type: s.type })) });
      }
    }
    return c.json({ workflows });
  });

  app.get("/v1/primes/:name/memory", async c => {
    const prime = primes.get(c.req.param("name"));
    if (!prime) return c.json({ error: "prime_not_found" }, 404);
    const mem = await workspaced.getMemory(prime.name);
    return c.json({ prime: prime.name, ...mem });
  });

  app.get("/v1/primes/:name/memory/topics/:slug", async c => {
    const prime = primes.get(c.req.param("name"));
    if (!prime) return c.json({ error: "prime_not_found" }, 404);
    const res = await workspaced.getMemoryTopic(prime.name, c.req.param("slug"));
    return c.json(res.body, res.status);
  });

  app.post("/v1/primes/:name/consolidate", async c => {
    const prime = primes.get(c.req.param("name"));
    if (!prime) return c.json({ error: "prime_not_found" }, 404);
    if (!prime.memory) return c.json({ error: "memory_disabled" }, 400);
    const body = await c.req.json().catch(() => ({}));
    const result = await workspaced.consolidateMemory(prime.name, {
      model: resolveConsolidateModel(prime, { stepModel: body?.model || null, defaultConsolidateModel }),
    });
    return c.json({ ok: true, prime: prime.name, result });
  });

  async function spawnWorkflow({ prime, workflowName, kind, input = {}, dedupeKey = null, briefOverride = null }) {
    const runId = `run_${randomUUID().replace(/-/g, "").slice(0, 16)}`;
    const params = { runId, prime: prime.name, workflow: workflowName, input, ...(briefOverride ? { briefOverride } : {}) };
    const spawned = await absurd.spawn(WORKFLOW_TASK_NAME, params, {
      queue: queueName,
      ...(dedupeKey ? { idempotencyKey: dedupeKey } : {}),
    });
    const effectiveRunId = spawned.created === false && dedupeKey ? null : runId;
    if (effectiveRunId) {
      await store.recordRun({ runId: effectiveRunId, taskId: spawned.taskID, prime: prime.name, workflow: workflowName, kind, dedupeKey, input });
    }
    return { runId: effectiveRunId || runId, taskId: spawned.taskID, created: spawned.created !== false };
  }

  app.post("/v1/primes/:name/run", async c => {
    const prime = primes.get(c.req.param("name"));
    if (!prime) return c.json({ error: "prime_not_found" }, 404);
    const body = await c.req.json().catch(() => ({}));
    const spawned = await spawnWorkflow({
      prime,
      workflowName: "__brief__",
      kind: "brief",
      input: body?.input || {},
      dedupeKey: typeof body?.dedupe === "string" && body.dedupe.trim() ? body.dedupe.trim() : null,
      briefOverride: typeof body?.brief === "string" && body.brief.trim() ? body.brief.trim() : null,
    });
    return c.json({ prime: prime.name, ...spawned }, spawned.created ? 202 : 200);
  });

  app.post("/v1/workflows/:prime/:workflow/run", async c => {
    const prime = primes.get(c.req.param("prime"));
    if (!prime) return c.json({ error: "prime_not_found" }, 404);
    const wf = prime.workflows[c.req.param("workflow")];
    if (!wf) return c.json({ error: "workflow_not_found" }, 404);
    const body = await c.req.json().catch(() => ({}));
    const input = body?.input && typeof body.input === "object" && !Array.isArray(body.input) ? body.input : {};
    const dedupeRaw = typeof body?.dedupe === "string" && body.dedupe.trim()
      ? body.dedupe.trim()
      : wf.dedupe ? renderTemplate(wf.dedupe, { prime: { name: prime.name }, input }) : null;
    const spawned = await spawnWorkflow({
      prime,
      workflowName: wf.name,
      kind: "workflow",
      input,
      dedupeKey: dedupeRaw || null,
    });
    return c.json({ prime: prime.name, workflow: wf.name, ...spawned }, spawned.created ? 202 : 200);
  });

  app.get("/v1/runs", async c => {
    const runs = await store.listRuns({
      prime: c.req.query("prime") || null,
      status: c.req.query("status") || null,
      limit: c.req.query("limit") || 50,
    });
    return c.json({ runs });
  });

  app.get("/v1/runs/:id", async c => {
    const run = await store.getRun(c.req.param("id"));
    if (!run) return c.json({ error: "run_not_found" }, 404);
    return c.json({ run });
  });

  async function decide(runId, approved, { by = "api", note = "" } = {}) {
    const pending = await store.pendingApproval(runId);
    if (!pending) return null;
    await absurd.emitEvent(pending.event_name, { approved, by, note }, queueName);
    await store.resolveApproval(runId, pending.step_id, {
      status: approved ? "approved" : "rejected",
      decidedBy: by,
      note,
    });
    return pending;
  }

  app.post("/v1/runs/:id/approve", async c => {
    const body = await c.req.json().catch(() => ({}));
    const pending = await decide(c.req.param("id"), true, { by: body?.by || "ui", note: body?.note || "" });
    if (!pending) return c.json({ error: "no_pending_approval" }, 404);
    return c.json({ ok: true, runId: c.req.param("id"), stepId: pending.step_id, decision: "approved" });
  });

  app.post("/v1/runs/:id/reject", async c => {
    const body = await c.req.json().catch(() => ({}));
    const pending = await decide(c.req.param("id"), false, { by: body?.by || "ui", note: body?.note || "" });
    if (!pending) return c.json({ error: "no_pending_approval" }, 404);
    return c.json({ ok: true, runId: c.req.param("id"), stepId: pending.step_id, decision: "rejected" });
  });

  async function cancelRun(runId) {
    const run = await store.getRun(runId);
    if (!run) return null;
    await absurd.cancelTask(run.task_id, queueName);
    await store.updateRun(run.run_id, { status: "cancelled", completed: true });
    return run;
  }

  app.post("/v1/runs/:id/cancel", async c => {
    const run = await cancelRun(c.req.param("id"));
    if (!run) return c.json({ error: "run_not_found" }, 404);
    return c.json({ ok: true, runId: run.run_id });
  });

  if (directorEnabled && directorStore) {
    registerDirectorRoutes(app, { directorStore, decide });
  }

  app.onError((err, c) => c.json({ error: err.code || "internal_error", message: err.message }, err.status || 500));

  return { app, decide, spawnWorkflow, cancelRun };
}
