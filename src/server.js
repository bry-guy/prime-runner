// Read/control HTTP API for prime-runner (unified runs + asks/approvals).
import { randomUUID, timingSafeEqual } from "node:crypto";
import { Hono } from "hono";
import { renderTemplate } from "./template.js";
import { resolveConsolidateModel, WORKFLOW_TASK_NAME } from "./workflow.js";

const VALID_ASK_MODES = new Set(["live", "shadow"]);
const NON_HUMAN_ACTOR_RE = /^(?:agent|prime|bot|worker|system)(?::|$)/i;
const COMMENT_TRIGGER_PATH_RE = /^\/v1\/workflows\/[^/]+\/handle-comment\/run$/;

function bearerMatches(header, token) {
  const raw = String(header || "");
  if (!raw.startsWith("Bearer ")) return false;
  const given = Buffer.from(raw.slice(7));
  const want = Buffer.from(token);
  return given.length === want.length && timingSafeEqual(given, want);
}

export function isHumanActor(actor) {
  const s = String(actor || "").trim();
  if (!s) return false;
  return !NON_HUMAN_ACTOR_RE.test(s);
}

export function createApp({
  primes,
  absurd,
  store,
  workspaced,
  queueName = "primes",
  token = "",
  commentTriggerToken = "",
  defaultConsolidateModel = null,
  onAskDecided = null,
}) {
  const app = new Hono();

  app.get("/healthz", c => c.json({ ok: true }));
  if (token || commentTriggerToken) {
    app.use("/v1/*", async (c, next) => {
      const auth = c.req.header("authorization");
      if (token && bearerMatches(auth, token)) {
        await next();
        return;
      }
      if (commentTriggerToken && bearerMatches(auth, commentTriggerToken)) {
        if (c.req.method === "POST" && COMMENT_TRIGGER_PATH_RE.test(c.req.path)) {
          await next();
          return;
        }
        return c.json(
          { error: "forbidden", detail: "token is scoped to POST /v1/workflows/:prime/handle-comment/run" },
          403,
        );
      }
      return c.json({ error: "unauthorized" }, 401);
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

  async function lookupAsk({ askId = null, runId = null }) {
    if (askId) return { ask: await store.getAsk?.(askId) || null, notFoundError: "ask_not_found" };
    if (runId && String(runId).startsWith("ask_") && typeof store.getAsk === "function") {
      return { ask: await store.getAsk(runId), notFoundError: "ask_not_found" };
    }
    const pending = await store.pendingApproval(runId);
    if (pending) return { ask: pending, notFoundError: "no_pending_approval" };
    const latest = typeof store.latestApprovalForRun === "function" ? await store.latestApprovalForRun(runId) : null;
    return { ask: latest, notFoundError: "no_pending_approval" };
  }

  async function decideAsk({ askId = null, runId = null, choice = null, approved = undefined, by = "api", note = "" } = {}) {
    const { ask, notFoundError } = await lookupAsk({ askId, runId });
    if (!ask) return { ok: false, status: 404, error: notFoundError };
    if (ask.status !== "pending") return { ok: false, status: 409, error: "already_decided", ask };

    const kind = ask.kind || (ask.event_name ? "workflow_gate" : "ask");
    const actor = String(by || "").trim();
    if (kind === "workflow_gate" && !isHumanActor(actor)) {
      return { ok: false, status: 403, error: "human_actor_required", message: "Workflow approvals require a human actor." };
    }

    let resolvedChoice = typeof choice === "string" && choice.trim() ? choice.trim() : null;
    if (resolvedChoice === null && typeof approved === "boolean") {
      resolvedChoice = approved ? "approve" : "reject";
    }
    if (!resolvedChoice) {
      return { ok: false, status: 400, error: "choice_required" };
    }
    if (kind === "workflow_gate" && resolvedChoice !== "approve" && resolvedChoice !== "reject") {
      return { ok: false, status: 400, error: "invalid_choice", message: "Workflow approvals only accept approve or reject." };
    }

    const nextStatus = resolvedChoice === "approve" ? "approved" : resolvedChoice === "reject" ? "rejected" : "resolved";
    const isApproved = resolvedChoice === "approve";
    const cleanNote = String(note || "");

    if (kind === "workflow_gate" && ask.event_name) {
      await absurd.emitEvent(ask.event_name, { approved: isApproved, by: actor, note: cleanNote }, queueName);
    }

    let updated;
    if (ask.ask_id && typeof store.resolveAsk === "function") {
      updated = await store.resolveAsk(ask.ask_id, {
        status: nextStatus,
        choice: resolvedChoice,
        decidedBy: actor || "api",
        note: cleanNote,
      });
    } else {
      updated = await store.resolveApproval(ask.run_id, ask.step_id, {
        status: nextStatus,
        choice: resolvedChoice,
        decidedBy: actor || "api",
        note: cleanNote,
      });
      if (updated === undefined) {
        updated = { ...ask, status: nextStatus, choice: resolvedChoice, decided_by: actor || "api", note: cleanNote };
      }
    }

    if (!updated) return { ok: false, status: 409, error: "already_decided", ask };

    if (kind === "ask" && typeof onAskDecided === "function") {
      await Promise.resolve(onAskDecided(updated)).catch(() => {});
    }

    return { ok: true, status: 200, ask: updated };
  }

  async function decide(runId, approved, { by = "api", note = "" } = {}) {
    const res = await decideAsk({ runId, approved: Boolean(approved), by, note });
    return res.ok ? res.ask : null;
  }

  app.get("/v1/asks", async c => {
    const status = c.req.query("status") || "pending";
    const includeShadow = c.req.query("includeShadow") === "1" || c.req.query("includeShadow") === "true";
    const asks = await store.listAsks({
      status,
      prime: c.req.query("prime") || null,
      kind: c.req.query("kind") || null,
      mode: c.req.query("mode") || null,
      includeShadow,
      limit: c.req.query("limit") || 50,
    });
    return c.json({ asks });
  });

  app.post("/v1/asks", async c => {
    const body = await c.req.json().catch(() => null);
    if (!body || typeof body !== "object") return c.json({ error: "invalid_json" }, 400);
    const prompt = typeof body.prompt === "string" ? body.prompt.trim() : "";
    if (!prompt) return c.json({ error: "prompt_required" }, 400);
    const mode = typeof body.mode === "string" && body.mode.trim() ? body.mode.trim() : "live";
    if (!VALID_ASK_MODES.has(mode)) return c.json({ error: "invalid_mode" }, 400);
    if (body.kind && body.kind !== "ask") {
      return c.json({ error: "invalid_kind", message: "Only kind='ask' can be created via POST /v1/asks." }, 400);
    }
    const { ask, created } = await store.createAsk({
      prime: typeof body.prime === "string" ? body.prime.trim() : "",
      kind: "ask",
      mode,
      subject: typeof body.subject === "string" ? body.subject.trim() : "",
      prompt,
      recommendation: typeof body.recommendation === "string" ? body.recommendation.trim() : "",
      options: Array.isArray(body.options) ? body.options : null,
      target: body.target && typeof body.target === "object" && !Array.isArray(body.target) ? body.target : {},
      dedupeKey: typeof body.dedupeKey === "string" ? body.dedupeKey : (typeof body.dedupe_key === "string" ? body.dedupe_key : null),
    });
    return c.json({ ok: true, created, ask }, created ? 201 : 200);
  });

  app.get("/v1/asks/:id", async c => {
    const ask = await store.getAsk(c.req.param("id"));
    if (!ask) return c.json({ error: "ask_not_found" }, 404);
    return c.json({ ask });
  });

  app.post("/v1/asks/:id/decide", async c => {
    const body = await c.req.json().catch(() => ({}));
    const res = await decideAsk({
      askId: c.req.param("id"),
      choice: body?.choice ?? null,
      approved: typeof body?.approved === "boolean" ? body.approved : undefined,
      by: body?.by ?? "cli",
      note: body?.note || "",
    });
    if (!res.ok) return c.json({ error: res.error, ...(res.message ? { message: res.message } : {}) }, res.status);
    return c.json({ ok: true, ask: res.ask });
  });

  app.post("/v1/asks/:id/dismiss", async c => {
    const askId = c.req.param("id");
    const existing = await store.getAsk(askId);
    if (!existing) return c.json({ error: "ask_not_found" }, 404);
    if (existing.status !== "pending") return c.json({ error: "already_decided" }, 409);
    const body = await c.req.json().catch(() => ({}));
    const updated = await store.dismissAsk(askId, {
      decidedBy: body?.by || "cli",
      note: body?.note || "",
    });
    if (!updated) return c.json({ error: "already_decided" }, 409);
    return c.json({ ok: true, ask: updated });
  });

  app.post("/v1/runs/:id/approve", async c => {
    const id = c.req.param("id");
    const body = await c.req.json().catch(() => ({}));
    const res = await decideAsk({ runId: id, approved: true, by: body?.by ?? "ui", note: body?.note || "" });
    if (!res.ok) return c.json({ error: res.error, ...(res.message ? { message: res.message } : {}) }, res.status);
    return c.json({ ok: true, runId: res.ask.run_id || id, stepId: res.ask.step_id || res.ask.ask_id, askId: res.ask.ask_id, decision: "approved" });
  });

  app.post("/v1/runs/:id/reject", async c => {
    const id = c.req.param("id");
    const body = await c.req.json().catch(() => ({}));
    const res = await decideAsk({ runId: id, approved: false, by: body?.by ?? "ui", note: body?.note || "" });
    if (!res.ok) return c.json({ error: res.error, ...(res.message ? { message: res.message } : {}) }, res.status);
    return c.json({ ok: true, runId: res.ask.run_id || id, stepId: res.ask.step_id || res.ask.ask_id, askId: res.ask.ask_id, decision: "rejected" });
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

  app.onError((err, c) => c.json({ error: err.code || "internal_error", message: err.message }, err.status || 500));

  return { app, decide, decideAsk, spawnWorkflow, cancelRun };
}
