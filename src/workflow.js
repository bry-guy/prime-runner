// Declarative YAML workflow interpreter on Absurd.
// One fixed Absurd task ("run-workflow") executes all prime briefs and YAML workflows using
// step-id checkpoints, heartbeat lease extension for long agent turns, and a beginStep/completeStep
// wrapper around awaitEvent to avoid Absurd #96 (timed-out awaitEvent re-arming on replay).
import { TimeoutError } from "absurd-sdk";
import { FOLLOW_UP_WORKFLOW } from "./follow-ups.js";
import { evaluateWhen, parseDurationSeconds, renderShellTemplate, renderTemplate } from "./template.js";

export const WORKFLOW_TASK_NAME = "run-workflow";

/** Removes trailing machine-only JSON decision fences (e.g. secretary/triage) before human delivery. */
export function stripMachineJsonBlocks(text) {
  const src = String(text || "");
  const cleaned = src.replace(/```json\s*\n([\s\S]*?)```/g, (full, body) => {
    try {
      const parsed = JSON.parse(body);
      if (parsed && typeof parsed === "object" && Array.isArray(parsed.decisions)) return "";
    } catch { /* keep non-decision or malformed blocks */ }
    return full;
  });
  return cleaned.replace(/\n{3,}/g, "\n\n").trim();
}

export function resolveConsolidateModel(prime, { stepModel = null, defaultConsolidateModel = null } = {}) {
  return stepModel || prime?.consolidateModel || defaultConsolidateModel || prime?.model || null;
}

/** Debounces out-of-band memory consolidation triggers per prime. */
export function createConsolidationDebouncer({ workspaced, delayMs = 30_000, log = console.log } = {}) {
  const timers = new Map();
  const inFlight = new Set();

  function trigger(primeName, { model = null } = {}) {
    if (timers.has(primeName)) clearTimeout(timers.get(primeName));
    const timer = setTimeout(async () => {
      timers.delete(primeName);
      if (inFlight.has(primeName)) { trigger(primeName, { model }); return; }
      inFlight.add(primeName);
      try {
        await workspaced.consolidateMemory(primeName, { model });
      } catch (error) {
        log(`prime-runner: debounced consolidation failed for ${primeName}: ${error?.message || error}`);
      } finally {
        inFlight.delete(primeName);
      }
    }, delayMs);
    timer.unref?.();
    timers.set(primeName, timer);
  }

  function clear() {
    for (const timer of timers.values()) clearTimeout(timer);
    timers.clear();
  }

  return { trigger, clear, pending: () => [...timers.keys()] };
}

async function withHeartbeat(ctx, claimTimeoutSec, fn) {
  const intervalMs = Math.max(5_000, Math.floor((claimTimeoutSec * 1000) / 3));
  let timer = null;
  if (typeof ctx.heartbeat === "function") {
    timer = setInterval(() => { ctx.heartbeat(claimTimeoutSec).catch(() => {}); }, intervalMs);
    timer.unref?.();
  }
  try { return await fn(); } finally { if (timer) clearInterval(timer); }
}

/**
 * Core workflow execution function, usable both inside an Absurd worker and in unit tests with a
 * mock TaskContext.
 */
export async function executeWorkflow(params, ctx, {
  primes,
  workspaced,
  store,
  notifier = null,
  consolidator = null,
  onFollowUps = null,
  defaultConsolidateModel = null,
  claimTimeoutSec = 180,
  log = console.log,
} = {}) {
  const { runId, prime: primeName, workflow: workflowName, input = {}, briefOverride = null } = params;
  const prime = primes.get(primeName);
  if (!prime) throw new Error(`unknown prime: ${primeName}`);

  const spec = workflowName === "__brief__"
    ? {
        name: "__brief__",
        steps: [
          { id: "brief", type: "agent", prompt: briefOverride || prime.brief || "Run standing check.", followUpDepth: 0 },
          ...(prime.memory ? [{ id: "consolidate", type: "consolidate" }] : []),
        ],
      }
    : workflowName === FOLLOW_UP_WORKFLOW
      ? {
          name: FOLLOW_UP_WORKFLOW,
          steps: [
            ...(Number(input?.delaySeconds) > 0 ? [{ id: "wait", type: "sleep", seconds: Number(input.delaySeconds) }] : []),
            {
              id: "run",
              type: "agent",
              prompt: String(input?.note || "Run scheduled follow-up."),
              followUpDepth: Number.isInteger(input?.depth) && input.depth >= 0 ? input.depth : 1,
              notify: true,
            },
            ...(prime.memory ? [{ id: "consolidate", type: "consolidate" }] : []),
          ],
        }
      : prime.workflows[workflowName];
  if (!spec) throw new Error(`unknown workflow ${primeName}/${workflowName}`);

  const stepResults = {};
  const scope = () => ({ prime: { name: prime.name, model: prime.model, brief: prime.brief }, input, steps: stepResults });

  async function postToConversation({ workflow, text, runSessionId = null }) {
    if (typeof workspaced?.postConversationNote !== "function") return null;
    try {
      const existingSessionId = store?.getConversation ? await store.getConversation(prime.name) : null;
      const out = await workspaced.postConversationNote({
        project: prime.name,
        grant: prime.grant,
        agent: prime.name,
        model: prime.model,
        existingSessionId,
        text,
        details: { workflow, runId, ...(runSessionId ? { runSessionId } : {}) },
      });
      if (out?.sessionId && out.sessionId !== existingSessionId && store?.setConversation) {
        await store.setConversation(prime.name, out.sessionId);
      }
      return out;
    } catch (err) {
      log(`prime-runner: could not post ${prime.name}/${workflow} report to conversation: ${err?.message || err}`);
      return null;
    }
  }

  async function deliverReport({ stepKey, notifyStepKey = `${stepKey}:notify`, workflow, text, runSessionId = null }) {
    const humanText = stripMachineJsonBlocks(text);
    if (!humanText) return;
    if (typeof workspaced?.postConversationNote === "function") {
      await ctx.step(`${stepKey}:conversation`, () => postToConversation({ workflow, text: humanText, runSessionId }));
    }
    if (notifier) {
      await ctx.step(notifyStepKey, () => notifier.sendReport({ prime: prime.name, workflow, runId, text: humanText }));
    }
  }

  await store?.updateRun(runId, { status: "running" });

  try {
    for (const step of spec.steps) {
      if (!evaluateWhen(step.when, scope())) {
        stepResults[step.id] = { skipped: true };
        await store?.updateRun(runId, { steps: stepResults });
        continue;
      }

      if (step.type === "run") {
        const command = renderShellTemplate(step.command, scope());
        const out = await ctx.step(step.id, () => withHeartbeat(ctx, claimTimeoutSec, () => workspaced.runCommand({
          project: prime.name,
          grant: prime.grant,
          agent: prime.name,
          command,
        })));
        stepResults[step.id] = out;
        await store?.updateRun(runId, { steps: stepResults });
        if (!out.ok && step.continueOnError !== true) throw new Error(`step ${step.id} failed (exit ${out.exitCode}): ${out.output}`);
      } else if (step.type === "agent") {
        const prompt = renderTemplate(step.prompt, scope());
        const model = step.model || prime.model;
        const followUpDepth = step.followUps === false
          ? null
          : Number.isInteger(step.followUpDepth) && step.followUpDepth >= 0
            ? step.followUpDepth
            : 0;
        const out = await ctx.step(step.id, () => withHeartbeat(ctx, claimTimeoutSec, () => workspaced.runAgentTurn({
          project: prime.name,
          grant: prime.grant,
          agent: prime.name,
          prompt,
          model,
          title: `${prime.name}: ${spec.name}/${step.id}`,
          followUpDepth,
          onHeartbeat: () => ctx.heartbeat?.(claimTimeoutSec).catch(() => {}),
        })));
        stepResults[step.id] = out;
        await store?.updateRun(runId, { steps: stepResults });
        if (onFollowUps && followUpDepth !== null && out.workspace) {
          await ctx.step(`${step.id}:follow-ups`, () => onFollowUps({ prime, workspace: out.workspace, depth: followUpDepth }));
        }
        if (prime.memory && step.consolidate === "debounce" && consolidator) {
          consolidator.trigger(prime.name, { model: resolveConsolidateModel(prime, { stepModel: step.model, defaultConsolidateModel }) });
        }
        if (!out.ok && step.continueOnError !== true) throw new Error(`agent step ${step.id} failed: ${out.error || "unknown error"}`);
        if (step.notify && out.reply) {
          await deliverReport({ stepKey: step.id, workflow: spec.name, text: out.reply, runSessionId: out.sessionId || null });
        }
      } else if (step.type === "role") {
        if (!prime.roles.includes(step.role)) {
          throw new Error(`prime ${prime.name} is not allowed to invoke role ${step.role}`);
        }
        const prompt = renderTemplate(step.prompt, scope());
        const model = step.model || prime.model;
        const out = await ctx.step(step.id, () => withHeartbeat(ctx, claimTimeoutSec, () => workspaced.runRoleTurn({
          prime: prime.name,
          role: step.role,
          prompt,
          model,
          title: `${step.role}: ${spec.name}/${step.id}`,
          onHeartbeat: () => ctx.heartbeat?.(claimTimeoutSec).catch(() => {}),
        })));
        stepResults[step.id] = out;
        await store?.updateRun(runId, { steps: stepResults });
        if (!out.ok && step.continueOnError !== true) throw new Error(`role step ${step.id} (${step.role}) failed: ${out.error || "unknown error"}`);
      } else if (step.type === "ask") {
        const prompt = renderTemplate(step.prompt, scope());
        const subject = step.subject
          ? renderTemplate(step.subject, scope())
          : `${prime.name}/${spec.name}:${step.id}`;
        const recommendation = step.recommendation ? renderTemplate(step.recommendation, scope()) : "";
        const eventName = `approval:${runId}:${step.id}`;
        const timeoutSeconds = parseDurationSeconds(step.timeout, 24 * 3600);
        await ctx.step(`${step.id}:prompt`, async () => {
          await store?.recordApproval({
            runId,
            stepId: step.id,
            prime: prime.name,
            eventName,
            prompt,
            subject,
            recommendation,
            options: Array.isArray(step.options) ? step.options : null,
          });
          await store?.updateRun(runId, { status: "waiting_approval", steps: stepResults });
          await postToConversation({ workflow: spec.name, text: `**Approval needed** (\`${spec.name}\` · step \`${step.id}\`)\n${prompt}` });
          if (notifier) await notifier.sendApproval({ prime: prime.name, workflow: spec.name, runId, stepId: step.id, prompt });
          return { eventName };
        });

        // Wrap awaitEvent in beginStep/completeStep so a timeout is checkpointed once and never
        // re-arms on subsequent sleeps or replays (Absurd #96).
        const handle = await ctx.beginStep(step.id);
        let outcome;
        if (handle.done) {
          outcome = handle.state;
        } else {
          let payload = null;
          let timedOut = false;
          try {
            payload = await ctx.awaitEvent(eventName, {
              stepName: `${step.id}:event`,
              ...(timeoutSeconds > 0 ? { timeout: timeoutSeconds } : {}),
            });
          } catch (err) {
            if (err instanceof TimeoutError || err?.name === "TimeoutError") timedOut = true;
            else throw err; // SuspendTask / CancelledTask must propagate untouched
          }
          outcome = timedOut
            ? { approved: false, timedOut: true, by: null, note: "timed out" }
            : { approved: Boolean(payload?.approved), timedOut: false, by: payload?.by ?? null, note: payload?.note ?? "" };
          await store?.resolveApproval(runId, step.id, {
            status: timedOut ? "timed_out" : outcome.approved ? "approved" : "rejected",
            decidedBy: outcome.by,
            note: outcome.note,
          });
          await ctx.completeStep(handle, outcome);
        }
        stepResults[step.id] = outcome;
        await store?.updateRun(runId, { status: "running", steps: stepResults });
        if (!outcome.approved && step.abortOnReject !== false) {
          const finalStatus = outcome.timedOut ? "timed_out" : "rejected";
          const summary = { status: finalStatus, steps: stepResults };
          await store?.updateRun(runId, { status: finalStatus, steps: stepResults, result: summary, completed: true });
          return summary;
        }
      } else if (step.type === "sleep") {
        const seconds = parseDurationSeconds(step.duration ?? step.seconds, 0);
        if (seconds > 0) await ctx.sleepFor(step.id, seconds);
        stepResults[step.id] = { sleptSeconds: seconds };
        await store?.updateRun(runId, { steps: stepResults });
      } else if (step.type === "wait") {
        const interval = Math.max(1, parseDurationSeconds(step.interval ?? step.intervalSeconds, 60));
        const maxAttempts = Math.max(1, Number(step.maxAttempts ?? 30));
        let ready = false;
        let last = null;
        for (let attempt = 1; attempt <= maxAttempts; attempt++) {
          const checkId = `${step.id}:check:${attempt}`;
          if (step.command) {
            const command = renderShellTemplate(step.command, scope());
            last = await ctx.step(checkId, () => workspaced.runCommand({
              project: prime.name,
              grant: prime.grant,
              agent: prime.name,
              command,
            }));
            ready = Boolean(last.ok);
          } else if (step.prompt) {
            const prompt = renderTemplate(step.prompt, scope());
            last = await ctx.step(checkId, () => withHeartbeat(ctx, claimTimeoutSec, () => workspaced.runAgentTurn({
              project: prime.name,
              grant: prime.grant,
              agent: prime.name,
              prompt,
              model: step.model || prime.model,
              title: `${prime.name}: ${spec.name}/${step.id} (${attempt})`,
            })));
            const expect = step.expect || "READY";
            ready = Boolean(last.ok && typeof last.reply === "string" && last.reply.includes(expect));
          } else {
            throw new Error(`wait step ${step.id} requires command or prompt`);
          }
          if (ready) break;
          if (attempt < maxAttempts) await ctx.sleepFor(`${step.id}:sleep:${attempt}`, interval);
        }
        stepResults[step.id] = { ready, last };
        await store?.updateRun(runId, { steps: stepResults });
        if (!ready && step.continueOnError !== true) throw new Error(`wait step ${step.id} timed out after ${maxAttempts} attempts`);
      } else if (step.type === "consolidate") {
        if (!prime.memory) {
          stepResults[step.id] = { skipped: true, reason: "memory_disabled" };
        } else {
          const out = await ctx.step(step.id, () => withHeartbeat(ctx, claimTimeoutSec, () => workspaced.consolidateMemory(prime.name, {
            model: resolveConsolidateModel(prime, { stepModel: step.model, defaultConsolidateModel }),
          })));
          stepResults[step.id] = out;
        }
        await store?.updateRun(runId, { steps: stepResults });
      }
    }

    const summary = { status: "completed", steps: stepResults };
    await store?.updateRun(runId, { status: "completed", steps: stepResults, result: summary, completed: true });
    if (spec.name === "__brief__" && stepResults.brief?.reply) {
      await deliverReport({
        stepKey: "brief",
        notifyStepKey: "brief:report",
        workflow: "brief",
        text: stepResults.brief.reply,
        runSessionId: stepResults.brief.sessionId || null,
      });
    }
    return summary;
  } catch (error) {
    // Let Absurd SuspendTask / CancelledTask pass straight through without marking failed.
    if (error?.name === "SuspendTask" || error?.name === "CancelledTask") throw error;
    await store?.updateRun(runId, { status: "failed", steps: stepResults, error: error?.message || String(error), completed: true });
    throw error;
  }
}

export function registerWorkflowTask(absurd, deps) {
  absurd.registerTask(
    { name: WORKFLOW_TASK_NAME, defaultMaxAttempts: 2 },
    async (params, ctx) => executeWorkflow(params, ctx, deps),
  );
}
