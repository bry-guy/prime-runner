export const FOLLOW_UP_WORKFLOW = "__follow_up__";
export const SOONEST_MS = 10 * 60_000;
export const LATEST_MS = 30 * 24 * 3600_000;
export const MAX_PENDING = 5;
export const MAX_NOTE_BYTES = 4 * 1024;
export const MAX_CHAIN = 3;

function isActiveStatus(status) {
  return status === "queued" || status === "running";
}

function toActiveEntry(run) {
  const input = run?.input && typeof run.input === "object" ? run.input : {};
  return {
    runId: run.run_id,
    taskId: run.task_id,
    requestId: typeof input.requestId === "string" && input.requestId ? input.requestId : run.run_id,
    due: typeof input.due === "string" ? input.due : null,
    note: typeof input.note === "string" ? input.note : "",
  };
}

export async function listActiveFollowUps(store, primeName) {
  const runs = await store.listRuns({ prime: primeName, limit: 200 });
  return runs
    .filter(run => run?.workflow === FOLLOW_UP_WORKFLOW && isActiveStatus(run.status))
    .map(toActiveEntry);
}

export async function drainWorkerFollowUps({
  prime,
  workspace,
  depth = 0,
  workspaced,
  store,
  spawnWorkflow,
  cancelRun,
  now = Date.now,
}) {
  const fetched = await workspaced.getFollowUps(workspace, { prime: prime.name });
  if (!fetched || fetched.unavailable) {
    return { drained: 0, scheduled: [], cancelled: [], refused: [] };
  }
  const requests = Array.isArray(fetched.requests) ? fetched.requests : [];
  const active = await listActiveFollowUps(store, prime.name);
  const ids = [];
  const scheduled = [];
  const cancelled = [];
  const refused = [];

  for (const req of requests) {
    if (!req || typeof req.id !== "string" || !req.id) continue;
    ids.push(req.id);

    if (typeof req.cancel === "string" && req.cancel.trim()) {
      const target = req.cancel.trim();
      const idx = active.findIndex(item => item.runId === target || item.requestId === target);
      if (idx >= 0) {
        const match = active[idx];
        await cancelRun(match.runId);
        active.splice(idx, 1);
        cancelled.push(match.runId);
      }
      continue;
    }

    const currentNow = now();
    if (depth >= MAX_CHAIN) {
      refused.push({ id: req.id, reason: `chain limit reached (${MAX_CHAIN} follow-ups in a row)` });
      continue;
    }

    const note = typeof req.note === "string" ? req.note.trim() : "";
    if (!note) {
      refused.push({ id: req.id, reason: "follow-up note is empty" });
      continue;
    }
    if (Buffer.byteLength(note) > MAX_NOTE_BYTES) {
      refused.push({ id: req.id, reason: `follow-up note exceeds ${MAX_NOTE_BYTES} bytes` });
      continue;
    }

    const requestedDueMs = Date.parse(String(req.due || ""));
    if (!Number.isFinite(requestedDueMs)) {
      refused.push({ id: req.id, reason: "invalid due timestamp" });
      continue;
    }
    if (requestedDueMs > currentNow + LATEST_MS + 60_000) {
      refused.push({ id: req.id, reason: `follow-up is more than ${LATEST_MS / (24 * 3600_000)} days away` });
      continue;
    }

    if (active.some(item => item.requestId === req.id)) {
      continue;
    }
    if (active.length >= MAX_PENDING) {
      refused.push({ id: req.id, reason: `limit of ${MAX_PENDING} pending follow-ups reached` });
      continue;
    }

    const effectiveDueMs = Math.max(requestedDueMs, currentNow + SOONEST_MS);
    const delaySeconds = Math.max(1, Math.round((effectiveDueMs - currentNow) / 1000));
    const due = new Date(effectiveDueMs).toISOString();
    const spawned = await spawnWorkflow({
      prime,
      workflowName: FOLLOW_UP_WORKFLOW,
      kind: "follow-up",
      dedupeKey: `follow-up:${prime.name}:${req.id}`,
      input: {
        requestId: req.id,
        due,
        delaySeconds,
        note,
        depth: depth + 1,
      },
    });
    const entry = {
      runId: spawned.runId,
      taskId: spawned.taskId,
      requestId: req.id,
      due,
      note,
    };
    if (spawned.created !== false) {
      active.push(entry);
      scheduled.push(entry);
    }
  }

  const pending = active
    .filter(item => item.due)
    .map(item => ({ id: item.runId, due: item.due, note: item.note }))
    .sort((a, b) => Date.parse(a.due) - Date.parse(b.due));

  await workspaced.ackFollowUps(workspace, { ids, pending, refused }, { prime: prime.name });
  return { drained: ids.length, scheduled, cancelled, refused };
}
