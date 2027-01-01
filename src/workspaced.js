// HTTP client for workspaced: prime-runner holds zero cluster, app, model, or GitHub credentials.
// Every prime turn, role run, shell check, memory read, and consolidation step runs inside a
// workspaced-managed OpenShell sandbox.

const sleep = ms => new Promise(r => setTimeout(r, ms));

export function finalAssistantReply(records) {
  if (!Array.isArray(records)) return "";
  for (let i = records.length - 1; i >= 0; i--) {
    const rec = records[i];
    if (rec?.role === "assistant" && typeof rec.text === "string" && rec.text.trim()) return rec.text.trim();
    if (rec?.role === "assistant" && Array.isArray(rec.content)) {
      const text = rec.content.filter(c => c?.type === "text" && c.text).map(c => c.text).join("\n").trim();
      if (text) return text;
    }
  }
  return "";
}

function lastAssistantMarker(records) {
  if (!Array.isArray(records)) return null;
  for (let i = records.length - 1; i >= 0; i--) {
    const rec = records[i];
    if (rec?.role === "assistant") return `${i}:${rec.id || ""}:${finalAssistantReply([rec]).length}`;
  }
  return null;
}

export function createWorkspacedClient({
  baseUrl,
  token = "",
  fetchImpl = globalThis.fetch,
  readyTimeoutMs = 180_000,
  turnPollMs = 2_000,
  turnTimeoutMs = 20 * 60_000,
} = {}) {
  if (!baseUrl) throw new Error("WORKSPACED_URL is required");
  const root = baseUrl.replace(/\/+$/, "");

  async function req(method, p, body = undefined, { timeoutMs = 60_000, prime = null } = {}) {
    const headers = { ...(token ? { authorization: `Bearer ${token}` } : {}) };
    if (prime) headers["x-pi-prime"] = String(prime);
    if (body !== undefined) headers["content-type"] = "application/json";
    const res = await fetchImpl(`${root}${p}`, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(timeoutMs),
    });
    const text = await res.text();
    let json = null;
    try { json = text ? JSON.parse(text) : {}; } catch { json = { raw: text }; }
    return { status: res.status, body: json };
  }

  async function listWorkspaces({ prime = null } = {}) {
    const res = await req("GET", "/v1/workspaces", undefined, { prime });
    if (res.status >= 300) throw new Error(`workspaced list failed (${res.status}): ${res.body?.message || res.body?.error || ""}`);
    return res.body?.workspaces || [];
  }

  async function listGrants({ prime = null } = {}) {
    const res = await req("GET", "/v1/grants", undefined, { prime });
    if (res.status >= 300) throw new Error(`workspaced grants failed (${res.status})`);
    return res.body?.grants || [];
  }

  async function waitReady(name, { prime = null } = {}) {
    const deadline = Date.now() + readyTimeoutMs;
    for (;;) {
      const res = await req("GET", `/v1/workspaces/${encodeURIComponent(name)}/api/health`, undefined, { timeoutMs: 15_000, prime }).catch(() => ({ status: 503, body: {} }));
      if (res.status === 200) return;
      if (res.body?.error === "workspace_failed") throw new Error(res.body.message || `workspace ${name} failed`);
      if (Date.now() > deadline) throw new Error(`timed out waiting for workspace ${name} to become ready`);
      await sleep(2_000);
    }
  }

  async function ensureWorker({ project, grant, provider = "openshell", prime = project }) {
    const list = await listWorkspaces({ prime });
    const existing = list.find(w => w.repository === `project:${project}`);
    if (existing) {
      if ((existing.grant || "default") !== grant) throw new Error(`project ${project} runs under grant ${existing.grant}, expected ${grant}`);
      if (provider && existing.provider !== provider) throw new Error(`project ${project} is not an ${provider} sandbox`);
      await req("POST", `/v1/workspaces/${encodeURIComponent(existing.name)}/wake`, undefined, { prime });
      await waitReady(existing.name, { prime });
      return existing.name;
    }
    const created = await req("POST", "/v1/workspaces", { project, grant }, { timeoutMs: 300_000, prime });
    if (created.status >= 300) throw new Error(`could not create workspace ${project} (${created.body?.error || created.status}): ${created.body?.message || ""}`);
    const name = created.body?.name || project;
    await waitReady(name, { prime });
    return name;
  }

  async function createSession(workspace, project, { name, agent, kind = "run", followUpDepth = null, prime = null }) {
    const deadline = Date.now() + 60_000;
    const body = {
      name,
      agent,
      kind,
      ...(Number.isInteger(followUpDepth) && followUpDepth >= 0 ? { followUpDepth } : {}),
    };
    for (;;) {
      const res = await req("POST", `/v1/workspaces/${encodeURIComponent(workspace)}/api/projects/${encodeURIComponent(`pp-${project}`)}/sessions`, body, { prime });
      if (res.status < 300 && res.body?.id) return res.body.id;
      if (![404, 503].includes(res.status) || Date.now() > deadline) {
        throw new Error(`could not create session in ${workspace} (${res.body?.error || res.status})`);
      }
      await sleep(2_000);
    }
  }

  async function ensureConversation({ project, grant, agent, model = null, existingSessionId = null, prime = project }) {
    const workspace = await ensureWorker({ project, grant, prime });
    const encWs = encodeURIComponent(workspace);
    if (existingSessionId) {
      const tr = await req("GET", `/v1/workspaces/${encWs}/api/sessions/${encodeURIComponent(existingSessionId)}/transcript`, undefined, { timeoutMs: 30_000, prime });
      if (tr.status === 200 && tr.body) {
        return { workspace, sessionId: existingSessionId, records: tr.body.records || [] };
      }
    }
    const st = await req("GET", `/v1/workspaces/${encWs}/api/state`, undefined, { timeoutMs: 30_000, prime });
    const proj = st.status === 200 ? (st.body?.projects || []).find(p => p.id === `pp-${project}`) : null;
    const found = (proj?.sessions || []).find(s => s?.name === agent || s?.title === agent);
    if (found?.id) {
      const tr = await req("GET", `/v1/workspaces/${encWs}/api/sessions/${encodeURIComponent(found.id)}/transcript`, undefined, { timeoutMs: 30_000, prime });
      if (tr.status === 200 && tr.body) {
        return { workspace, sessionId: found.id, records: tr.body.records || [] };
      }
    }
    const sessionId = await createSession(workspace, project, { name: agent, agent, kind: "conversation", followUpDepth: 0, prime });
    if (model) {
      await req("POST", `/v1/workspaces/${encWs}/api/sessions/${encodeURIComponent(sessionId)}/model`, { model }, { prime });
    }
    return { workspace, sessionId, records: [] };
  }

  async function postConversationNote({
    project,
    grant,
    agent,
    model = null,
    existingSessionId = null,
    text,
    details = undefined,
    prime = project,
  }) {
    const bodyText = String(text || "").trim();
    if (!bodyText) return null;
    const { workspace, sessionId } = await ensureConversation({ project, grant, agent, model, existingSessionId, prime });
    const encWs = encodeURIComponent(workspace);
    const encId = encodeURIComponent(sessionId);
    const res = await req(
      "POST",
      `/v1/workspaces/${encWs}/api/sessions/${encId}/note`,
      { text: bodyText, ...(details && typeof details === "object" ? { details } : {}) },
      { timeoutMs: 30_000, prime },
    );
    if (res.status >= 300) {
      throw new Error(`could not post conversation note (${res.body?.error || res.status})`);
    }
    return { workspace, sessionId };
  }

  async function sendConversationMessage({
    project,
    grant,
    agent,
    model = null,
    existingSessionId = null,
    text,
    clientMessageId = null,
    onDelivered = null,
    onPoll = null,
    prime = project,
  }) {
    const { workspace, sessionId, records } = await ensureConversation({ project, grant, agent, model, existingSessionId, prime });
    const encWs = encodeURIComponent(workspace);
    const encId = encodeURIComponent(sessionId);
    const beforeCount = Array.isArray(records) ? records.length : 0;
    const beforeMarker = lastAssistantMarker(records);
    const body = { text, mode: "steer", ...(clientMessageId ? { clientMessageId } : {}) };

    let send = await req("POST", `/v1/workspaces/${encWs}/api/sessions/${encId}/message`, body, { prime });
    if (send.status === 409 && send.body?.error === "model_required" && model) {
      await req("POST", `/v1/workspaces/${encWs}/api/sessions/${encId}/model`, { model }, { prime });
      send = await req("POST", `/v1/workspaces/${encWs}/api/sessions/${encId}/message`, body, { prime });
    }
    if (send.status >= 300) throw new Error(`could not send message (${send.body?.error || send.status})`);
    await onDelivered?.({ workspace, sessionId });

    const deadline = Date.now() + turnTimeoutMs;
    let sawStreaming = false;
    let idlePolls = 0;
    for (;;) {
      await onPoll?.();
      const tr = await req("GET", `/v1/workspaces/${encWs}/api/sessions/${encId}/transcript`, undefined, { timeoutMs: 30_000, prime });
      if (tr.status === 200 && tr.body) {
        if (tr.body.streaming) {
          sawStreaming = true;
          idlePolls = 0;
        } else {
          const recs = tr.body.records || [];
          const hasNewReply = lastAssistantMarker(recs) !== beforeMarker;
          const grew = recs.length > beforeCount;
          if (sawStreaming || hasNewReply || tr.body.error || (grew && idlePolls >= 1) || idlePolls >= 3) {
            return {
              workspace,
              sessionId,
              reply: hasNewReply || sawStreaming ? finalAssistantReply(recs) : "",
              ok: !tr.body.error,
              error: tr.body.error || null,
            };
          }
          idlePolls += 1;
        }
      }
      if (Date.now() > deadline) throw new Error(`timed out waiting for reply in ${workspace}/${sessionId}`);
      await sleep(turnPollMs);
    }
  }

  async function runAgentTurn({ project, grant, agent, prompt, model = null, title = null, followUpDepth = null, onHeartbeat = null, prime = project }) {
    const workspace = await ensureWorker({ project, grant, prime });
    const sessionId = await createSession(workspace, project, {
      name: title || `${agent}: ${new Date().toISOString().slice(0, 16).replace("T", " ")}`,
      agent,
      followUpDepth,
      prime,
    });
    if (model) {
      const setModel = await req("POST", `/v1/workspaces/${encodeURIComponent(workspace)}/api/sessions/${encodeURIComponent(sessionId)}/model`, { model }, { prime });
      if (setModel.status >= 300) throw new Error(`could not set model ${model} (${setModel.body?.error || setModel.status})`);
    }
    const send = await req("POST", `/v1/workspaces/${encodeURIComponent(workspace)}/api/sessions/${encodeURIComponent(sessionId)}/message`, { text: prompt }, { prime });
    if (send.status >= 300) throw new Error(`could not send prompt (${send.body?.error || send.status})`);

    const deadline = Date.now() + turnTimeoutMs;
    for (;;) {
      onHeartbeat?.();
      const tr = await req("GET", `/v1/workspaces/${encodeURIComponent(workspace)}/api/sessions/${encodeURIComponent(sessionId)}/transcript`, undefined, { timeoutMs: 30_000, prime });
      if (tr.status === 200 && tr.body && !tr.body.streaming) {
        const reply = finalAssistantReply(tr.body.records);
        const errored = Boolean(tr.body.error);
        return { workspace, sessionId, reply, ok: !errored, error: tr.body.error || null };
      }
      if (Date.now() > deadline) throw new Error(`timed out waiting for turn in ${workspace}/${sessionId}`);
      await sleep(turnPollMs);
    }
  }

  async function runRoleTurn({ prime, role, prompt, model = null, title = null, onHeartbeat = null }) {
    const grants = await listGrants({ prime });
    const grant = grants.find(g => g.role === role && g.provider === "openshell" && g.repos?.includes(`project:${prime}-${g.name}`));
    if (!grant) throw new Error(`role ${role} is not granted to ${prime} in workspaced`);
    return runAgentTurn({
      project: `${prime}-${grant.name}`,
      grant: grant.name,
      agent: role,
      prompt,
      model,
      title: title || `${role}: ${prime}`,
      onHeartbeat,
      prime,
    });
  }

  async function runCommand({ project, grant, agent, command, prime = project }) {
    const workspace = await ensureWorker({ project, grant, prime });
    const sessionId = await createSession(workspace, project, {
      name: `${agent}: check`,
      agent,
      prime,
    });
    const res = await req("POST", `/v1/workspaces/${encodeURIComponent(workspace)}/api/sessions/${encodeURIComponent(sessionId)}/bang`, { command }, { timeoutMs: 120_000, prime });
    if (res.status >= 300) {
      return { workspace, sessionId, ok: false, exitCode: res.body?.exitCode ?? 1, output: res.body?.output || res.body?.message || `status ${res.status}` };
    }
    const exitCode = res.body?.exitCode ?? 0;
    return { workspace, sessionId, ok: exitCode === 0, exitCode, output: res.body?.output || "" };
  }

  async function consolidateMemory(primeName, { model = null, prime = primeName } = {}) {
    const res = await req("POST", `/v1/workspaces/${encodeURIComponent(primeName)}/consolidate`, model ? { model } : {}, { timeoutMs: 360_000, prime });
    if (res.status >= 300) throw new Error(`consolidate ${primeName} failed (${res.body?.error || res.status}): ${res.body?.message || ""}`);
    return res.body?.result || res.body;
  }

  async function getMemory(primeName) {
    const res = await req("GET", `/v1/workspaces/${encodeURIComponent(primeName)}/api/memory`, undefined, { timeoutMs: 20_000, prime: primeName });
    if (res.status >= 300) return { configured: false, unavailable: true, error: res.body?.error || `status_${res.status}`, core: null, topics: [], inboxCount: 0 };
    return res.body;
  }

  async function getMemoryTopic(primeName, slug) {
    const res = await req("GET", `/v1/workspaces/${encodeURIComponent(primeName)}/api/memory/topics/${encodeURIComponent(slug)}`, undefined, { timeoutMs: 20_000, prime: primeName });
    return res;
  }

  async function getFollowUps(workspace, { prime = null } = {}) {
    const res = await req("GET", `/v1/workspaces/${encodeURIComponent(workspace)}/api/follow-ups`, undefined, { timeoutMs: 20_000, prime });
    if (res.status === 404 || res.status === 501) return { unavailable: true, requests: [] };
    if (res.status >= 300) throw new Error(`get follow-ups from ${workspace} failed (${res.body?.error || res.status})`);
    return { unavailable: false, requests: Array.isArray(res.body?.requests) ? res.body.requests : [] };
  }

  async function ackFollowUps(workspace, { ids = [], pending = [], refused = [] }, { prime = null } = {}) {
    const res = await req("POST", `/v1/workspaces/${encodeURIComponent(workspace)}/api/follow-ups/ack`, { ids, pending, refused }, { timeoutMs: 20_000, prime });
    if (res.status >= 300) throw new Error(`ack follow-ups on ${workspace} failed (${res.body?.error || res.status})`);
    return res.body;
  }

  return {
    listWorkspaces,
    listGrants,
    ensureWorker,
    ensureConversation,
    postConversationNote,
    sendConversationMessage,
    runAgentTurn,
    runRoleTurn,
    runCommand,
    consolidateMemory,
    getMemory,
    getMemoryTopic,
    getFollowUps,
    ackFollowUps,
  };
}
