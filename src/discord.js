// Optional dedicated Discord bot for prime-runner (Locked-In Decision #2: separate bot token
// from pi-web so prime-runner stays independent). Sends reports and approval prompts to the owner
// DM channel and listens for "approve <runId> [note]" / "reject <runId> [note]" replies.

const API_BASE = "https://discord.com/api/v10";
const MAX_DISCORD_CHARS = 1900;

export function parseApprovalCommand(text) {
  const m = /^\s*(approve|reject)\s+([a-zA-Z0-9_-]{4,80})(?:\s+([\s\S]+))?\s*$/i.exec(String(text || ""));
  if (!m) return null;
  return {
    approved: m[1].toLowerCase() === "approve",
    runId: m[2],
    note: (m[3] || "").trim(),
  };
}

export function createDiscordNotifier({
  token = "",
  ownerUserId = "",
  publicUrl = "",
  onDecision = null,
  fetchImpl = globalThis.fetch,
  log = console.log,
} = {}) {
  if (!token || !ownerUserId) {
    return {
      enabled: false,
      async sendReport() {},
      async sendApproval() {},
      start() {},
      stop() {},
    };
  }

  let dmChannelId = null;
  let ws = null;
  let hb = null;
  let seq = null;
  let closed = false;

  async function api(method, path, body = undefined) {
    const res = await fetchImpl(`${API_BASE}${path}`, {
      method,
      headers: {
        authorization: `Bot ${token}`,
        ...(body !== undefined ? { "content-type": "application/json" } : {}),
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(15_000),
    });
    if (!res.ok) throw new Error(`Discord ${method} ${path} failed (${res.status})`);
    return res.json().catch(() => ({}));
  }

  async function ensureDmChannel() {
    if (dmChannelId) return dmChannelId;
    const ch = await api("POST", "/users/@me/channels", { recipient_id: ownerUserId });
    dmChannelId = ch.id;
    return dmChannelId;
  }

  async function sendText(content) {
    const channelId = await ensureDmChannel();
    const trimmed = String(content || "").trim();
    const chunks = [];
    for (let i = 0; i < trimmed.length; i += MAX_DISCORD_CHARS) chunks.push(trimmed.slice(i, i + MAX_DISCORD_CHARS));
    for (const chunk of chunks) {
      await api("POST", `/channels/${channelId}/messages`, { content: chunk });
    }
  }

  async function handleMessage(msg) {
    if (!msg || msg.author?.id !== ownerUserId) return;
    const cmd = parseApprovalCommand(msg.content);
    if (!cmd || !onDecision) return;
    try {
      const ok = await onDecision({ ...cmd, by: `discord:${ownerUserId}` });
      await sendText(ok
        ? `${cmd.approved ? "Approved" : "Rejected"} run \`${cmd.runId}\`.`
        : `No pending approval found for run \`${cmd.runId}\`.`);
    } catch (err) {
      await sendText(`Could not record decision for \`${cmd.runId}\`: ${err?.message || err}`).catch(() => {});
    }
  }

  async function connect() {
    if (closed || typeof WebSocket !== "function") return;
    try {
      const gw = await api("GET", "/gateway/bot");
      const url = `${gw.url || "wss://gateway.discord.gg"}/?v=10&encoding=json`;
      ws = new WebSocket(url);
      ws.addEventListener("message", ev => {
        const frame = JSON.parse(String(ev.data));
        if (frame.s != null) seq = frame.s;
        if (frame.op === 10) {
          const interval = frame.d?.heartbeat_interval || 41250;
          if (hb) clearInterval(hb);
          hb = setInterval(() => { if (ws?.readyState === 1) ws.send(JSON.stringify({ op: 1, d: seq })); }, interval);
          hb.unref?.();
          ws.send(JSON.stringify({
            op: 2,
            d: {
              token,
              intents: (1 << 12) | (1 << 15), // DIRECT_MESSAGES | MESSAGE_CONTENT
              properties: { os: "linux", browser: "prime-runner", device: "prime-runner" },
            },
          }));
        } else if (frame.op === 0 && frame.t === "MESSAGE_CREATE") {
          handleMessage(frame.d).catch(e => log(`prime-runner: discord message error: ${e.message}`));
        }
      });
      ws.addEventListener("close", () => {
        if (hb) clearInterval(hb);
        hb = null;
        if (!closed) setTimeout(connect, 5_000).unref?.();
      });
    } catch (err) {
      log(`prime-runner: discord gateway connect failed: ${err?.message || err}`);
      if (!closed) setTimeout(connect, 15_000).unref?.();
    }
  }

  return {
    enabled: true,
    async sendReport({ prime, workflow, runId, text }) {
      const link = publicUrl ? `\n${publicUrl.replace(/\/+$/, "")}/?prime=${encodeURIComponent(prime)}&run=${encodeURIComponent(runId)}` : "";
      await sendText(`**[${prime}/${workflow}]** (\`${runId}\`)\n${text}${link}`);
    },
    async sendApproval({ prime, workflow, runId, stepId, prompt }) {
      const link = publicUrl ? `\nUI: ${publicUrl.replace(/\/+$/, "")}/?prime=${encodeURIComponent(prime)}&run=${encodeURIComponent(runId)}` : "";
      await sendText(
        `**Approval needed: ${prime}/${workflow}** (step \`${stepId}\`, run \`${runId}\`)\n${prompt}\n\nReply \`approve ${runId}\` or \`reject ${runId}\`.${link}`,
      );
    },
    start() { closed = false; connect(); },
    stop() {
      closed = true;
      if (hb) clearInterval(hb);
      hb = null;
      try { ws?.close(); } catch { /* ignore */ }
    },
  };
}
