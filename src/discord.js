// Discord interface for prime-runner (orthogonal from pi-web).
// When guildId is set, auto-creates one #<prime> channel per prime under a category (default "Primes")
// and posts via per-prime webhooks so each prime speaks as itself. Owner messages in #<prime> resolve
// pending approvals for that prime or chat directly with its persistent conversation on workspaced.
// When guildId is unset, falls back to owner DM notifications + "approve/reject <runId>".

const API_BASE = "https://discord.com/api/v10";
const MAX_DISCORD_CHARS = 2000;
const MAX_REPORT_CHARS = 900;
const CONTINUED = "(continued)\n";
const WEBHOOK_NAME = "prime-runner";
const TYPING_INTERVAL_MS = 8_000;

export function parseApprovalCommand(text) {
  const m = /^\s*(approve|reject)\s+([a-zA-Z0-9_-]{4,80})(?:\s+([\s\S]+))?\s*$/i.exec(String(text || ""));
  if (!m) return null;
  return {
    approved: m[1].toLowerCase() === "approve",
    runId: m[2],
    note: (m[3] || "").trim(),
  };
}

/** Parses an in-channel approval decision for a prime with a pending ask gate. */
export function parsePrimeApprovalReply(text) {
  const raw = String(text || "").trim();
  if (!raw) return null;
  const bare = /^(y|yes|n|no)[.!]?$/i.exec(raw);
  if (bare) return { approved: /^y/i.test(bare[1]), note: "" };
  const explicit = /^(approve|reject)(?:\s+([\s\S]+))?$/i.exec(raw);
  if (explicit) return { approved: explicit[1].toLowerCase() === "approve", note: (explicit[2] || "").trim() };
  return null;
}

export function channelNameOf(primeName) {
  return String(primeName || "prime").toLowerCase().replace(/[^a-z0-9-_]/g, "-").slice(0, 100);
}

export function displayNameOf(prime, fallbackName = "Prime") {
  if (prime?.displayName) return prime.displayName;
  const name = prime?.name || fallbackName;
  return name ? name[0].toUpperCase() + name.slice(1) : "Prime";
}

export function formatRunUrl({ urlTemplate = "", publicUrl = "", prime = "", runId = "" } = {}) {
  const tpl = String(urlTemplate || "").trim();
  if (tpl) {
    return tpl
      .replaceAll("{prime}", encodeURIComponent(prime))
      .replaceAll("{run}", encodeURIComponent(runId));
  }
  const base = String(publicUrl || "").trim().replace(/\/+$/, "");
  if (!base) return "";
  return `${base}/?prime=${encodeURIComponent(prime)}&run=${encodeURIComponent(runId)}`;
}

function openFence(text) {
  let open = null;
  for (const line of text.split("\n")) {
    if (/^\s*```/.test(line)) open = open ? null : line.trim();
  }
  return open && open.length <= 20 ? open : open && "```";
}

/** Truncates proactive Discord reports to a single concise message. */
export function truncateDiscordReport(text, max = MAX_REPORT_CHARS, { hasUrl = false } = {}) {
  const cleaned = String(text || "").replace(/\n{3,}/g, "\n\n").trim();
  if (!cleaned || cleaned.length <= max) return cleaned;
  const suffix = hasUrl ? "\n… (full report in pi-web)" : "…";
  const room = Math.max(40, max - suffix.length);
  const win = cleaned.slice(0, room + 1);
  let cut = room;
  for (const sep of ["\n\n", "\n", " "]) {
    const at = win.lastIndexOf(sep);
    if (at >= Math.floor(room * 0.6)) { cut = at; break; }
  }
  return `${cleaned.slice(0, cut).trimEnd()}${suffix}`;
}

/** Splits text to Discord's 2000-char limit while preserving fenced code blocks. */
export function splitMessage(text, max = MAX_DISCORD_CHARS) {
  const trimmed = String(text || "").trim();
  if (!trimmed) return [];
  const parts = [];
  let rest = trimmed;
  while (rest.length > max) {
    const room = max - 4; // reserve room for closing "\n```"
    const win = rest.slice(0, room + 1);
    let cut = room;
    let skip = 0;
    for (const sep of ["\n\n", "\n", " "]) {
      const at = win.lastIndexOf(sep);
      if (at >= room / 2) { cut = at; skip = sep.length; break; }
    }
    let piece = rest.slice(0, cut);
    rest = rest.slice(cut + skip);
    const fence = openFence(piece);
    if (fence) { piece += "\n```"; rest = `${fence}\n${rest}`; }
    parts.push(piece);
  }
  parts.push(rest);
  return parts;
}

export function createDiscordNotifier({
  token = "",
  ownerUserId = "",
  guildId = "",
  categoryName = "Primes",
  publicUrl = "",
  urlTemplate = "",
  primes = null,
  onDecision = null,
  pendingApprovalForPrime = null,
  onChat = null,
  fetchImpl = globalThis.fetch,
  WebSocketImpl = globalThis.WebSocket,
  log = console.log,
} = {}) {
  if (!token || !ownerUserId) {
    return {
      enabled: false,
      async syncChannels() {},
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
  let syncing = null;
  const primeChannels = new Map(); // primeName -> { channelId, webhook: { id, token } | null }
  const channelToPrime = new Map(); // channelId -> primeName
  const chatQueues = new Map(); // primeName -> Promise chain

  async function api(method, path, body = undefined, { auth = true } = {}) {
    const headers = {};
    if (auth) headers.authorization = `Bot ${token}`;
    if (body !== undefined) headers["content-type"] = "application/json";
    const res = await fetchImpl(`${API_BASE}${path}`, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(15_000),
    });
    if (!res.ok) throw new Error(`Discord ${method} ${path} failed (${res.status})`);
    if (res.status === 204) return {};
    return res.json().catch(() => ({}));
  }

  async function ensureDmChannel() {
    if (dmChannelId) return dmChannelId;
    const ch = await api("POST", "/users/@me/channels", { recipient_id: ownerUserId });
    dmChannelId = ch.id;
    return dmChannelId;
  }

  async function ensureWebhook(channelId) {
    try {
      const hooks = await api("GET", `/channels/${channelId}/webhooks`);
      const existing = Array.isArray(hooks) ? hooks.find(h => h?.token && h?.name === WEBHOOK_NAME) || hooks.find(h => h?.token) : null;
      if (existing) return { id: existing.id, token: existing.token };
      const created = await api("POST", `/channels/${channelId}/webhooks`, { name: WEBHOOK_NAME });
      return created?.id && created?.token ? { id: created.id, token: created.token } : null;
    } catch (err) {
      log(`prime-runner: webhook setup failed for channel ${channelId}: ${err?.message || err}`);
      return null;
    }
  }

  async function syncChannels() {
    if (!guildId || !primes) return;
    if (syncing) return syncing;
    syncing = (async () => {
      try {
        const list = Object.values(primes.all() || {});
        if (list.length === 0) return;
        const channels = await api("GET", `/guilds/${guildId}/channels`);
        const all = Array.isArray(channels) ? channels : [];
        let category = categoryName
          ? all.find(c => c.type === 4 && String(c.name || "").toLowerCase() === categoryName.toLowerCase())
          : null;
        if (!category && categoryName) {
          try {
            category = await api("POST", `/guilds/${guildId}/channels`, { name: categoryName, type: 4 });
            if (category?.id) all.push(category);
          } catch (err) {
            log(`prime-runner: could not create category ${categoryName}: ${err?.message || err}`);
          }
        }
        const categoryId = category?.id || null;

        for (const prime of list) {
          const chName = channelNameOf(prime.name);
          const cached = primeChannels.get(prime.name);
          let ch = cached ? all.find(c => c.id === cached.channelId) : null;
          if (!ch) {
            ch = (categoryId && all.find(c => c.type === 0 && c.parent_id === categoryId && c.name === chName))
              || all.find(c => c.type === 0 && c.name === chName);
          }
          if (!ch) {
            ch = await api("POST", `/guilds/${guildId}/channels`, {
              name: chName,
              type: 0,
              ...(categoryId ? { parent_id: categoryId } : {}),
              ...(prime.description ? { topic: prime.description.slice(0, 1024) } : {}),
            });
            all.push(ch);
            log(`prime-runner: created Discord channel #${chName} (${ch.id})`);
          }
          const webhook = cached?.channelId === ch.id && cached.webhook ? cached.webhook : await ensureWebhook(ch.id);
          primeChannels.set(prime.name, { channelId: ch.id, webhook });
          channelToPrime.set(ch.id, prime.name);
        }
      } catch (err) {
        log(`prime-runner: discord channel sync failed: ${err?.message || err}`);
      } finally {
        syncing = null;
      }
    })();
    return syncing;
  }

  async function sendChannelChunks(channelId, content) {
    const chunks = splitMessage(content, MAX_DISCORD_CHARS - CONTINUED.length)
      .map((part, i) => (i ? CONTINUED + part : part));
    for (const chunk of chunks) {
      await api("POST", `/channels/${channelId}/messages`, { content: chunk });
    }
  }

  async function sendDmText(content) {
    const channelId = await ensureDmChannel();
    await sendChannelChunks(channelId, content);
  }

  async function sendAsPrime(primeName, content) {
    if (!guildId) {
      await sendDmText(content);
      return;
    }
    let entry = primeChannels.get(primeName);
    if (!entry) {
      await syncChannels();
      entry = primeChannels.get(primeName);
    }
    if (!entry) {
      await sendDmText(content);
      return;
    }
    const prime = primes?.get?.(primeName) || { name: primeName };
    const username = displayNameOf(prime, primeName);
    const chunks = splitMessage(content, MAX_DISCORD_CHARS - CONTINUED.length)
      .map((part, i) => (i ? CONTINUED + part : part));
    for (const chunk of chunks) {
      if (entry.webhook) {
        try {
          await api("POST", `/webhooks/${entry.webhook.id}/${entry.webhook.token}?wait=true`, {
            content: chunk,
            username,
            ...(prime.avatarUrl ? { avatar_url: prime.avatarUrl } : {}),
          }, { auth: false });
          continue;
        } catch (err) {
          log(`prime-runner: webhook send failed for ${primeName}, falling back to bot message: ${err?.message || err}`);
          entry.webhook = null;
        }
      }
      await api("POST", `/channels/${entry.channelId}/messages`, { content: chunk });
    }
  }

  async function react(channelId, messageId, emoji) {
    await api("PUT", `/channels/${channelId}/messages/${messageId}/reactions/${encodeURIComponent(emoji)}/@me`).catch(() => {});
  }

  function startTyping(channelId) {
    const ping = () => api("POST", `/channels/${channelId}/typing`).catch(() => {});
    ping();
    const timer = setInterval(ping, TYPING_INTERVAL_MS);
    timer.unref?.();
    return () => clearInterval(timer);
  }

  function enqueueChat(primeName, fn) {
    const prev = chatQueues.get(primeName) || Promise.resolve();
    const next = prev.then(fn, fn);
    const tracked = next.finally(() => { if (chatQueues.get(primeName) === tracked) chatQueues.delete(primeName); });
    chatQueues.set(primeName, tracked);
    return tracked;
  }

  async function handleMessage(msg) {
    if (!msg || msg.author?.id !== ownerUserId || msg.author?.bot || msg.webhook_id) return;
    const text = String(msg.content || "").trim();
    if (!text) return;

    // 1) Explicit "approve <runId>" / "reject <runId>" works in any channel or DM.
    const explicitCmd = parseApprovalCommand(text);
    if (explicitCmd && onDecision) {
      try {
        const ok = await onDecision({ ...explicitCmd, by: `discord:${ownerUserId}` });
        await react(msg.channel_id, msg.id, ok ? "✅" : "❓");
        await sendChannelChunks(msg.channel_id, ok
          ? `${explicitCmd.approved ? "Approved" : "Rejected"} run \`${explicitCmd.runId}\`.`
          : `No pending approval found for run \`${explicitCmd.runId}\`.`);
      } catch (err) {
        await sendChannelChunks(msg.channel_id, `Could not record decision for \`${explicitCmd.runId}\`: ${err?.message || err}`).catch(() => {});
      }
      return;
    }

    if (!guildId) return;
    let primeName = channelToPrime.get(msg.channel_id);
    if (!primeName) {
      await syncChannels();
      primeName = channelToPrime.get(msg.channel_id);
    }
    if (!primeName) return;

    // 2) Short "yes" / "no" / "approve" / "reject" resolves this prime's pending ask gate.
    const replyDecision = parsePrimeApprovalReply(text);
    if (replyDecision && pendingApprovalForPrime && onDecision) {
      const pending = await pendingApprovalForPrime(primeName);
      if (pending) {
        try {
          const targetId = pending.run_id || pending.ask_id;
          const ok = await onDecision({
            runId: targetId,
            approved: replyDecision.approved,
            note: replyDecision.note,
            by: `discord:${ownerUserId}`,
          });
          await react(msg.channel_id, msg.id, ok ? "✅" : "❓");
          const label = pending.step_id ? `step \`${pending.step_id}\`` : (pending.subject ? `ask **${pending.subject}**` : "ask");
          await sendAsPrime(primeName, ok
            ? `${replyDecision.approved ? "Approved" : "Rejected"} ${label} (\`${targetId}\`).`
            : `No pending approval found for \`${pending.run_id}\`.`);
        } catch (err) {
          await sendAsPrime(primeName, `Could not record decision: ${err?.message || err}`).catch(() => {});
        }
        return;
      }
    }

    // 3) Otherwise, chat directly with this prime's persistent conversation.
    if (!onChat) return;
    await enqueueChat(primeName, async () => {
      const stopTyping = startTyping(msg.channel_id);
      try {
        const res = await onChat({
          prime: primeName,
          text,
          messageId: msg.id,
          onDelivered: () => react(msg.channel_id, msg.id, "✅"),
        });
        if (res?.ok === false) {
          await sendAsPrime(primeName, `Turn failed: ${res.error || "unknown error"}`);
        } else if (res?.reply) {
          await sendAsPrime(primeName, res.reply);
        } else {
          await sendAsPrime(primeName, "_(finished with no text reply)_");
        }
      } catch (err) {
        await sendAsPrime(primeName, `Could not reach ${primeName}: ${err?.message || err}`).catch(() => {});
      } finally {
        stopTyping();
      }
    });
  }

  async function connect() {
    if (closed || typeof WebSocketImpl !== "function") return;
    try {
      const gw = await api("GET", "/gateway/bot");
      const url = `${gw.url || "wss://gateway.discord.gg"}/?v=10&encoding=json`;
      ws = new WebSocketImpl(url);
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
              // GUILDS | GUILD_MESSAGES | DIRECT_MESSAGES | MESSAGE_CONTENT
              intents: (1 << 0) | (1 << 9) | (1 << 12) | (1 << 15),
              properties: { os: "linux", browser: "prime-runner", device: "prime-runner" },
            },
          }));
        } else if (frame.op === 0 && frame.t === "READY") {
          syncChannels().catch(() => {});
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
    syncChannels,
    handleMessage,
    async sendReport({ prime, workflow, runId, text }) {
      const url = formatRunUrl({ urlTemplate, publicUrl, prime, runId });
      const summary = truncateDiscordReport(text, MAX_REPORT_CHARS, { hasUrl: Boolean(url) });
      if (!summary) return;
      const label = workflow === "__brief__" ? "scheduled check" : workflow === "__follow_up__" ? "follow-up" : workflow;
      const footer = url ? `*${label}* · <${url}>` : `*${label}* · \`${runId}\``;
      const body = guildId
        ? `${summary}\n${footer}`
        : `**[${prime}/${label}]**\n${summary}\n${footer}`;
      await sendAsPrime(prime, body);
    },
    async sendApproval({ prime, workflow, runId, stepId, prompt }) {
      const url = formatRunUrl({ urlTemplate, publicUrl, prime, runId });
      const link = url ? `\nUI: <${url}>` : "";
      const body = guildId
        ? `**Approval needed** (\`${workflow}\` · step \`${stepId}\`)\n${prompt}\n\n_Reply \`yes\` / \`approve\` or \`no\` / \`reject\` (optional note)._${link}`
        : `**Approval needed: ${prime}/${workflow}** (step \`${stepId}\`, run \`${runId}\`)\n${prompt}\n\nReply \`approve ${runId}\` or \`reject ${runId}\`.${link}`;
      await sendAsPrime(prime, body);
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
