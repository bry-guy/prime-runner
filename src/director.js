const MAX_INGEST_BATCH = 100;
const MAX_PAYLOAD_BYTES = 64 * 1024;

const VALID_SOURCES = new Set(["pi-sync", "mem", "prime-runner", "switchboard", "manual"]);
const VALID_ORIGINS = new Set(["rules_inbox", "director_shadow", "director_live"]);
const VALID_BANDS = new Set(["auto_handle", "act_notify", "escalate"]);
const VALID_ACTORS = new Set(["human", "director"]);
const VALID_CLIENTS = new Set(["cli", "pi-web", "discord", "runner"]);
const VALID_VERDICTS = new Set(["agree", "better_than_me", "unnecessary_escalation", "should_have_escalated", "wrong_answer"]);
const VALID_SEVERITIES = new Set(["low", "medium", "high"]);

function nonEmptyString(value) {
  return typeof value === "string" && value.trim().length > 0;
}

function validateEvent(raw, index) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return `events[${index}] must be an object`;
  if (!nonEmptyString(raw.idempotency_key)) return `events[${index}].idempotency_key is required`;
  if (!VALID_SOURCES.has(raw.source)) return `events[${index}].source must be one of ${[...VALID_SOURCES].join(", ")}`;
  if (!nonEmptyString(raw.prime)) return `events[${index}].prime is required`;
  if (!nonEmptyString(raw.domain)) return `events[${index}].domain is required`;
  if (!nonEmptyString(raw.event_kind)) return `events[${index}].event_kind is required`;
  const payload = raw.payload_untrusted ?? {};
  if (typeof payload !== "object" || Array.isArray(payload) || payload === null) {
    return `events[${index}].payload_untrusted must be a JSON object`;
  }
  const bytes = Buffer.byteLength(JSON.stringify(payload), "utf8");
  if (bytes > MAX_PAYLOAD_BYTES) {
    return `events[${index}].payload_untrusted exceeds ${MAX_PAYLOAD_BYTES} bytes`;
  }
  return null;
}

export function registerDirectorRoutes(app, { directorStore, decide = null }) {
  app.get("/v1/inbox", async c => {
    const includeAll = c.req.query("mode") === "all" || c.req.query("all") === "1";
    const inbox = await directorStore.getInbox({
      prime: c.req.query("prime") || null,
      domain: c.req.query("domain") || null,
      includeAllRequests: includeAll,
    });
    return c.json(inbox);
  });

  app.post("/v1/events/ingest", async c => {
    const body = await c.req.json().catch(() => null);
    const events = Array.isArray(body?.events) ? body.events : (body && !Array.isArray(body) && body.idempotency_key ? [body] : null);
    if (!events || events.length === 0) return c.json({ error: "invalid_events", message: "events must be a non-empty array" }, 400);
    if (events.length > MAX_INGEST_BATCH) {
      return c.json({ error: "batch_too_large", message: `max ${MAX_INGEST_BATCH} events per batch` }, 400);
    }
    for (let i = 0; i < events.length; i += 1) {
      const err = validateEvent(events[i], i);
      if (err) return c.json({ error: "invalid_event", message: err }, 400);
    }
    const result = await directorStore.ingestEvents(events);
    return c.json(result, result.ingested > 0 ? 201 : 200);
  });

  app.get("/v1/events", async c => {
    const events = await directorStore.listEvents({
      prime: c.req.query("prime") || null,
      domain: c.req.query("domain") || null,
      includeAcked: c.req.query("include_acked") === "1",
      limit: c.req.query("limit") || 100,
    });
    return c.json({
      trust: "untrusted_external",
      events: events.map(ev => ({ ...ev, trust: "untrusted_external" })),
    });
  });

  app.post("/v1/events/ack", async c => {
    const body = await c.req.json().catch(() => null);
    const ids = Array.isArray(body?.eventIds) ? body.eventIds : (Array.isArray(body?.event_ids) ? body.event_ids : null);
    if (!ids || ids.length === 0 || !ids.every(nonEmptyString)) {
      return c.json({ error: "invalid_event_ids", message: "eventIds must be a non-empty string array" }, 400);
    }
    const ackedBy = nonEmptyString(body?.ackedBy) ? body.ackedBy.trim() : (nonEmptyString(body?.acked_by) ? body.acked_by.trim() : "human");
    const result = await directorStore.ackEvents({ eventIds: ids, ackedBy });
    return c.json({ ok: true, ...result });
  });

  app.post("/v1/decisions/requests", async c => {
    const body = await c.req.json().catch(() => null);
    if (!body || typeof body !== "object" || Array.isArray(body)) {
      return c.json({ error: "invalid_body" }, 400);
    }
    if (!nonEmptyString(body.prime) || !nonEmptyString(body.domain) || !nonEmptyString(body.title) || !nonEmptyString(body.summary)) {
      return c.json({ error: "missing_fields", message: "prime, domain, title, and summary are required" }, 400);
    }
    if (!VALID_ORIGINS.has(body.origin)) {
      return c.json({ error: "invalid_origin", message: `origin must be one of ${[...VALID_ORIGINS].join(", ")}` }, 400);
    }
    if (!VALID_BANDS.has(body.band)) {
      return c.json({ error: "invalid_band", message: `band must be one of ${[...VALID_BANDS].join(", ")}` }, 400);
    }
    const out = await directorStore.createDecisionRequest(body);
    return c.json(out, out.created ? 201 : 200);
  });

  app.get("/v1/decisions/requests", async c => {
    const rawAudit = c.req.query("audit_sampled");
    const auditSampled = rawAudit === "true" || rawAudit === "1" ? true : rawAudit === "false" || rawAudit === "0" ? false : null;
    const requests = await directorStore.listDecisionRequests({
      prime: c.req.query("prime") || null,
      domain: c.req.query("domain") || null,
      status: c.req.query("status") || null,
      origin: c.req.query("origin") || null,
      auditSampled,
      limit: c.req.query("limit") || 50,
    });
    return c.json({ requests });
  });

  app.get("/v1/decisions/requests/:id", async c => {
    const detail = await directorStore.getDecisionRequest(c.req.param("id"));
    if (!detail) return c.json({ error: "request_not_found" }, 404);
    return c.json(detail);
  });

  app.post("/v1/decisions/requests/:id/resolve", async c => {
    const body = await c.req.json().catch(() => null);
    if (!body || !nonEmptyString(body.choice)) {
      return c.json({ error: "choice_required", message: "choice is required" }, 400);
    }
    const actor = nonEmptyString(body.actor) ? body.actor.trim() : "human";
    const client = nonEmptyString(body.client) ? body.client.trim() : "cli";
    if (!VALID_ACTORS.has(actor)) return c.json({ error: "invalid_actor" }, 400);
    if (!VALID_CLIENTS.has(client)) return c.json({ error: "invalid_client" }, 400);

    const out = await directorStore.resolveDecisionRequest(c.req.param("id"), {
      actor,
      decided_by: nonEmptyString(body.decided_by) ? body.decided_by.trim() : `human:${client}`,
      client,
      choice: body.choice.trim(),
      rejected: Array.isArray(body.rejected) ? body.rejected : [],
      rationale: typeof body.rationale === "string" ? body.rationale : "",
      reversal_trigger: typeof body.reversal_trigger === "string" ? body.reversal_trigger : "",
      mem_turn_ids: Array.isArray(body.mem_turn_ids) ? body.mem_turn_ids : [],
      attention_seconds: Number.isInteger(body.attention_seconds) ? body.attention_seconds : null,
      capture_to_canon: Boolean(body.capture_to_canon || body.captureToCanon),
    });

    if (out.status === "not_found") return c.json({ error: "request_not_found" }, 404);
    if (out.status === "conflict") {
      return c.json({
        error: "already_decided",
        message: "request already has an active decision; call /reverse to supersede it",
        existing_decision_id: out.existing.decision_id,
      }, 409);
    }

    if (out.status === "resolved" && out.request?.run_id && decide) {
      const choiceLower = body.choice.trim().toLowerCase();
      if (choiceLower === "approve" || choiceLower === "reject") {
        await decide(out.request.run_id, choiceLower === "approve", {
          by: out.decision.decided_by,
          note: out.decision.rationale || "",
        }).catch(() => {});
      }
    }

    return c.json({ ok: true, idempotent: out.status === "idempotent", request: out.request, decision: out.decision });
  });

  app.post("/v1/decisions/requests/:id/reverse", async c => {
    const body = await c.req.json().catch(() => null);
    if (!body || !nonEmptyString(body.note)) {
      return c.json({ error: "note_required", message: "reversal note is required" }, 400);
    }
    const client = nonEmptyString(body.client) ? body.client.trim() : "cli";
    if (!VALID_CLIENTS.has(client)) return c.json({ error: "invalid_client" }, 400);

    const out = await directorStore.reverseDecisionRequest(c.req.param("id"), {
      note: body.note.trim(),
      reversed_by: nonEmptyString(body.reversed_by) ? body.reversed_by.trim() : `human:${client}`,
      client,
      new_choice: nonEmptyString(body.new_choice) ? body.new_choice.trim() : null,
      rationale: typeof body.rationale === "string" ? body.rationale : "",
      reversal_trigger: typeof body.reversal_trigger === "string" ? body.reversal_trigger : "",
      mem_turn_ids: Array.isArray(body.mem_turn_ids) ? body.mem_turn_ids : [],
      attention_seconds: Number.isInteger(body.attention_seconds) ? body.attention_seconds : null,
    });

    if (out.status === "not_found") return c.json({ error: "request_not_found" }, 404);
    if (out.status === "no_active_decision") return c.json({ error: "no_active_decision" }, 409);
    return c.json({ ok: true, reversed: out.reversed, replacement: out.replacement });
  });

  app.post("/v1/decisions/requests/:id/audit", async c => {
    const body = await c.req.json().catch(() => null);
    if (!body || !VALID_VERDICTS.has(body.verdict)) {
      return c.json({ error: "invalid_verdict", message: `verdict must be one of ${[...VALID_VERDICTS].join(", ")}` }, 400);
    }
    const severity = nonEmptyString(body.severity) ? body.severity.trim() : "low";
    if (!VALID_SEVERITIES.has(severity)) {
      return c.json({ error: "invalid_severity", message: `severity must be one of ${[...VALID_SEVERITIES].join(", ")}` }, 400);
    }
    const out = await directorStore.recordAudit(c.req.param("id"), {
      verdict: body.verdict,
      severity,
      note: typeof body.note === "string" ? body.note : "",
      audited_by: nonEmptyString(body.audited_by) ? body.audited_by.trim() : "human:cli",
    });
    if (out.status === "not_found") return c.json({ error: "request_not_found" }, 404);
    return c.json({ ok: true, audit: out.audit });
  });

  app.get("/v1/evals/scorecard", async c => {
    const scorecard = await directorStore.getScorecard({
      prime: c.req.query("prime") || null,
      days: c.req.query("days") || 14,
    });
    return c.json(scorecard);
  });
}
