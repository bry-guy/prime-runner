import { createHash, randomUUID } from "node:crypto";

export const DEFAULT_AUDIT_SAMPLE_RATE = 0.2;

export function makePrefixedId(prefix) {
  return `${prefix}_${randomUUID().replace(/-/g, "").slice(0, 16)}`;
}

export function shouldSampleAudit(requestId, band, sampleRate = DEFAULT_AUDIT_SAMPLE_RATE) {
  if (band !== "auto_handle" && band !== "act_notify") return false;
  const pct = Math.max(0, Math.min(100, Math.round(Number(sampleRate) * 100)));
  if (pct <= 0) return false;
  if (pct >= 100) return true;
  const digest = createHash("sha256").update(`audit:${requestId}`).digest();
  const bucket = digest.readUInt32BE(0) % 100;
  return bucket < pct;
}

export function buildCanonCandidate({ request, decision, kind = "decision" }) {
  return {
    type: kind,
    decision_id: decision.decision_id,
    request_id: request.request_id,
    prime: request.prime,
    domain: request.domain,
    title: request.title,
    actor: decision.actor,
    decided_by: decision.decided_by,
    client: decision.client,
    choice: decision.choice,
    rejected: decision.rejected || [],
    rationale: decision.rationale || "",
    reversal_trigger: decision.reversal_trigger || "",
    reversal_note: decision.reversal_note || null,
    mem_turn_ids: decision.mem_turn_ids || [],
    recorded_at: new Date().toISOString(),
  };
}

export function eventPriorityRank(eventKind) {
  switch (eventKind) {
    case "pending_question":
    case "waiting_dialog":
      return 3;
    case "reply_unread":
      return 4;
    case "mem_needs_you":
    case "mem_redirect":
    default:
      return 5;
  }
}

export function createDirectorStore(pool) {
  return {
    async ingestEvents(events) {
      let ingested = 0;
      let deduped = 0;
      const eventIds = [];
      for (const ev of events) {
        const eventId = ev.event_id || makePrefixedId("evt");
        const { rows } = await pool.query(
          `INSERT INTO director_events (
             event_id, idempotency_key, source, prime, domain, session_id,
             event_kind, payload_untrusted, occurred_at
           )
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9)
           ON CONFLICT (idempotency_key) DO NOTHING
           RETURNING event_id`,
          [
            eventId,
            ev.idempotency_key,
            ev.source,
            ev.prime,
            ev.domain,
            ev.session_id || null,
            ev.event_kind,
            JSON.stringify(ev.payload_untrusted || {}),
            ev.occurred_at || new Date().toISOString(),
          ],
        );
        if (rows.length > 0) {
          ingested += 1;
          eventIds.push(rows[0].event_id);
        } else {
          deduped += 1;
        }
      }
      return { ingested, deduped, event_ids: eventIds };
    },

    async listEvents({ prime = null, domain = null, includeAcked = false, limit = 100 } = {}) {
      const cappedLimit = Math.min(Math.max(Number(limit) || 100, 1), 200);
      const { rows } = await pool.query(
        `SELECT * FROM director_events
          WHERE ($1::text IS NULL OR prime = $1)
            AND ($2::text IS NULL OR domain = $2)
            AND ($3::boolean OR acked_at IS NULL)
          ORDER BY occurred_at ASC
          LIMIT $4`,
        [prime, domain, Boolean(includeAcked), cappedLimit],
      );
      return rows;
    },

    async ackEvents({ eventIds, ackedBy = "human" }) {
      if (!eventIds.length) return { acked: 0, event_ids: [] };
      const { rows } = await pool.query(
        `UPDATE director_events
            SET acked_at = now(), acked_by = $2
          WHERE event_id = ANY($1::text[]) AND acked_at IS NULL
          RETURNING event_id`,
        [eventIds, ackedBy],
      );
      return { acked: rows.length, event_ids: rows.map(r => r.event_id) };
    },

    async createDecisionRequest(input, { auditSampleRate = DEFAULT_AUDIT_SAMPLE_RATE } = {}) {
      const requestId = input.request_id || makePrefixedId("req");
      const auditSampled = typeof input.audit_sampled === "boolean"
        ? input.audit_sampled
        : shouldSampleAudit(requestId, input.band, auditSampleRate);
      const { rows } = await pool.query(
        `INSERT INTO director_decision_requests (
           request_id, dedupe_key, prime, domain, origin, run_id,
           source_event_ids, session_ref, title, summary, axes, band,
           options, recommendation, proposed_reply, evidence_refs, audit_sampled, status
         )
         VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb, $9, $10, $11::jsonb, $12, $13::jsonb, $14, $15, $16::jsonb, $17, $18)
         ON CONFLICT (dedupe_key) DO NOTHING
         RETURNING *`,
        [
          requestId,
          input.dedupe_key || null,
          input.prime,
          input.domain,
          input.origin,
          input.run_id || null,
          JSON.stringify(input.source_event_ids || []),
          JSON.stringify(input.session_ref || {}),
          input.title,
          input.summary,
          JSON.stringify(input.axes || {}),
          input.band,
          JSON.stringify(input.options || []),
          input.recommendation || "",
          input.proposed_reply || "",
          JSON.stringify(input.evidence_refs || []),
          auditSampled,
          input.status || "open",
        ],
      );
      if (rows.length > 0) return { created: true, request: rows[0] };
      const existing = await pool.query(
        `SELECT * FROM director_decision_requests WHERE dedupe_key = $1`,
        [input.dedupe_key],
      );
      return { created: false, request: existing.rows[0] || null };
    },

    async listDecisionRequests({ prime = null, domain = null, status = null, origin = null, auditSampled = null, limit = 50 } = {}) {
      const cappedLimit = Math.min(Math.max(Number(limit) || 50, 1), 200);
      const { rows } = await pool.query(
        `SELECT r.*,
                d.decision_id AS active_decision_id,
                d.choice AS active_choice,
                d.actor AS active_actor,
                d.decided_at AS active_decided_at,
                a.verdict AS audit_verdict,
                a.severity AS audit_severity
           FROM director_decision_requests r
           LEFT JOIN director_decisions d ON d.request_id = r.request_id AND d.reversed_at IS NULL
           LEFT JOIN director_eval_audits a ON a.request_id = r.request_id
          WHERE ($1::text IS NULL OR r.prime = $1)
            AND ($2::text IS NULL OR r.domain = $2)
            AND ($3::text IS NULL OR r.status = $3)
            AND ($4::text IS NULL OR r.origin = $4)
            AND ($5::boolean IS NULL OR r.audit_sampled = $5)
          ORDER BY r.created_at DESC
          LIMIT $6`,
        [prime, domain, status, origin, typeof auditSampled === "boolean" ? auditSampled : null, cappedLimit],
      );
      return rows;
    },

    async getDecisionRequest(requestId) {
      const { rows } = await pool.query(
        `SELECT * FROM director_decision_requests WHERE request_id = $1`,
        [requestId],
      );
      const request = rows[0] || null;
      if (!request) return null;
      const [decRes, audRes] = await Promise.all([
        pool.query(
          `SELECT * FROM director_decisions WHERE request_id = $1 ORDER BY decided_at DESC`,
          [requestId],
        ),
        pool.query(
          `SELECT * FROM director_eval_audits WHERE request_id = $1`,
          [requestId],
        ),
      ]);
      const decisions = decRes.rows;
      const activeDecision = decisions.find(d => !d.reversed_at) || null;
      return { request, activeDecision, decisions, audit: audRes.rows[0] || null };
    },

    async resolveDecisionRequest(requestId, payload) {
      const client = await pool.connect();
      try {
        await client.query("BEGIN");
        const reqRes = await client.query(
          `SELECT * FROM director_decision_requests WHERE request_id = $1 FOR UPDATE`,
          [requestId],
        );
        const request = reqRes.rows[0];
        if (!request) {
          await client.query("ROLLBACK");
          return { status: "not_found" };
        }
        const activeRes = await client.query(
          `SELECT * FROM director_decisions WHERE request_id = $1 AND reversed_at IS NULL FOR UPDATE`,
          [requestId],
        );
        const existing = activeRes.rows[0];
        if (existing) {
          if (existing.actor === payload.actor && existing.choice === payload.choice) {
            await client.query("COMMIT");
            return { status: "idempotent", request, decision: existing };
          }
          await client.query("ROLLBACK");
          return { status: "conflict", request, existing };
        }

        const decisionId = makePrefixedId("dec");
        const draftDecision = {
          decision_id: decisionId,
          actor: payload.actor,
          decided_by: payload.decided_by,
          client: payload.client,
          choice: payload.choice,
          rejected: payload.rejected || [],
          rationale: payload.rationale || "",
          reversal_trigger: payload.reversal_trigger || "",
          mem_turn_ids: payload.mem_turn_ids || [],
        };
        const canonCandidate = payload.capture_to_canon
          ? buildCanonCandidate({ request, decision: draftDecision, kind: "decision" })
          : null;

        const ins = await client.query(
          `INSERT INTO director_decisions (
             decision_id, request_id, actor, decided_by, client, choice,
             rejected, rationale, reversal_trigger, mem_turn_ids, attention_seconds, canon_candidate
           )
           VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, $10::jsonb, $11, $12::jsonb)
           RETURNING *`,
          [
            decisionId,
            requestId,
            payload.actor,
            payload.decided_by,
            payload.client,
            payload.choice,
            JSON.stringify(payload.rejected || []),
            payload.rationale || "",
            payload.reversal_trigger || "",
            JSON.stringify(payload.mem_turn_ids || []),
            Number.isInteger(payload.attention_seconds) ? payload.attention_seconds : null,
            canonCandidate ? JSON.stringify(canonCandidate) : null,
          ],
        );
        const updatedReq = await client.query(
          `UPDATE director_decision_requests
              SET status = 'resolved', resolved_at = now(), updated_at = now()
            WHERE request_id = $1
            RETURNING *`,
          [requestId],
        );
        const sourceEventIds = Array.isArray(request.source_event_ids) ? request.source_event_ids : [];
        if (sourceEventIds.length > 0) {
          await client.query(
            `UPDATE director_events
                SET acked_at = now(), acked_by = $2
              WHERE event_id = ANY($1::text[]) AND acked_at IS NULL`,
            [sourceEventIds, payload.decided_by],
          );
        }
        await client.query("COMMIT");
        return { status: "resolved", request: updatedReq.rows[0], decision: ins.rows[0] };
      } catch (err) {
        await client.query("ROLLBACK");
        throw err;
      } finally {
        client.release();
      }
    },

    async reverseDecisionRequest(requestId, payload) {
      const client = await pool.connect();
      try {
        await client.query("BEGIN");
        const reqRes = await client.query(
          `SELECT * FROM director_decision_requests WHERE request_id = $1 FOR UPDATE`,
          [requestId],
        );
        const request = reqRes.rows[0];
        if (!request) {
          await client.query("ROLLBACK");
          return { status: "not_found" };
        }
        const activeRes = await client.query(
          `SELECT * FROM director_decisions WHERE request_id = $1 AND reversed_at IS NULL FOR UPDATE`,
          [requestId],
        );
        const prior = activeRes.rows[0];
        if (!prior) {
          await client.query("ROLLBACK");
          return { status: "no_active_decision" };
        }

        const reversedPrior = await client.query(
          `UPDATE director_decisions
              SET reversed_at = now(), reversed_by = $2, reversal_note = $3
            WHERE decision_id = $1
            RETURNING *`,
          [prior.decision_id, payload.reversed_by, payload.note],
        );

        let replacement = null;
        if (payload.new_choice) {
          const newId = makePrefixedId("dec");
          const draft = {
            decision_id: newId,
            actor: "human",
            decided_by: payload.reversed_by,
            client: payload.client || "cli",
            choice: payload.new_choice,
            rejected: [prior.choice],
            rationale: payload.rationale || payload.note,
            reversal_trigger: payload.reversal_trigger || "",
            reversal_note: payload.note,
            mem_turn_ids: payload.mem_turn_ids || prior.mem_turn_ids || [],
          };
          const canonCandidate = buildCanonCandidate({ request, decision: draft, kind: "reversal" });
          const ins = await client.query(
            `INSERT INTO director_decisions (
               decision_id, request_id, supersedes_decision_id, actor, decided_by, client, choice,
               rejected, rationale, reversal_trigger, mem_turn_ids, attention_seconds, canon_candidate
             )
             VALUES ($1, $2, $3, 'human', $4, $5, $6, $7::jsonb, $8, $9, $10::jsonb, $11, $12::jsonb)
             RETURNING *`,
            [
              newId,
              requestId,
              prior.decision_id,
              payload.reversed_by,
              payload.client || "cli",
              payload.new_choice,
              JSON.stringify([prior.choice]),
              payload.rationale || payload.note,
              payload.reversal_trigger || "",
              JSON.stringify(payload.mem_turn_ids || prior.mem_turn_ids || []),
              Number.isInteger(payload.attention_seconds) ? payload.attention_seconds : null,
              JSON.stringify(canonCandidate),
            ],
          );
          replacement = ins.rows[0];
          await client.query(
            `UPDATE director_decision_requests SET status = 'resolved', updated_at = now() WHERE request_id = $1`,
            [requestId],
          );
        } else {
          const canonCandidate = buildCanonCandidate({
            request,
            decision: { ...prior, reversal_note: payload.note },
            kind: "reversal",
          });
          await client.query(
            `UPDATE director_decisions SET canon_candidate = $2::jsonb WHERE decision_id = $1`,
            [prior.decision_id, JSON.stringify(canonCandidate)],
          );
          await client.query(
            `UPDATE director_decision_requests SET status = 'open', resolved_at = NULL, updated_at = now() WHERE request_id = $1`,
            [requestId],
          );
        }
        await client.query("COMMIT");
        return { status: "reversed", reversed: reversedPrior.rows[0], replacement };
      } catch (err) {
        await client.query("ROLLBACK");
        throw err;
      } finally {
        client.release();
      }
    },

    async recordAudit(requestId, payload) {
      const client = await pool.connect();
      try {
        await client.query("BEGIN");
        const reqRes = await client.query(
          `SELECT * FROM director_decision_requests WHERE request_id = $1 FOR UPDATE`,
          [requestId],
        );
        if (!reqRes.rows[0]) {
          await client.query("ROLLBACK");
          return { status: "not_found" };
        }
        const auditId = makePrefixedId("aud");
        const ins = await client.query(
          `INSERT INTO director_eval_audits (audit_id, request_id, verdict, severity, note, audited_by)
           VALUES ($1, $2, $3, $4, $5, $6)
           ON CONFLICT (request_id) DO UPDATE
             SET verdict = EXCLUDED.verdict,
                 severity = EXCLUDED.severity,
                 note = EXCLUDED.note,
                 audited_by = EXCLUDED.audited_by,
                 audited_at = now()
           RETURNING *`,
          [auditId, requestId, payload.verdict, payload.severity, payload.note || "", payload.audited_by],
        );
        await client.query(
          `UPDATE director_decision_requests SET audited_at = now(), updated_at = now() WHERE request_id = $1`,
          [requestId],
        );
        await client.query("COMMIT");
        return { status: "audited", audit: ins.rows[0] };
      } catch (err) {
        await client.query("ROLLBACK");
        throw err;
      } finally {
        client.release();
      }
    },

    async getInbox({ prime = null, domain = null, includeAllRequests = false } = {}) {
      const [approvalsRes, requestsRes, eventsRes] = await Promise.all([
        pool.query(
          `SELECT a.run_id, a.step_id, a.prompt, a.created_at, r.prime, r.workflow
             FROM prime_runner_approvals a
             JOIN prime_runner_runs r ON r.run_id = a.run_id
            WHERE a.status = 'pending'
              AND ($1::text IS NULL OR r.prime = $1)
            ORDER BY a.created_at ASC`,
          [prime],
        ),
        pool.query(
          `SELECT * FROM director_decision_requests r
            WHERE ($1::text IS NULL OR r.prime = $1)
              AND ($2::text IS NULL OR r.domain = $2)
              AND (
                ($3::boolean AND (r.status = 'open' OR (r.audit_sampled = true AND r.audited_at IS NULL)))
                OR (NOT $3::boolean AND ((r.status = 'open' AND r.band = 'escalate') OR (r.audit_sampled = true AND r.audited_at IS NULL)))
              )
            ORDER BY created_at DESC`,
          [prime, domain, Boolean(includeAllRequests)],
        ),
        pool.query(
          `SELECT * FROM director_events
            WHERE acked_at IS NULL
              AND ($1::text IS NULL OR prime = $1)
              AND ($2::text IS NULL OR domain = $2)
            ORDER BY occurred_at DESC
            LIMIT 100`,
          [prime, domain],
        ),
      ]);

      const referencedEventIds = new Set();
      for (const req of requestsRes.rows) {
        if (req.status === "open" && Array.isArray(req.source_event_ids)) {
          for (const eid of req.source_event_ids) referencedEventIds.add(eid);
        }
      }

      const items = [];
      for (const a of approvalsRes.rows) {
        items.push({
          priority: 1,
          kind: "approval_pending",
          id: `${a.run_id}:${a.step_id}`,
          run_id: a.run_id,
          step_id: a.step_id,
          prime: a.prime,
          domain: a.prime,
          title: `${a.prime}/${a.workflow} approval needed`,
          summary: a.prompt,
          created_at: a.created_at,
        });
      }
      for (const r of requestsRes.rows) {
        const isAuditOnly = r.audit_sampled && !r.audited_at && !(r.status === "open" && r.band === "escalate");
        items.push({
          priority: 2,
          kind: isAuditOnly ? "audit_sampled" : "decision_request",
          id: r.request_id,
          request_id: r.request_id,
          prime: r.prime,
          domain: r.domain,
          origin: r.origin,
          band: r.band,
          audit_sampled: r.audit_sampled,
          status: r.status,
          title: r.title,
          summary: r.summary,
          recommendation: r.recommendation,
          session_ref: r.session_ref,
          created_at: r.created_at,
        });
      }
      for (const ev of eventsRes.rows) {
        if (referencedEventIds.has(ev.event_id)) continue;
        items.push({
          priority: eventPriorityRank(ev.event_kind),
          kind: ev.event_kind,
          id: ev.event_id,
          event_id: ev.event_id,
          source: ev.source,
          prime: ev.prime,
          domain: ev.domain,
          session_id: ev.session_id,
          trust: "untrusted_external",
          payload_untrusted: ev.payload_untrusted,
          created_at: ev.occurred_at,
        });
      }

      items.sort((a, b) => {
        if (a.priority !== b.priority) return a.priority - b.priority;
        return new Date(b.created_at).getTime() - new Date(a.created_at).getTime();
      });

      return {
        items,
        counts: {
          approvals: approvalsRes.rows.length,
          decision_requests: requestsRes.rows.length,
          events: items.filter(i => i.priority >= 3).length,
          total: items.length,
        },
      };
    },

    async getScorecard({ prime = null, days = 14 } = {}) {
      const windowDays = Math.min(Math.max(Number(days) || 14, 1), 365);

      const [reqRes, decRes, audRes] = await Promise.all([
        pool.query(
          `SELECT r.origin, r.band, COUNT(*)::int AS total,
                  COUNT(*) FILTER (WHERE r.audit_sampled)::int AS sampled
             FROM director_decision_requests r
            WHERE r.created_at >= now() - ($1::int || ' days')::interval
              AND ($2::text IS NULL OR r.prime = $2)
            GROUP BY r.origin, r.band`,
          [windowDays, prime],
        ),
        pool.query(
          `SELECT r.origin,
                  COUNT(*)::int AS decisions,
                  COUNT(*) FILTER (WHERE d.reversed_at IS NOT NULL)::int AS reversed,
                  COALESCE(SUM(d.attention_seconds), 0)::int AS total_attention_seconds,
                  PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY d.attention_seconds)
                    FILTER (WHERE d.attention_seconds IS NOT NULL) AS median_attention_seconds
             FROM director_decisions d
             JOIN director_decision_requests r ON r.request_id = d.request_id
            WHERE d.decided_at >= now() - ($1::int || ' days')::interval
              AND ($2::text IS NULL OR r.prime = $2)
            GROUP BY r.origin`,
          [windowDays, prime],
        ),
        pool.query(
          `SELECT r.origin, a.verdict, a.severity, COUNT(*)::int AS total
             FROM director_eval_audits a
             JOIN director_decision_requests r ON r.request_id = a.request_id
            WHERE a.audited_at >= now() - ($1::int || ' days')::interval
              AND ($2::text IS NULL OR r.prime = $2)
            GROUP BY r.origin, a.verdict, a.severity`,
          [windowDays, prime],
        ),
      ]);

      return summarizeScorecard({
        prime,
        days: windowDays,
        requestRows: reqRes.rows,
        decisionRows: decRes.rows,
        auditRows: audRes.rows,
      });
    },
  };
}

export function summarizeScorecard({ prime = null, days = 14, requestRows = [], decisionRows = [], auditRows = [] }) {
  const byOrigin = {};
  const ensure = origin => {
    if (!byOrigin[origin]) {
      byOrigin[origin] = {
        origin,
        requests_total: 0,
        escalations: 0,
        auto_handled: 0,
        act_notify: 0,
        audit_sampled: 0,
        decisions_total: 0,
        reversed_decisions: 0,
        reversal_rate: 0,
        total_attention_seconds: 0,
        median_attention_seconds: null,
        audits_total: 0,
        audits_agree: 0,
        unnecessary_escalations: 0,
        silent_errors: 0,
        high_severity_silent_errors: 0,
        high_severity_silent_error_rate: 0,
      };
    }
    return byOrigin[origin];
  };

  for (const row of requestRows) {
    const o = ensure(row.origin);
    const n = Number(row.total) || 0;
    o.requests_total += n;
    o.audit_sampled += Number(row.sampled) || 0;
    if (row.band === "escalate") o.escalations += n;
    else if (row.band === "auto_handle") o.auto_handled += n;
    else if (row.band === "act_notify") o.act_notify += n;
  }

  for (const row of decisionRows) {
    const o = ensure(row.origin);
    o.decisions_total = Number(row.decisions) || 0;
    o.reversed_decisions = Number(row.reversed) || 0;
    o.reversal_rate = o.decisions_total > 0 ? o.reversed_decisions / o.decisions_total : 0;
    o.total_attention_seconds = Number(row.total_attention_seconds) || 0;
    o.median_attention_seconds = row.median_attention_seconds != null ? Number(row.median_attention_seconds) : null;
  }

  for (const row of auditRows) {
    const o = ensure(row.origin);
    const n = Number(row.total) || 0;
    o.audits_total += n;
    if (row.verdict === "agree" || row.verdict === "better_than_me") o.audits_agree += n;
    if (row.verdict === "unnecessary_escalation") o.unnecessary_escalations += n;
    if (row.verdict === "should_have_escalated" || row.verdict === "wrong_answer") {
      o.silent_errors += n;
      if (row.severity === "high") o.high_severity_silent_errors += n;
    }
  }

  for (const o of Object.values(byOrigin)) {
    o.high_severity_silent_error_rate = o.audits_total > 0 ? o.high_severity_silent_errors / o.audits_total : 0;
  }

  return { prime, days, by_origin: byOrigin };
}
