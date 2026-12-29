// Postgres bootstrap (vendored Absurd 0.5.1 + app metadata tables) and run/ask repository.
// Runs cleanly as a non-superuser database owner.
import { createHash, randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const SQL_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "sql");

export const DEFAULT_APPROVAL_OPTIONS = [
  { id: "approve", label: "Approve" },
  { id: "reject", label: "Reject" },
];

export function makeWorkflowAskId(runId, stepId) {
  return `ask_${createHash("sha256").update(`${runId}:${stepId}`).digest("hex").slice(0, 16)}`;
}

export function makeAskId() {
  return `ask_${randomUUID().replace(/-/g, "").slice(0, 16)}`;
}

export function normalizeAskOptions(options) {
  if (!Array.isArray(options) || options.length === 0) return DEFAULT_APPROVAL_OPTIONS;
  const out = [];
  for (const item of options) {
    if (typeof item === "string" && item.trim()) {
      const id = item.trim();
      out.push({ id, label: id });
    } else if (item && typeof item === "object" && typeof item.id === "string" && item.id.trim()) {
      out.push({
        id: item.id.trim(),
        label: typeof item.label === "string" && item.label.trim() ? item.label.trim() : item.id.trim(),
      });
    }
  }
  return out.length > 0 ? out : DEFAULT_APPROVAL_OPTIONS;
}

export async function bootstrapDatabase(pool, { queueName = "primes", log = console.log } = {}) {
  const { rows } = await pool.query("SELECT schema_name FROM information_schema.schemata WHERE schema_name = 'absurd'");
  if (rows.length === 0) {
    log("prime-runner: installing vendored absurd schema (0.5.1)");
    await pool.query(readFileSync(path.join(SQL_DIR, "absurd.sql"), "utf8"));
  }
  await pool.query(readFileSync(path.join(SQL_DIR, "app.sql"), "utf8"));
  await pool.query("SELECT absurd.create_queue($1)", [queueName]);
}

export function createRunStore(pool) {
  return {
    async recordRun({ runId, taskId, prime, workflow, kind = "workflow", dedupeKey = null, input = {} }) {
      await pool.query(
        `INSERT INTO prime_runner_runs (run_id, task_id, prime, workflow, kind, status, dedupe_key, input)
         VALUES ($1, $2, $3, $4, $5, 'queued', $6, $7)
         ON CONFLICT (run_id) DO NOTHING`,
        [runId, taskId, prime, workflow, kind, dedupeKey, JSON.stringify(input || {})],
      );
    },
    async updateRun(runId, { status, steps, result, error, completed = false }) {
      await pool.query(
        `UPDATE prime_runner_runs
            SET status = COALESCE($2, status),
                steps = COALESCE($3::jsonb, steps),
                result = COALESCE($4::jsonb, result),
                error = COALESCE($5, error),
                updated_at = now(),
                completed_at = CASE WHEN $6 THEN now() ELSE completed_at END
          WHERE run_id = $1`,
        [
          runId,
          status ?? null,
          steps !== undefined ? JSON.stringify(steps) : null,
          result !== undefined ? JSON.stringify(result) : null,
          error ?? null,
          completed,
        ],
      );
    },
    async recordApproval({
      runId,
      stepId,
      prime = "",
      eventName,
      prompt,
      subject = "",
      recommendation = "",
      options = null,
    }) {
      const askId = makeWorkflowAskId(runId, stepId);
      const normalizedOptions = normalizeAskOptions(options);
      await pool.query(
        `INSERT INTO prime_runner_approvals
           (ask_id, prime, kind, mode, run_id, step_id, event_name, subject, prompt, recommendation, options, status)
         VALUES ($1, $2, 'workflow_gate', 'live', $3, $4, $5, $6, $7, $8, $9::jsonb, 'pending')
         ON CONFLICT (run_id, step_id) DO NOTHING`,
        [askId, prime || "", runId, stepId, eventName, subject || "", prompt, recommendation || "", JSON.stringify(normalizedOptions)],
      );
      return askId;
    },
    async createAsk({
      prime = "",
      kind = "ask",
      mode = "live",
      subject = "",
      prompt,
      recommendation = "",
      options = null,
      target = {},
      dedupeKey = null,
    }) {
      const normalizedOptions = normalizeAskOptions(options);
      const safeTarget = target && typeof target === "object" && !Array.isArray(target) ? target : {};
      const key = typeof dedupeKey === "string" && dedupeKey.trim() ? dedupeKey.trim() : null;

      if (key) {
        const existing = await pool.query(
          `UPDATE prime_runner_approvals
              SET prime = COALESCE(NULLIF($2, ''), prime),
                  mode = $3,
                  subject = $4,
                  prompt = $5,
                  recommendation = $6,
                  options = $7::jsonb,
                  target = $8::jsonb,
                  updated_at = now()
            WHERE dedupe_key = $1 AND status = 'pending'
            RETURNING *`,
          [key, prime || "", mode, subject || "", prompt, recommendation || "", JSON.stringify(normalizedOptions), JSON.stringify(safeTarget)],
        );
        if (existing.rows[0]) return { ask: existing.rows[0], created: false };
      }

      const askId = makeAskId();
      const { rows } = await pool.query(
        `INSERT INTO prime_runner_approvals
           (ask_id, prime, kind, mode, run_id, step_id, event_name, subject, prompt, recommendation, options, target, dedupe_key, status)
         VALUES ($1, $2, $3, $4, NULL, NULL, '', $5, $6, $7, $8::jsonb, $9::jsonb, $10, 'pending')
         RETURNING *`,
        [askId, prime || "", kind, mode, subject || "", prompt, recommendation || "", JSON.stringify(normalizedOptions), JSON.stringify(safeTarget), key],
      );
      return { ask: rows[0], created: true };
    },
    async getAsk(askId) {
      const { rows } = await pool.query(
        `SELECT * FROM prime_runner_approvals WHERE ask_id = $1`,
        [askId],
      );
      return rows[0] || null;
    },
    async listAsks({
      status = "pending",
      prime = null,
      kind = null,
      mode = null,
      includeShadow = false,
      limit = 50,
    } = {}) {
      const statusParam = status && status !== "all" ? status : null;
      const modeParam = mode || (includeShadow ? null : "live");
      const limitParam = Math.min(Math.max(Number(limit) || 50, 1), 200);
      const { rows } = await pool.query(
        `SELECT * FROM prime_runner_approvals
          WHERE ($1::text IS NULL OR status = $1)
            AND ($2::text IS NULL OR prime = $2)
            AND ($3::text IS NULL OR kind = $3)
            AND ($4::text IS NULL OR mode = $4)
          ORDER BY created_at DESC
          LIMIT $5`,
        [statusParam, prime || null, kind || null, modeParam, limitParam],
      );
      return rows;
    },
    async resolveApproval(runId, stepId, { status, choice = null, decidedBy = null, note = "" }) {
      const resolvedChoice = choice ?? (status === "approved" ? "approve" : status === "rejected" ? "reject" : null);
      const { rows } = await pool.query(
        `UPDATE prime_runner_approvals
            SET status = $3,
                choice = COALESCE($4, choice),
                decided_by = $5,
                note = $6,
                decided_at = now(),
                updated_at = now()
          WHERE run_id = $1 AND step_id = $2 AND status = 'pending'
          RETURNING *`,
        [runId, stepId, status, resolvedChoice, decidedBy, note],
      );
      return rows[0] || null;
    },
    async resolveAsk(askId, { status, choice = null, decidedBy = null, note = "" }) {
      const { rows } = await pool.query(
        `UPDATE prime_runner_approvals
            SET status = $2,
                choice = COALESCE($3, choice),
                decided_by = $4,
                note = $5,
                decided_at = now(),
                updated_at = now()
          WHERE ask_id = $1 AND status = 'pending'
          RETURNING *`,
        [askId, status, choice, decidedBy, note],
      );
      return rows[0] || null;
    },
    async dismissAsk(askId, { decidedBy = null, note = "" } = {}) {
      const { rows } = await pool.query(
        `UPDATE prime_runner_approvals
            SET status = 'dismissed',
                choice = 'dismiss',
                decided_by = $2,
                note = $3,
                decided_at = now(),
                updated_at = now()
          WHERE ask_id = $1 AND status = 'pending'
          RETURNING *`,
        [askId, decidedBy, note],
      );
      return rows[0] || null;
    },
    async listRuns({ prime = null, status = null, limit = 50 } = {}) {
      const limitParam = Math.min(Math.max(Number(limit) || 50, 1), 200);
      const { rows } = await pool.query(
        `SELECT r.*,
                COALESCE(
                  json_agg(a.* ORDER BY a.created_at) FILTER (WHERE a.ask_id IS NOT NULL),
                  '[]'::json
                ) AS approvals
           FROM prime_runner_runs r
           LEFT JOIN prime_runner_approvals a ON a.run_id = r.run_id
          WHERE ($1::text IS NULL OR r.prime = $1)
            AND ($2::text IS NULL OR r.status = $2)
          GROUP BY r.run_id
          ORDER BY r.created_at DESC
          LIMIT $3`,
        [prime || null, status || null, limitParam],
      );
      return rows;
    },
    async getRun(runId) {
      const { rows } = await pool.query(
        `SELECT r.*,
                COALESCE(
                  json_agg(a.* ORDER BY a.created_at) FILTER (WHERE a.ask_id IS NOT NULL),
                  '[]'::json
                ) AS approvals
           FROM prime_runner_runs r
           LEFT JOIN prime_runner_approvals a ON a.run_id = r.run_id
          WHERE r.run_id = $1
          GROUP BY r.run_id`,
        [runId],
      );
      return rows[0] || null;
    },
    async pendingApproval(runId) {
      const { rows } = await pool.query(
        `SELECT * FROM prime_runner_approvals
          WHERE run_id = $1 AND status = 'pending'
          ORDER BY created_at DESC LIMIT 1`,
        [runId],
      );
      return rows[0] || null;
    },
    async latestApprovalForRun(runId) {
      const { rows } = await pool.query(
        `SELECT * FROM prime_runner_approvals
          WHERE run_id = $1
          ORDER BY created_at DESC LIMIT 1`,
        [runId],
      );
      return rows[0] || null;
    },
    async pendingApprovalForPrime(prime) {
      const { rows } = await pool.query(
        `SELECT a.*
           FROM prime_runner_approvals a
           LEFT JOIN prime_runner_runs r ON r.run_id = a.run_id
          WHERE COALESCE(NULLIF(a.prime, ''), r.prime) = $1
            AND a.mode = 'live'
            AND a.status = 'pending'
          ORDER BY a.created_at DESC LIMIT 1`,
        [prime],
      );
      return rows[0] || null;
    },
    async getConversation(prime) {
      const { rows } = await pool.query(
        `SELECT session_id FROM prime_runner_conversations WHERE prime = $1`,
        [prime],
      );
      return rows[0]?.session_id || null;
    },
    async setConversation(prime, sessionId) {
      await pool.query(
        `INSERT INTO prime_runner_conversations (prime, session_id, updated_at)
         VALUES ($1, $2, now())
         ON CONFLICT (prime) DO UPDATE SET session_id = EXCLUDED.session_id, updated_at = now()`,
        [prime, sessionId],
      );
    },
  };
}
