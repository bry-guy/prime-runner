// Postgres bootstrap (vendored Absurd 0.5.1 + app metadata tables) and run/approval repository.
// Runs cleanly as a non-superuser database owner.
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const SQL_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "sql");

export async function bootstrapDatabase(pool, { queueName = "primes", directorEnabled = false, log = console.log } = {}) {
  const { rows } = await pool.query("SELECT schema_name FROM information_schema.schemata WHERE schema_name = 'absurd'");
  if (rows.length === 0) {
    log("prime-runner: installing vendored absurd schema (0.5.1)");
    await pool.query(readFileSync(path.join(SQL_DIR, "absurd.sql"), "utf8"));
  }
  await pool.query(readFileSync(path.join(SQL_DIR, "app.sql"), "utf8"));
  if (directorEnabled) {
    await pool.query(readFileSync(path.join(SQL_DIR, "director.sql"), "utf8"));
  }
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
    async recordApproval({ runId, stepId, eventName, prompt }) {
      await pool.query(
        `INSERT INTO prime_runner_approvals (run_id, step_id, event_name, prompt, status)
         VALUES ($1, $2, $3, $4, 'pending')
         ON CONFLICT (run_id, step_id) DO NOTHING`,
        [runId, stepId, eventName, prompt],
      );
    },
    async resolveApproval(runId, stepId, { status, decidedBy = null, note = "" }) {
      await pool.query(
        `UPDATE prime_runner_approvals
            SET status = $3, decided_by = $4, note = $5, decided_at = now()
          WHERE run_id = $1 AND step_id = $2`,
        [runId, stepId, status, decidedBy, note],
      );
    },
    async listRuns({ prime = null, status = null, limit = 50 } = {}) {
      const clauses = [];
      const values = [];
      if (prime) { values.push(prime); clauses.push(`r.prime = $${values.length}`); }
      if (status) { values.push(status); clauses.push(`r.status = $${values.length}`); }
      values.push(Math.min(Math.max(Number(limit) || 50, 1), 200));
      const where = clauses.length ? `WHERE ${clauses.join(" AND ")}` : "";
      const { rows } = await pool.query(
        `SELECT r.*,
                COALESCE(
                  json_agg(a.* ORDER BY a.created_at) FILTER (WHERE a.step_id IS NOT NULL),
                  '[]'::json
                ) AS approvals
           FROM prime_runner_runs r
           LEFT JOIN prime_runner_approvals a ON a.run_id = r.run_id
           ${where}
          GROUP BY r.run_id
          ORDER BY r.created_at DESC
          LIMIT $${values.length}`,
        values,
      );
      return rows;
    },
    async getRun(runId) {
      const { rows } = await pool.query(
        `SELECT r.*,
                COALESCE(
                  json_agg(a.* ORDER BY a.created_at) FILTER (WHERE a.step_id IS NOT NULL),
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
    async pendingApprovalForPrime(prime) {
      const { rows } = await pool.query(
        `SELECT a.*
           FROM prime_runner_approvals a
           JOIN prime_runner_runs r ON r.run_id = a.run_id
          WHERE r.prime = $1 AND a.status = 'pending'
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
