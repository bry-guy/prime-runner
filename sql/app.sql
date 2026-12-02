CREATE TABLE IF NOT EXISTS prime_runner_runs (
  run_id TEXT PRIMARY KEY,
  task_id TEXT NOT NULL,
  prime TEXT NOT NULL,
  workflow TEXT NOT NULL,
  kind TEXT NOT NULL DEFAULT 'workflow',
  status TEXT NOT NULL DEFAULT 'queued',
  dedupe_key TEXT,
  input JSONB NOT NULL DEFAULT '{}'::jsonb,
  steps JSONB NOT NULL DEFAULT '{}'::jsonb,
  result JSONB,
  error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  completed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS prime_runner_runs_prime_created_idx
  ON prime_runner_runs (prime, created_at DESC);

CREATE TABLE IF NOT EXISTS prime_runner_approvals (
  run_id TEXT NOT NULL REFERENCES prime_runner_runs(run_id) ON DELETE CASCADE,
  step_id TEXT NOT NULL,
  event_name TEXT NOT NULL,
  prompt TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  decided_by TEXT,
  note TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  decided_at TIMESTAMPTZ,
  PRIMARY KEY (run_id, step_id)
);

CREATE TABLE IF NOT EXISTS prime_runner_conversations (
  prime TEXT PRIMARY KEY,
  session_id TEXT NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
