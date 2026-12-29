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
  ask_id TEXT PRIMARY KEY DEFAULT ('ask_' || substr(md5(random()::text || clock_timestamp()::text), 1, 16)),
  prime TEXT NOT NULL DEFAULT '',
  kind TEXT NOT NULL DEFAULT 'workflow_gate',
  mode TEXT NOT NULL DEFAULT 'live',
  run_id TEXT REFERENCES prime_runner_runs(run_id) ON DELETE CASCADE,
  step_id TEXT,
  event_name TEXT NOT NULL DEFAULT '',
  subject TEXT NOT NULL DEFAULT '',
  prompt TEXT NOT NULL,
  recommendation TEXT NOT NULL DEFAULT '',
  options JSONB NOT NULL DEFAULT '[{"id":"approve","label":"Approve"},{"id":"reject","label":"Reject"}]'::jsonb,
  target JSONB NOT NULL DEFAULT '{}'::jsonb,
  dedupe_key TEXT,
  status TEXT NOT NULL DEFAULT 'pending',
  choice TEXT,
  decided_by TEXT,
  note TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  decided_at TIMESTAMPTZ
);

-- Idempotent in-place migration for existing prime_runner_approvals tables (pre-unified schema).
ALTER TABLE prime_runner_approvals ADD COLUMN IF NOT EXISTS ask_id TEXT;
ALTER TABLE prime_runner_approvals ADD COLUMN IF NOT EXISTS prime TEXT NOT NULL DEFAULT '';
ALTER TABLE prime_runner_approvals ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT 'workflow_gate';
ALTER TABLE prime_runner_approvals ADD COLUMN IF NOT EXISTS mode TEXT NOT NULL DEFAULT 'live';
ALTER TABLE prime_runner_approvals ADD COLUMN IF NOT EXISTS subject TEXT NOT NULL DEFAULT '';
ALTER TABLE prime_runner_approvals ADD COLUMN IF NOT EXISTS recommendation TEXT NOT NULL DEFAULT '';
ALTER TABLE prime_runner_approvals ADD COLUMN IF NOT EXISTS options JSONB NOT NULL DEFAULT '[{"id":"approve","label":"Approve"},{"id":"reject","label":"Reject"}]'::jsonb;
ALTER TABLE prime_runner_approvals ADD COLUMN IF NOT EXISTS target JSONB NOT NULL DEFAULT '{}'::jsonb;
ALTER TABLE prime_runner_approvals ADD COLUMN IF NOT EXISTS dedupe_key TEXT;
ALTER TABLE prime_runner_approvals ADD COLUMN IF NOT EXISTS choice TEXT;
ALTER TABLE prime_runner_approvals ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT now();

UPDATE prime_runner_approvals
   SET ask_id = 'ask_' || substr(md5(COALESCE(run_id, '') || ':' || COALESCE(step_id, '') || ':' || created_at::text), 1, 16)
 WHERE ask_id IS NULL OR ask_id = '';

UPDATE prime_runner_approvals a
   SET prime = r.prime
  FROM prime_runner_runs r
 WHERE a.run_id = r.run_id
   AND (a.prime IS NULL OR a.prime = '');

ALTER TABLE prime_runner_approvals
  ALTER COLUMN ask_id SET DEFAULT ('ask_' || substr(md5(random()::text || clock_timestamp()::text), 1, 16)),
  ALTER COLUMN ask_id SET NOT NULL,
  ALTER COLUMN event_name SET DEFAULT '';

DO $$
DECLARE
  pk_name TEXT;
  pk_cols TEXT[];
BEGIN
  SELECT c.conname, array_agg(a.attname::text ORDER BY u.ord)
    INTO pk_name, pk_cols
    FROM pg_constraint c
    JOIN unnest(c.conkey) WITH ORDINALITY AS u(attnum, ord) ON true
    JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = u.attnum
   WHERE c.conrelid = 'prime_runner_approvals'::regclass
     AND c.contype = 'p'
   GROUP BY c.conname;

  IF pk_name IS NOT NULL AND pk_cols <> ARRAY['ask_id'] THEN
    EXECUTE format('ALTER TABLE prime_runner_approvals DROP CONSTRAINT %I', pk_name);
    ALTER TABLE prime_runner_approvals ADD PRIMARY KEY (ask_id);
  ELSIF pk_name IS NULL THEN
    ALTER TABLE prime_runner_approvals ADD PRIMARY KEY (ask_id);
  END IF;
END $$;

-- After the key swap: Postgres refuses this while the old (run_id, step_id) primary key exists.
ALTER TABLE prime_runner_approvals
  ALTER COLUMN run_id DROP NOT NULL,
  ALTER COLUMN step_id DROP NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS prime_runner_approvals_run_step_idx
  ON prime_runner_approvals (run_id, step_id);

CREATE UNIQUE INDEX IF NOT EXISTS prime_runner_approvals_pending_dedupe_idx
  ON prime_runner_approvals (dedupe_key)
  WHERE status = 'pending' AND dedupe_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS prime_runner_approvals_status_created_idx
  ON prime_runner_approvals (status, created_at DESC);

CREATE TABLE IF NOT EXISTS prime_runner_conversations (
  prime TEXT PRIMARY KEY,
  session_id TEXT NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
