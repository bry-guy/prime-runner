CREATE TABLE IF NOT EXISTS director_events (
  event_id TEXT PRIMARY KEY,
  idempotency_key TEXT NOT NULL UNIQUE,
  source TEXT NOT NULL,
  prime TEXT NOT NULL,
  domain TEXT NOT NULL,
  session_id TEXT,
  event_kind TEXT NOT NULL,
  payload_untrusted JSONB NOT NULL DEFAULT '{}'::jsonb,
  occurred_at TIMESTAMPTZ NOT NULL,
  ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  processed_run_id TEXT REFERENCES prime_runner_runs(run_id) ON DELETE SET NULL,
  acked_at TIMESTAMPTZ,
  acked_by TEXT
);

CREATE INDEX IF NOT EXISTS director_events_unacked_idx
  ON director_events (prime, occurred_at ASC)
  WHERE acked_at IS NULL;

CREATE TABLE IF NOT EXISTS director_decision_requests (
  request_id TEXT PRIMARY KEY,
  dedupe_key TEXT UNIQUE,
  prime TEXT NOT NULL,
  domain TEXT NOT NULL,
  origin TEXT NOT NULL,
  run_id TEXT REFERENCES prime_runner_runs(run_id) ON DELETE SET NULL,
  source_event_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
  session_ref JSONB NOT NULL DEFAULT '{}'::jsonb,
  title TEXT NOT NULL,
  summary TEXT NOT NULL,
  axes JSONB NOT NULL DEFAULT '{}'::jsonb,
  band TEXT NOT NULL,
  options JSONB NOT NULL DEFAULT '[]'::jsonb,
  recommendation TEXT NOT NULL DEFAULT '',
  proposed_reply TEXT NOT NULL DEFAULT '',
  evidence_refs JSONB NOT NULL DEFAULT '[]'::jsonb,
  audit_sampled BOOLEAN NOT NULL DEFAULT false,
  audited_at TIMESTAMPTZ,
  status TEXT NOT NULL DEFAULT 'open',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  resolved_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS director_decision_requests_inbox_idx
  ON director_decision_requests (prime, status, created_at DESC);

CREATE TABLE IF NOT EXISTS director_decisions (
  decision_id TEXT PRIMARY KEY,
  request_id TEXT NOT NULL REFERENCES director_decision_requests(request_id) ON DELETE CASCADE,
  supersedes_decision_id TEXT REFERENCES director_decisions(decision_id) ON DELETE SET NULL,
  actor TEXT NOT NULL,
  decided_by TEXT NOT NULL,
  client TEXT NOT NULL,
  choice TEXT NOT NULL,
  rejected JSONB NOT NULL DEFAULT '[]'::jsonb,
  rationale TEXT NOT NULL DEFAULT '',
  reversal_trigger TEXT NOT NULL DEFAULT '',
  mem_turn_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
  attention_seconds INTEGER,
  decided_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  reversed_at TIMESTAMPTZ,
  reversed_by TEXT,
  reversal_note TEXT,
  canon_candidate JSONB,
  canon_synced_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS director_decisions_active_req_idx
  ON director_decisions (request_id)
  WHERE reversed_at IS NULL;

CREATE TABLE IF NOT EXISTS director_eval_audits (
  audit_id TEXT PRIMARY KEY,
  request_id TEXT NOT NULL UNIQUE REFERENCES director_decision_requests(request_id) ON DELETE CASCADE,
  verdict TEXT NOT NULL,
  severity TEXT NOT NULL DEFAULT 'low',
  note TEXT NOT NULL DEFAULT '',
  audited_by TEXT NOT NULL,
  audited_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS director_delegations (
  delegation_id TEXT PRIMARY KEY,
  parent_prime TEXT NOT NULL,
  child_kind TEXT NOT NULL,
  child_ref TEXT NOT NULL,
  grant_subset JSONB NOT NULL,
  budget_cap_usd NUMERIC(10,4) NOT NULL,
  spent_usd NUMERIC(10,4) NOT NULL DEFAULT 0,
  state TEXT NOT NULL DEFAULT 'active',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at TIMESTAMPTZ NOT NULL
);
