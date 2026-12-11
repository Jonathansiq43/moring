CREATE TABLE IF NOT EXISTS tools (
    name text PRIMARY KEY,
    url text NOT NULL,
    input_schema jsonb NOT NULL,
    output_schema jsonb,
    risk text NOT NULL DEFAULT 'read' CHECK (risk IN ('read', 'write', 'destructive')),
    filters jsonb NOT NULL DEFAULT '[]',
    max_concurrency int NOT NULL DEFAULT 5 CHECK (max_concurrency > 0),
    timeout_s double precision,
    max_output_bytes int,
    on_crash text NOT NULL DEFAULT 'retry' CHECK (on_crash IN ('retry', 'fail')),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS agent_permissions (
    agent_id text NOT NULL,
    tool_name text NOT NULL REFERENCES tools(name) ON DELETE CASCADE,
    PRIMARY KEY (agent_id, tool_name)
);

CREATE TABLE IF NOT EXISTS rate_events (
    agent_id text NOT NULL,
    tool_name text NOT NULL,
    at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS rate_events_key_at ON rate_events (agent_id, tool_name, at);

CREATE TABLE IF NOT EXISTS calls (
    id uuid PRIMARY KEY,
    agent_id text NOT NULL,
    tool_name text NOT NULL,
    idempotency_key text NOT NULL,
    request_hash text NOT NULL,
    input jsonb NOT NULL,
    mode text NOT NULL CHECK (mode IN ('sync', 'async')),
    status text NOT NULL CHECK (status IN (
        'pending_approval', 'pending', 'running', 'succeeded', 'failed', 'rejected', 'expired')),
    attempts int NOT NULL DEFAULT 0,
    lease_until timestamptz,
    next_run_at timestamptz,
    response_status int,
    response jsonb,
    webhook_url text,
    approval_expires_at timestamptz,
    decided_by text,
    request_id text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (agent_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS calls_runnable ON calls (status, next_run_at) WHERE status IN ('pending', 'running');
CREATE INDEX IF NOT EXISTS calls_approval ON calls (approval_expires_at) WHERE status = 'pending_approval';

CREATE TABLE IF NOT EXISTS tool_slots (
    tool_name text NOT NULL REFERENCES tools(name) ON DELETE CASCADE,
    slot_no int NOT NULL,
    holder uuid,
    lease_until timestamptz,
    PRIMARY KEY (tool_name, slot_no)
);

CREATE TABLE IF NOT EXISTS circuits (
    tool_name text PRIMARY KEY REFERENCES tools(name) ON DELETE CASCADE,
    state text NOT NULL DEFAULT 'closed' CHECK (state IN ('closed', 'open', 'half_open')),
    failures int NOT NULL DEFAULT 0,
    open_until timestamptz,
    probe_until timestamptz
);

CREATE TABLE IF NOT EXISTS audit_log (
    seq bigint PRIMARY KEY,
    created_at timestamptz NOT NULL,
    agent_id text,
    tool_name text,
    call_id uuid,
    event text NOT NULL,
    payload text NOT NULL,
    prev_hash text NOT NULL,
    hash text NOT NULL
);
CREATE INDEX IF NOT EXISTS audit_agent ON audit_log (agent_id, seq);
CREATE INDEX IF NOT EXISTS audit_tool ON audit_log (tool_name, seq);
CREATE INDEX IF NOT EXISTS audit_created ON audit_log (created_at, seq);

CREATE TABLE IF NOT EXISTS audit_head (
    id int PRIMARY KEY CHECK (id = 1),
    last_seq bigint NOT NULL,
    last_hash text NOT NULL
);
INSERT INTO audit_head (id, last_seq, last_hash)
VALUES (1, 0, repeat('0', 64)) ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS audit_checkpoints (
    seq bigint PRIMARY KEY,
    hash text NOT NULL,
    verified_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS tool_credentials (
    tool_name text NOT NULL REFERENCES tools(name) ON DELETE CASCADE,
    version int NOT NULL,
    ciphertext bytea NOT NULL,
    active boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tool_name, version)
);
CREATE UNIQUE INDEX IF NOT EXISTS tool_credentials_active ON tool_credentials (tool_name) WHERE active;

CREATE TABLE IF NOT EXISTS webhook_deliveries (
    id uuid PRIMARY KEY,
    call_id uuid NOT NULL REFERENCES calls(id) ON DELETE CASCADE,
    url text NOT NULL,
    body text NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'failed')),
    attempts int NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    lease_until timestamptz,
    last_error text
);
CREATE INDEX IF NOT EXISTS webhook_due ON webhook_deliveries (next_attempt_at) WHERE status = 'pending';
