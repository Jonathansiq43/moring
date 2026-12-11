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

-- Hot paths are single statements so locks are held inside Postgres only,
-- never across a round trip to a busy gateway event loop.

-- Length-prefixed field for the audit hash; gateway/audit.py builds the same string.
CREATE OR REPLACE FUNCTION audit_field(v text) RETURNS text LANGUAGE sql IMMUTABLE AS
$$ SELECT CASE WHEN v IS NULL THEN '-1:' ELSE length(v) || ':' || v END $$;

CREATE OR REPLACE FUNCTION audit_append(p_created timestamptz, p_created_text text, p_agent text, p_tool text,
                                        p_call uuid, p_event text, p_payload text) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
    v_seq bigint;
    v_prev text;
    v_hash text;
BEGIN
    -- The head row lock serialises writers: no two records share a predecessor.
    UPDATE audit_head SET last_seq = last_seq + 1 WHERE id = 1 RETURNING last_seq, last_hash INTO v_seq, v_prev;
    v_hash := encode(sha256(convert_to(v_prev || '|' || v_seq || '|' || audit_field(p_created_text) || '|'
        || audit_field(p_agent) || '|' || audit_field(p_tool) || '|' || audit_field(p_call::text) || '|'
        || audit_field(p_event) || '|' || audit_field(p_payload), 'UTF8')), 'hex');
    INSERT INTO audit_log (seq, created_at, agent_id, tool_name, call_id, event, payload, prev_hash, hash)
    VALUES (v_seq, p_created, p_agent, p_tool, p_call, p_event, p_payload, v_prev, v_hash);
    UPDATE audit_head SET last_hash = v_hash WHERE id = 1;
    RETURN v_seq;
END $$;

-- Final state + webhook outbox + audit record, atomically. NULL when the call was not in p_from.
CREATE OR REPLACE FUNCTION finalize_call(p_id uuid, p_status text, p_http int, p_response jsonb, p_from text[],
                                         p_event text, p_created timestamptz, p_created_text text, p_payload text)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    c record;
BEGIN
    UPDATE calls SET status = p_status, response_status = p_http, response = p_response, lease_until = NULL,
                     updated_at = now()
     WHERE id = p_id AND status = ANY(p_from)
    RETURNING agent_id, tool_name, webhook_url INTO c;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    IF c.webhook_url IS NOT NULL THEN
        INSERT INTO webhook_deliveries (id, call_id, url, body)
        VALUES (gen_random_uuid(), p_id, c.webhook_url, jsonb_build_object(
            'call_id', p_id, 'status', p_status, 'http_status', p_http, 'response', p_response)::text);
    END IF;
    RETURN audit_append(p_created, p_created_text, c.agent_id, c.tool_name, p_id, p_event, p_payload);
END $$;

-- Idempotency claim + sliding-window rate limit. Returns 'admitted', 'duplicate' or 'limited'.
CREATE OR REPLACE FUNCTION admit_call(p_id uuid, p_agent text, p_tool text, p_key text, p_hash text, p_input jsonb,
                                      p_mode text, p_status text, p_lease float8, p_webhook text, p_ttl float8,
                                      p_request_id text, p_limit int, p_window float8,
                                      OUT outcome text, OUT retry_after float8)
LANGUAGE plpgsql AS $$
DECLARE
    v_now timestamptz;
    v_n int;
    v_oldest timestamptz;
BEGIN
    retry_after := 0;
    -- Blocks on the unique index while another request holds the same key.
    INSERT INTO calls (id, agent_id, tool_name, idempotency_key, request_hash, input, mode, status, lease_until,
                       webhook_url, approval_expires_at, request_id, next_run_at)
    VALUES (p_id, p_agent, p_tool, p_key, p_hash, p_input, p_mode, p_status,
            now() + make_interval(secs => p_lease), p_webhook, now() + make_interval(secs => p_ttl),
            p_request_id, now())
    ON CONFLICT (agent_id, idempotency_key) DO NOTHING;
    IF NOT FOUND THEN
        outcome := 'duplicate';
        RETURN;
    END IF;
    -- Serialises only this (agent, tool) pair; that is what keeps the count exact.
    PERFORM pg_advisory_xact_lock(hashtextextended(p_agent || '|' || p_tool, 0));
    v_now := clock_timestamp();
    DELETE FROM rate_events
     WHERE agent_id = p_agent AND tool_name = p_tool AND at <= v_now - make_interval(secs => p_window);
    SELECT count(*), min(at) INTO v_n, v_oldest FROM rate_events
     WHERE agent_id = p_agent AND tool_name = p_tool AND at > v_now - make_interval(secs => p_window);
    IF v_n >= p_limit THEN
        -- A refused call must not keep its idempotency key.
        DELETE FROM calls WHERE id = p_id;
        outcome := 'limited';
        retry_after := p_window - extract(epoch FROM v_now - v_oldest);
        RETURN;
    END IF;
    INSERT INTO rate_events (agent_id, tool_name, at) VALUES (p_agent, p_tool, v_now);
    outcome := 'admitted';
END $$;
