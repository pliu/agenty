-- Serialize concurrent startup of a new installation across replicas.
SELECT pg_advisory_xact_lock(902872684);
CREATE TABLE IF NOT EXISTS sessions (
    id text PRIMARY KEY,
    shard_id smallint NOT NULL,
    resource_key text NOT NULL,
    owner_issuer text NOT NULL,
    owner_subject text NOT NULL,
    profile_id text NOT NULL,
    profile_identity text NOT NULL,
    idempotency_key text,
    provider text NOT NULL,
    model text NOT NULL,
    mode text NOT NULL,
    title text NOT NULL,
    initial_title text NOT NULL,
    policy text NOT NULL,
    state text NOT NULL,
    desired_state text NOT NULL,
    restart_count integer NOT NULL DEFAULT 0,
    startup_failures integer NOT NULL DEFAULT 0,
    recovery_started text NOT NULL DEFAULT '',
    reason text NOT NULL DEFAULT '',
    created_at text NOT NULL,
    claim_uid text NOT NULL DEFAULT '',
    revision bigint NOT NULL DEFAULT 0,
    run_id text NOT NULL,
    reader_id text NOT NULL DEFAULT '',
    reader_uid text NOT NULL DEFAULT '',
    reader_address text NOT NULL DEFAULT '',
    reader_until text NOT NULL DEFAULT '',
    -- Turn IDs are positions in the worker event stream.
    last_reported_turn bigint NOT NULL DEFAULT 0,
    last_provider_total bigint,
    cost_nano_usd bigint,
    cost_partial boolean NOT NULL DEFAULT false
);

CREATE INDEX IF NOT EXISTS sessions_shard_state ON sessions (shard_id, state);
CREATE UNIQUE INDEX IF NOT EXISTS session_owner_key
    ON sessions(owner_issuer, owner_subject, profile_id, idempotency_key);

CREATE TABLE IF NOT EXISTS runs (
    id text PRIMARY KEY,
    session_id text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    status text NOT NULL,
    started_at text NOT NULL,
    ready_at text NOT NULL,
    finished_at text NOT NULL,
    exit_recorded boolean NOT NULL,
    address text NOT NULL,
    pod_uid text NOT NULL,
    turn_id bigint NOT NULL,
    request_key text,
    digest text NOT NULL,
    pending text NOT NULL,
    reported_turn bigint NOT NULL DEFAULT 0,
    UNIQUE (session_id, request_key)
);

-- No assignment or heartbeat data here. This is a write barrier for old processes.
CREATE TABLE IF NOT EXISTS shard_fences (
    shard_id smallint PRIMARY KEY,
    token text NOT NULL
);
INSERT INTO shard_fences SELECT generate_series(0,@shard_count@-1), '' ON CONFLICT DO NOTHING;

-- No prompts or session metadata. Keep creation identities briefly so the
-- next shard owner can clean up Kubernetes creates which outlive Delete.
CREATE TABLE IF NOT EXISTS resource_cleanup (
    id text PRIMARY KEY, shard_id smallint NOT NULL, resource_key text NOT NULL,
    run_id text NOT NULL, pod_uid text NOT NULL, claim_uid text NOT NULL,
    finished_workers jsonb NOT NULL,
    expires_at timestamptz NOT NULL DEFAULT now()+interval '10 minutes'
);

CREATE TABLE IF NOT EXISTS oidc_flows (
    digest text PRIMARY KEY, verifier text NOT NULL, nonce text NOT NULL,
    expires_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS flow_expiry ON oidc_flows(expires_at);
CREATE TABLE IF NOT EXISTS browser_sessions (
    digest text PRIMARY KEY, issuer text NOT NULL, subject text NOT NULL,
    display_name text NOT NULL, groups text[] NOT NULL,
    expires_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS browser_expiry ON browser_sessions(expires_at);
