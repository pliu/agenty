-- Serialize concurrent startup of a new installation across replicas.
SELECT pg_advisory_xact_lock(902872684);
CREATE TABLE IF NOT EXISTS sessions (
    id text PRIMARY KEY,
    idempotency_key text,
    provider text NOT NULL,
    model text NOT NULL,
    mode text NOT NULL,
    title text NOT NULL,
    policy text NOT NULL,
    state text NOT NULL,
    desired_state text NOT NULL,
    restart_count integer NOT NULL DEFAULT 0,
    reason text NOT NULL DEFAULT '',
    created_at text NOT NULL,
    claim_uid text NOT NULL DEFAULT '',
    revision bigint NOT NULL DEFAULT 0,
    run_id text NOT NULL,
    cost_nano_usd bigint,
    cost_partial boolean NOT NULL DEFAULT false
);

CREATE TABLE IF NOT EXISTS runs (
    id text PRIMARY KEY,
    session_id text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    status text NOT NULL,
    started_at text NOT NULL,
    finished_at text NOT NULL,
    pod_uid text NOT NULL,
    turn_id bigint NOT NULL,
    request_key text,
    digest text NOT NULL,
    pending text NOT NULL,
    reported_turn bigint NOT NULL DEFAULT 0,
    UNIQUE (session_id, request_key)
);

-- Backfill installations that predate controller sharding.
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS shard_id smallint;
UPDATE sessions SET shard_id = get_byte(sha256(convert_to(id, 'UTF8')), 0) % @shard_count@ WHERE shard_id IS NULL;
ALTER TABLE sessions ALTER COLUMN shard_id SET NOT NULL;
CREATE INDEX IF NOT EXISTS sessions_shard_state ON sessions (shard_id, state);
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS recovery_started text NOT NULL DEFAULT '';
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS last_provider_total bigint;
-- A turn ID is a position in the worker event stream, not a sequence number.
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS last_reported_turn bigint;
UPDATE sessions s SET last_reported_turn=COALESCE(
    (SELECT MAX(reported_turn) FROM runs WHERE session_id=s.id), 0
) WHERE last_reported_turn IS NULL;
ALTER TABLE sessions ALTER COLUMN last_reported_turn SET DEFAULT 0;
ALTER TABLE sessions ALTER COLUMN last_reported_turn SET NOT NULL;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS address text NOT NULL DEFAULT '';

-- No assignment or heartbeat data here. This is a write barrier for old processes.
CREATE TABLE IF NOT EXISTS shard_fences (
    shard_id smallint PRIMARY KEY,
    token text NOT NULL
);
INSERT INTO shard_fences SELECT generate_series(0,@shard_count@-1), '' ON CONFLICT DO NOTHING;

ALTER TABLE sessions ADD COLUMN IF NOT EXISTS initial_title text;
UPDATE sessions SET initial_title=title WHERE initial_title IS NULL;
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS resource_key text NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN IF NOT EXISTS ready_at text NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN IF NOT EXISTS exit_recorded boolean NOT NULL DEFAULT false;

-- No prompts or session metadata. Keep creation identities briefly so the
-- next shard owner can clean up Kubernetes creates which outlive Delete.
CREATE TABLE IF NOT EXISTS resource_cleanup (
    id text PRIMARY KEY, shard_id smallint NOT NULL, resource_key text NOT NULL,
    run_id text NOT NULL, pod_uid text NOT NULL, claim_uid text NOT NULL,
    expires_at timestamptz NOT NULL DEFAULT now()+interval '10 minutes'
);
ALTER TABLE sessions
    ADD COLUMN IF NOT EXISTS reader_id text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS reader_uid text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS reader_address text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS reader_until text NOT NULL DEFAULT '';

-- Unowned sessions have no matching OIDC principal.
ALTER TABLE sessions
    ADD COLUMN IF NOT EXISTS owner_issuer text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS owner_subject text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS startup_failures integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS profile_identity text,
    ADD COLUMN IF NOT EXISTS profile_id text NOT NULL DEFAULT '',
    DROP CONSTRAINT IF EXISTS sessions_idempotency_key_key;
-- Only delegated interactive profiles existed before identity was recorded.
UPDATE sessions SET profile_identity = CASE WHEN profile_id<>'' AND owner_issuer<>'' AND owner_subject<>'' AND mode='interactive' AND policy='ask'
    THEN 'delegated' ELSE '' END WHERE profile_identity IS NULL;
ALTER TABLE sessions ALTER COLUMN profile_identity SET DEFAULT '';
ALTER TABLE sessions ALTER COLUMN profile_identity SET NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS session_owner_key
    ON sessions(owner_issuer, owner_subject, profile_id, idempotency_key);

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

-- Short-lived identity proofs for delayed creates from earlier runs.
ALTER TABLE resource_cleanup ADD COLUMN IF NOT EXISTS finished_workers jsonb NOT NULL DEFAULT '{}';
