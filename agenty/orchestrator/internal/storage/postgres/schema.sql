-- Serialize concurrent startup of a new installation across replicas.
SELECT pg_advisory_xact_lock(902872684);
CREATE TABLE IF NOT EXISTS sessions (
    id text PRIMARY KEY,
    idempotency_key text UNIQUE,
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
