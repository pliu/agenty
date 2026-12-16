SELECT pg_advisory_xact_lock(902872685);
CREATE TABLE IF NOT EXISTS turns (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session_id text NOT NULL,
    run_id text NOT NULL,
    request_key text NOT NULL,
    attempt text NOT NULL,
    prompt text NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    status text NOT NULL DEFAULT 'running',
    reply text NOT NULL DEFAULT '',
    failure text NOT NULL DEFAULT '',
    recovered boolean NOT NULL DEFAULT false,
    UNIQUE(session_id, request_key)
);
CREATE INDEX IF NOT EXISTS transcript_order ON turns(session_id, id);
CREATE UNIQUE INDEX IF NOT EXISTS active_turn ON turns(session_id) WHERE status='running';
