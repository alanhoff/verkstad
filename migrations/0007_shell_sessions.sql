-- Intent is durable before the Engine request. A started session remains
-- unconfirmed until independent completion evidence has been reconciled.
CREATE TABLE shell_sessions (
    id TEXT PRIMARY KEY,
    attempt_id TEXT NOT NULL REFERENCES attempts(id),
    container_id TEXT NOT NULL,
    start_generation TEXT NOT NULL,
    exec_id TEXT UNIQUE,
    phase TEXT NOT NULL CHECK(phase IN ('intent','created','started_unarmed')),
    created_at_ms INTEGER NOT NULL
) STRICT;
CREATE INDEX shell_sessions_attempt ON shell_sessions(attempt_id);
