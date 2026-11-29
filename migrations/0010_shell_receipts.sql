-- Per-session secret is stored only in the supervisor's private database.
-- A verified timestamp is independent evidence, never an inferred cleanup.
CREATE TABLE shell_receipt_keys (
    session_id TEXT PRIMARY KEY REFERENCES shell_sessions(id),
    secret BLOB NOT NULL CHECK(length(secret)=32),
    verified_at_ms INTEGER
) STRICT;
ALTER TABLE shell_receipt_keys ADD COLUMN last_attempt_ms INTEGER;
