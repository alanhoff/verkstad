-- A pause intent is durable before the Engine mutation. Only an acknowledged
-- pause is eligible for automatic thaw; an ambiguous intent stays fenced.
CREATE TABLE copy_pauses (
    operation_id TEXT PRIMARY KEY,
    issue_id TEXT NOT NULL REFERENCES issues(id),
    attempt_id TEXT NOT NULL REFERENCES attempts(id),
    container_id TEXT NOT NULL,
    generation TEXT NOT NULL,
    phase TEXT NOT NULL CHECK(phase IN ('intent','owned')),
    expires_at_ms INTEGER NOT NULL,
    last_recovery_ms INTEGER,
    UNIQUE(issue_id)
) STRICT;
