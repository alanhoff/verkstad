-- A persisted fence for operator maintenance. A row survives supervisor restart;
-- recovery must resolve its operation before allowing another writer.
CREATE TABLE workspace_reservations (
    issue_id TEXT PRIMARY KEY REFERENCES issues(id),
    operation_id TEXT NOT NULL UNIQUE,
    created_at_ms INTEGER NOT NULL
) STRICT;
