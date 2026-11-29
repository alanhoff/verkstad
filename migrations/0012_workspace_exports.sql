CREATE TABLE workspace_exports (
    issue_id TEXT NOT NULL REFERENCES issues(id),
    operation_id TEXT PRIMARY KEY,
    created_at_ms INTEGER NOT NULL
) STRICT;
