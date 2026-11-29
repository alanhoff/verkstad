CREATE TABLE workspace_imports (
    operation_id TEXT PRIMARY KEY,
    issue_id TEXT NOT NULL REFERENCES issues(id),
    destination TEXT NOT NULL,
    phase TEXT NOT NULL CHECK(phase IN ('preparing','prepared','committed','aborted')),
    device INTEGER,
    inode INTEGER,
    bytes INTEGER,
    digest TEXT,
    created_at_ms INTEGER NOT NULL
) STRICT;
