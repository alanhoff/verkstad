CREATE TABLE installation (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    id TEXT NOT NULL UNIQUE
) STRICT;

CREATE TABLE config_revisions (
    id TEXT PRIMARY KEY,
    effective_hash TEXT NOT NULL UNIQUE,
    sanitized_config_json TEXT NOT NULL CHECK(json_valid(sanitized_config_json)),
    created_at_ms INTEGER NOT NULL
) STRICT;

CREATE TABLE config_assets (
    sha256 TEXT PRIMARY KEY CHECK(length(sha256)=64),
    content BLOB NOT NULL
) STRICT;

CREATE TABLE active_config (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    revision TEXT NOT NULL REFERENCES config_revisions(id),
    source_path TEXT NOT NULL,
    installed_at_ms INTEGER NOT NULL
) STRICT;

CREATE TABLE config_reload_history (
    id INTEGER PRIMARY KEY,
    previous_revision TEXT REFERENCES config_revisions(id),
    candidate_revision TEXT,
    installed INTEGER NOT NULL CHECK(installed IN (0,1)),
    detail TEXT NOT NULL,
    recorded_at_ms INTEGER NOT NULL
) STRICT;

-- A decision takes effect only after a clean exit. A next-turn selection stays until admission.
CREATE TABLE issues (
    id TEXT PRIMARY KEY,
    identifier TEXT NOT NULL,
    url TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    owner_agent_id TEXT NOT NULL,
    config_revision TEXT NOT NULL REFERENCES config_revisions(id),
    state TEXT NOT NULL CHECK(state IN ('ready','running','waiting','paused','done','cancelled')),
    priority INTEGER NOT NULL DEFAULT 0 CHECK(priority BETWEEN 0 AND 4),
    ready_at_ms INTEGER,
    wake_at_ms INTEGER,
    wake_reason TEXT,
    block_comment_id TEXT,
    block_question TEXT,
    block_since_ms INTEGER,
    block_needle TEXT,
    wake_reply_json TEXT CHECK(wake_reply_json IS NULL OR json_valid(wake_reply_json)),
    next_step_json TEXT CHECK(next_step_json IS NULL OR json_valid(next_step_json)),
    failures INTEGER NOT NULL DEFAULT 0 CHECK(failures >= 0),
    control_intent TEXT CHECK(control_intent IN ('pause','cancel')),
    remote_snapshot_json TEXT NOT NULL CHECK(json_valid(remote_snapshot_json)),
    workspace_path TEXT NOT NULL UNIQUE,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
) STRICT;

CREATE TABLE events (
    id INTEGER PRIMARY KEY,
    issue_id TEXT NOT NULL REFERENCES issues(id),
    dedupe_key TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL,
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
    observed_at_ms INTEGER NOT NULL,
    UNIQUE(issue_id,id)
) STRICT;

CREATE TABLE sessions (
    id TEXT PRIMARY KEY,
    issue_id TEXT NOT NULL REFERENCES issues(id),
    provider TEXT NOT NULL CHECK(provider IN ('codex','claude')),
    agent_id TEXT NOT NULL,
    instruction_hash TEXT NOT NULL,
    native_id TEXT,
    last_used_at_ms INTEGER NOT NULL,
    reconstruction_reason TEXT,
    resume_enabled INTEGER NOT NULL DEFAULT 1 CHECK(resume_enabled IN (0,1)),
    UNIQUE(issue_id,id)
) STRICT;

-- A turn: one invocation of an agent in an issue's run.
CREATE TABLE attempts (
    id TEXT PRIMARY KEY,
    issue_id TEXT NOT NULL REFERENCES issues(id),
    agent_id TEXT NOT NULL,
    profile_id TEXT NOT NULL,
    prompt TEXT,
    config_revision TEXT NOT NULL REFERENCES config_revisions(id),
    session_id TEXT,
    state TEXT NOT NULL CHECK(state IN ('launch_intent','created','running','stopping',
        'unknown','finalizing','succeeded','failed','cancelled')),
    container_name TEXT NOT NULL UNIQUE,
    docker_id TEXT UNIQUE,
    image_digest TEXT,
    labels_json TEXT CHECK(json_valid(labels_json)),
    exit_metadata_json TEXT CHECK(json_valid(exit_metadata_json)),
    created_at_ms INTEGER NOT NULL,
    ended_at_ms INTEGER,
    UNIQUE(issue_id,id),
    FOREIGN KEY(issue_id,session_id) REFERENCES sessions(issue_id,id)
) STRICT;

CREATE TABLE job_runs (
    attempt_id TEXT PRIMARY KEY REFERENCES attempts(id),
    session_id TEXT NOT NULL REFERENCES sessions(id),
    session_mode TEXT NOT NULL CHECK(session_mode IN ('initial','resumed','reconstructed')),
    reconstruction_reason TEXT,
    native_before TEXT,
    native_after TEXT,
    instruction_hash TEXT NOT NULL,
    image_digest TEXT NOT NULL,
    cli_version TEXT NOT NULL,
    launch_json TEXT NOT NULL CHECK(json_valid(launch_json)),
    deadline_ms INTEGER,
    interrupted_reason TEXT
) STRICT;

CREATE TABLE job_cleanup (
    attempt_id TEXT PRIMARY KEY REFERENCES attempts(id),
    provider TEXT NOT NULL CHECK(provider IN ('codex','claude')),
    cleaned_at_ms INTEGER
) STRICT;

-- An issue holds its slot until its current turn ends.
CREATE TABLE active_issues (
    issue_id TEXT PRIMARY KEY REFERENCES issues(id),
    admitted_at_ms INTEGER NOT NULL
) STRICT;

CREATE TABLE workspace_claims (
    issue_id TEXT PRIMARY KEY REFERENCES active_issues(issue_id),
    attempt_id TEXT NOT NULL UNIQUE,
    acquired_at_ms INTEGER NOT NULL,
    FOREIGN KEY(issue_id,attempt_id) REFERENCES attempts(issue_id,id)
) STRICT;

CREATE TABLE runtime_incidents (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    detail TEXT NOT NULL,
    first_seen_ms INTEGER NOT NULL,
    last_seen_ms INTEGER NOT NULL,
    resolved_ms INTEGER
) STRICT;

CREATE TABLE abandoned_creations (
    attempt_id TEXT PRIMARY KEY REFERENCES attempts(id),
    docker_id TEXT NOT NULL UNIQUE,
    approved_at_ms INTEGER NOT NULL
) STRICT;

CREATE TABLE poll_checkpoints (
    workflow TEXT NOT NULL,
    stream TEXT NOT NULL,
    scope TEXT NOT NULL,
    completed_watermark_ms INTEGER,
    cursor TEXT,
    last_full_reconciliation_ms INTEGER,
    window_end_ms INTEGER,
    scan_json TEXT CHECK(scan_json IS NULL OR json_valid(scan_json)),
    next_poll_at_ms INTEGER NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(stream,scope,workflow)
) STRICT;

CREATE TABLE issue_sources (
    issue_id TEXT PRIMARY KEY REFERENCES issues(id),
    source TEXT NOT NULL,
    source_id TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    closed INTEGER NOT NULL CHECK(closed IN (0,1)),
    digest TEXT NOT NULL,
    observation_json TEXT NOT NULL CHECK(json_valid(observation_json)),
    UNIQUE(source, source_id)
) STRICT;

CREATE TABLE source_findings (
    workflow_id TEXT NOT NULL,
    problem TEXT NOT NULL,
    fixable INTEGER NOT NULL CHECK(fixable IN (0,1)),
    seen_ms INTEGER NOT NULL,
    PRIMARY KEY(workflow_id,problem)
) STRICT;

CREATE TABLE comments (
    issue_id TEXT NOT NULL REFERENCES issues(id),
    id TEXT NOT NULL,
    parent_id TEXT,
    body TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    archived INTEGER NOT NULL CHECK(archived IN (0,1)),
    PRIMARY KEY(issue_id, id)
) STRICT;

CREATE TABLE workspace_cleanups (
    issue_id TEXT NOT NULL REFERENCES issues(id),
    generation INTEGER NOT NULL,
    started_ms INTEGER NOT NULL,
    completed_ms INTEGER,
    last_error TEXT,
    retry_ms INTEGER,
    PRIMARY KEY(issue_id,generation)
) STRICT;

-- One bearer token per live attempt. Deleted when the attempt is finalized.
CREATE TABLE gateway_tokens (
    attempt_id TEXT PRIMARY KEY REFERENCES attempts(id),
    token TEXT NOT NULL UNIQUE
) STRICT;

CREATE UNIQUE INDEX one_live_attempt_per_issue ON attempts(issue_id)
WHERE state IN ('launch_intent','created','running','stopping','unknown','finalizing');
CREATE INDEX issue_event_order ON events(issue_id,id);
CREATE INDEX session_lineage ON sessions(issue_id,agent_id,last_used_at_ms);
CREATE INDEX pending_job_cleanup ON job_cleanup(attempt_id) WHERE cleaned_at_ms IS NULL;
CREATE INDEX comments_by_issue ON comments(issue_id,parent_id,created_at_ms) WHERE archived=0;

CREATE TRIGGER immutable_config_asset BEFORE UPDATE ON config_assets BEGIN
    SELECT RAISE(ABORT,'configuration assets are immutable');
END;
CREATE TRIGGER immutable_events BEFORE UPDATE ON events BEGIN
    SELECT RAISE(ABORT,'record a new event to correct or supersede an existing event');
END;
CREATE TRIGGER retain_events BEFORE DELETE ON events BEGIN
    SELECT RAISE(ABORT,'retain event history');
END;
CREATE TRIGGER immutable_finished_attempts BEFORE UPDATE ON attempts
WHEN OLD.state IN ('succeeded','failed','cancelled') BEGIN
    SELECT RAISE(ABORT,'a finalized attempt cannot be changed');
END;
CREATE TRIGGER retain_finalized_attempts BEFORE DELETE ON attempts
WHEN OLD.state IN ('succeeded','failed','cancelled') BEGIN
    SELECT RAISE(ABORT,'retain finalized attempt history');
END;
