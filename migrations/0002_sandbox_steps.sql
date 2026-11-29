-- A completed step belongs to the run and its base image. An incomplete step
-- belongs to the attempt that holds the workspace claim.
CREATE TABLE sandbox_steps (
    id TEXT PRIMARY KEY,
    issue_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    base_image TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK(ordinal >= 0),
    spec_json TEXT NOT NULL CHECK(json_valid(spec_json)),
    deadline_ms INTEGER,
    docker_id TEXT UNIQUE,
    output_image TEXT,
    failure TEXT,
    cleaned INTEGER NOT NULL DEFAULT 0 CHECK(cleaned IN (0,1)),
    CHECK(output_image IS NULL OR failure IS NULL),
    CHECK(cleaned=0 OR output_image IS NOT NULL OR failure IS NOT NULL),
    UNIQUE(attempt_id,ordinal),
    FOREIGN KEY(issue_id,attempt_id) REFERENCES attempts(issue_id,id)
) STRICT;

CREATE UNIQUE INDEX sandbox_completed_steps
    ON sandbox_steps(issue_id,base_image,ordinal) WHERE output_image IS NOT NULL;
