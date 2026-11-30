ALTER TABLE attempts ADD COLUMN profile_revision TEXT REFERENCES config_revisions(id);

ALTER TABLE sandbox_steps ADD COLUMN profile_home TEXT NOT NULL DEFAULT '';
DROP INDEX sandbox_completed_steps;
CREATE UNIQUE INDEX sandbox_completed_steps
    ON sandbox_steps(issue_id,base_image,ordinal,profile_home) WHERE output_image IS NOT NULL;
