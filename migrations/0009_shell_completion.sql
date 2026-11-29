-- Completion is populated only after independently verifying the exact exec
-- and original container generation; NULL remains unconfirmed.
ALTER TABLE shell_sessions ADD COLUMN completion_evidence TEXT CHECK(completion_evidence IS NULL OR completion_evidence = 'engine_exit_42');
ALTER TABLE shell_sessions ADD COLUMN completed_at_ms INTEGER;
ALTER TABLE shell_sessions ADD COLUMN last_recovery_attempt_ms INTEGER;
