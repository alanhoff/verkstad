DROP INDEX active_codex_bridge_directory;
ALTER TABLE attempts DROP COLUMN codex_bridge_directory;
ALTER TABLE attempts ADD COLUMN codex_auth_directory TEXT;

CREATE UNIQUE INDEX active_codex_auth_directory ON attempts(codex_auth_directory)
    WHERE codex_auth_directory IS NOT NULL AND ended_at_ms IS NULL;
