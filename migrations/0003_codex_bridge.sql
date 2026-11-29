ALTER TABLE attempts ADD COLUMN codex_bridge_directory TEXT;

-- Keep a reservation until the attempt has finalized or was retired before launch.
CREATE UNIQUE INDEX active_codex_bridge_directory ON attempts(codex_bridge_directory)
    WHERE codex_bridge_directory IS NOT NULL AND ended_at_ms IS NULL;
