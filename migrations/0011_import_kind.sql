ALTER TABLE workspace_imports ADD COLUMN kind TEXT NOT NULL DEFAULT 'file' CHECK(kind IN ('file','tree'));
