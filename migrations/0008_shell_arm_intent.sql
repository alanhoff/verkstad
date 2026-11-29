-- An arm intent is recorded before any ARM frame is sent. A recorded intent is
-- not proof that a shell started or that cleanup completed.
ALTER TABLE shell_sessions ADD COLUMN arm_intent INTEGER NOT NULL DEFAULT 0 CHECK(arm_intent IN (0, 1));
