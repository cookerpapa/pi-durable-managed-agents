-- Existing Sessions configured only through a child keep a platform admission configuration.
INSERT INTO pma_platform.conversation_settings (session_id, conversation_id, desired_model, desired_workspace)
SELECT DISTINCT ON (session_id) session_id, 1, desired_model, desired_workspace
FROM pma_platform.conversation_settings ORDER BY session_id, conversation_id
ON CONFLICT (session_id, conversation_id) DO NOTHING;

-- Keep the oldest running Turn when upgrading a Session that had multiple platform Turns.
WITH active AS (
    SELECT id, row_number() OVER (PARTITION BY session_id ORDER BY (state='running') DESC, created_at, id) AS position
    FROM pma_platform.turns WHERE state IN ('queued','running')
)
UPDATE pma_platform.turns SET state='completed', finished_at=clock_timestamp()
WHERE id IN (SELECT id FROM active WHERE position > 1);

DROP INDEX pma_platform.platform_turns_one_active;
ALTER TABLE pma_platform.turns DROP COLUMN IF EXISTS opening_message_id, DROP COLUMN IF EXISTS conversation_id;
CREATE UNIQUE INDEX platform_turns_one_active ON pma_platform.turns (session_id) WHERE state IN ('queued','running');
CREATE INDEX platform_messages_pending_by_session ON pma_platform.user_or_agent_messages (session_id, position)
    WHERE state IN ('pending','sending');
