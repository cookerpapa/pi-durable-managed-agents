CREATE FUNCTION pma_platform.open_next_turns(sessions uuid[], conversations bigint[])
RETURNS TABLE (turn_id uuid, opening_message_id uuid)
LANGUAGE sql
AS $$
    INSERT INTO pma_platform.turns
        (session_id, conversation_id, opening_message_id, id, model_snapshot, workspace_snapshot)
    SELECT c.session_id, c.conversation_id, m.id, gen_random_uuid(), c.desired_model, c.desired_workspace
    FROM unnest(sessions, conversations) AS idle(session_id, conversation_id)
    JOIN pma_platform.conversation_settings c USING (session_id, conversation_id)
    JOIN LATERAL (
        SELECT id FROM pma_platform.user_or_agent_messages
        WHERE session_id = c.session_id AND conversation_id = c.conversation_id AND state = 'pending'
        ORDER BY position LIMIT 1
    ) m ON true
    WHERE NOT EXISTS (
        SELECT 1 FROM pma_platform.turns t WHERE t.session_id = c.session_id
          AND t.conversation_id = c.conversation_id AND t.state IN ('queued', 'running')
    )
    RETURNING turns.id, turns.opening_message_id
$$;

WITH waiting AS (
    SELECT DISTINCT m.session_id, m.conversation_id
    FROM pma_platform.user_or_agent_messages m
    JOIN pma_platform.conversation_settings c USING (session_id, conversation_id)
    WHERE m.state = 'pending'
      AND NOT EXISTS (
          SELECT 1 FROM pi_durable.tasks g WHERE g.session_id = m.session_id
            AND g.conversation_id = m.conversation_id AND g.kind = '"pi.generation"' AND g.status <> 'terminal'
      )
)
SELECT pma_platform.open_next_turns(array_agg(session_id), array_agg(conversation_id))
FROM waiting;
