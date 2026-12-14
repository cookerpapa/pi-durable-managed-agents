CREATE OR REPLACE FUNCTION pma_platform.open_next_turn(target_session uuid)
RETURNS uuid
LANGUAGE sql
AS $$
    INSERT INTO pma_platform.turns (session_id, id, workspace_snapshot)
    SELECT c.session_id, gen_random_uuid(), pma_platform.workspace_choice(c)
    FROM pma_platform.sessions c
    WHERE c.session_id = target_session AND pma_platform.available(c) AND NOT c.auto_wake_paused AND NOT pma_platform.edit_pending(target_session)
      AND NOT EXISTS (SELECT 1 FROM pi_durable.tasks
                      WHERE session_id = target_session AND status <> 'terminal' AND kind = '"pi.generation"')
      AND EXISTS (SELECT 1 FROM pma_platform.user_or_agent_messages m
                  WHERE m.session_id = target_session AND m.state IN ('pending','sending'))
    ON CONFLICT (session_id) WHERE state IN ('queued','running','sleeping') DO NOTHING
    RETURNING id
$$;

DROP FUNCTION IF EXISTS pma_platform.open_next_turns(uuid[],bigint[]);
