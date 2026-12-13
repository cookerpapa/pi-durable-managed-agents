ALTER TABLE pma_platform.turns ADD COLUMN continued_from uuid;
CREATE UNIQUE INDEX platform_turns_continuation ON pma_platform.turns (continued_from)
    WHERE continued_from IS NOT NULL;
CREATE INDEX platform_turns_stopped ON pma_platform.turns (session_id, finished_at DESC)
    WHERE stop_requested AND state='completed';

CREATE FUNCTION pma_platform.continuation_offer(s uuid)
RETURNS TABLE(stopped_turn uuid, action text) LANGUAGE sql STABLE AS $$
    SELECT t.id, CASE
        WHEN EXISTS (SELECT FROM pma_platform.user_or_agent_messages
            WHERE session_id=s AND state IN ('pending','sending')) THEN 'mail'
        WHEN (SELECT status='unanswered' AND record::json->>'reason'='aborted'
              FROM pi_durable.submissions
              WHERE session_id=s AND conversation_id=1 AND
                (record::json->>'type'='continue' OR
                 (record::json->>'type'='input' AND record::json->>'entry' IS NOT NULL))
              ORDER BY id DESC LIMIT 1) THEN 'continue'
    END
    FROM pma_platform.turns t
    WHERE t.session_id=s AND t.stop_requested AND t.state='completed'
      AND EXISTS (SELECT FROM pma_platform.conversation_settings
          WHERE session_id=s AND conversation_id=1 AND auto_wake_paused)
      AND NOT EXISTS (SELECT FROM pma_platform.turns
          WHERE session_id=s AND state IN ('queued','running','sleeping'))
    ORDER BY t.finished_at DESC LIMIT 1
$$;

CREATE FUNCTION pma_platform.continue_after_stop(s uuid, target uuid)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    offer record;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=s FOR UPDATE;
    IF EXISTS (SELECT FROM pma_platform.turns WHERE session_id=s AND continued_from=target) THEN
        RETURN 'already_requested';
    END IF;
    SELECT * INTO offer FROM pma_platform.continuation_offer(s);
    IF NOT FOUND OR offer.stopped_turn IS DISTINCT FROM target THEN RETURN 'stale'; END IF;
    IF offer.action IS NULL THEN RETURN 'nothing_to_continue'; END IF;
    UPDATE pma_platform.conversation_settings SET auto_wake_paused=false
        WHERE session_id=s AND conversation_id=1;
    INSERT INTO pma_platform.turns(session_id, id, workspace_snapshot, continued_from)
        SELECT s, gen_random_uuid(), desired_workspace, target
        FROM pma_platform.conversation_settings WHERE session_id=s AND conversation_id=1;
    RETURN 'queued';
END
$$;
