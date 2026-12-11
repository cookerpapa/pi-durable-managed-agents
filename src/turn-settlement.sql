CREATE FUNCTION pma_platform.settle_idle_turn(target_session uuid, target_conversation bigint, skip_locked boolean)
RETURNS boolean
LANGUAGE plpgsql
AS $$
DECLARE
    work record;
    mailbox_lock bigint;
BEGIN
    SELECT t.id, t.opening_message_id, s.status INTO work
    FROM pma_platform.turns t
    JOIN pi_durable.submissions s ON s.session_id = t.session_id
        AND s.conversation_id = t.conversation_id
        AND s.request_id = to_json('platform-mail:' || t.opening_message_id::text)::text
    WHERE t.session_id = target_session AND t.conversation_id = target_conversation
      AND t.state = 'running' AND s.status IN ('done', 'unanswered');
    IF NOT FOUND THEN
        RETURN false;
    END IF;

    IF EXISTS (
        SELECT 1 FROM pi_durable.tasks g
        WHERE g.session_id = target_session AND g.conversation_id = target_conversation
          AND g.kind = '"pi.generation"' AND g.status <> 'terminal'
    ) OR NOT EXISTS (
        SELECT 1
        FROM pi_durable.documents d
        JOIN LATERAL (
            SELECT r.kind, r.content FROM pi_durable.document_revisions r
            WHERE r.session_id = d.session_id AND r.document_id = d.id
            ORDER BY r.seq DESC LIMIT 1
        ) live ON true
        WHERE d.session_id = target_session AND d.scope_kind = 'conversation'
          AND d.owner_id = target_conversation AND d.kind = '"pi.live"'
          AND d.retired_at IS NULL AND NOT d.family AND d.key_value = '""'
          AND live.kind = 'base' AND NOT (live.content::jsonb ? 'run')
    ) THEN
        RETURN false;
    END IF;

    mailbox_lock := hashtextextended(target_session::text || ':' || target_conversation::text, 0);
    IF skip_locked THEN
        IF NOT pg_try_advisory_xact_lock(mailbox_lock) THEN
            RETURN false;
        END IF;
    ELSE
        PERFORM pg_advisory_xact_lock(mailbox_lock);
    END IF;

    UPDATE pma_platform.user_or_agent_messages m
    SET state = CASE WHEN EXISTS (
        SELECT 1 FROM pi_durable.submissions s WHERE s.session_id = m.session_id
          AND s.conversation_id = m.conversation_id
          AND s.request_id = to_json('platform-mail:' || m.id::text)::text
    ) THEN 'handed_off' ELSE 'pending' END
    WHERE m.session_id = target_session AND m.conversation_id = target_conversation
      AND (m.state = 'sending' OR m.id = work.opening_message_id);

    UPDATE pma_platform.turns
    SET state = CASE WHEN work.status = 'done' THEN 'completed' ELSE 'unanswered' END,
        finished_at = clock_timestamp()
    WHERE id = work.id;

    PERFORM 1 FROM pma_platform.open_next_turns(ARRAY[target_session], ARRAY[target_conversation]);
    IF FOUND THEN
        PERFORM pg_notify('pma_turn_ready', '');
    END IF;
    RETURN true;
END
$$;

CREATE FUNCTION pma_platform.settle_on_terminal_input()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM pma_platform.settle_idle_turn(NEW.session_id, NEW.conversation_id, false);
    RETURN NULL;
END
$$;

CREATE CONSTRAINT TRIGGER settle_on_terminal_input
AFTER UPDATE OF status ON pi_durable.submissions
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW
WHEN (OLD.status = 'placed' AND NEW.status IN ('done', 'unanswered') AND NEW.record::jsonb ->> 'type' = 'input')
EXECUTE FUNCTION pma_platform.settle_on_terminal_input();
