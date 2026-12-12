CREATE OR REPLACE FUNCTION pma_platform.accept_mail(
    target_session uuid, target_conversation bigint, mail_source text, sender text, client_key text,
    mail_mode text, mail_content text, proposed_id uuid, owner_lease uuid
)
RETURNS TABLE (mail pma_platform.user_or_agent_messages, opened boolean)
LANGUAGE plpgsql VOLATILE
AS $$
DECLARE
    reserved boolean;
    accepted pma_platform.user_or_agent_messages%ROWTYPE;
BEGIN
    PERFORM set_config('synchronous_commit', 'on', true);
    IF owner_lease IS NULL THEN
        INSERT INTO pma_platform.session_fencing (session_id,epoch) VALUES (target_session,0)
        ON CONFLICT (session_id) DO NOTHING;
    END IF;
    SELECT epoch_reserved INTO reserved FROM pma_platform.session_fencing
    WHERE session_id=target_session FOR UPDATE;
    IF NOT FOUND OR (owner_lease IS NOT NULL AND (reserved OR NOT EXISTS (
        SELECT 1 FROM pma_platform.turns WHERE session_id=target_session
          AND lease_id=owner_lease AND lease_until>clock_timestamp()
    ))) THEN
        RAISE EXCEPTION 'Session lease lost' USING ERRCODE = 'PMA01';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(target_session::text || ':' || target_conversation::text, 0));

    SELECT m.* INTO accepted
    FROM pma_platform.user_or_agent_messages m
    WHERE m.session_id = target_session AND m.conversation_id = target_conversation
      AND m.source = mail_source AND m.sender_id = sender AND m.request_key = client_key;
    IF FOUND THEN
        RETURN QUERY SELECT accepted, false;
        RETURN;
    END IF;

    IF owner_lease IS NULL AND target_conversation <> 1 AND NOT EXISTS (
        SELECT 1 FROM pi_durable.conversations WHERE session_id = target_session AND id = target_conversation
    ) THEN
        RAISE EXCEPTION 'The target Pi Conversation does not exist' USING ERRCODE = '23503';
    END IF;

    INSERT INTO pma_platform.user_or_agent_messages
        (id, session_id, conversation_id, source, sender_id, request_key, mode, content)
    VALUES (proposed_id, target_session, target_conversation, mail_source, sender, client_key, mail_mode, mail_content)
    RETURNING * INTO accepted;
    IF NOT EXISTS (SELECT 1 FROM pma_platform.turns WHERE session_id=target_session AND state IN ('queued','running')) THEN
        RETURN QUERY SELECT accepted, pma_platform.open_next_turn(target_session) IS NOT NULL;
    ELSE
        RETURN QUERY SELECT accepted, false;
    END IF;
END
$$;

DROP FUNCTION IF EXISTS pma_platform.accept_mail(uuid,bigint,text,text,text,text,text,uuid,uuid,boolean);
DROP FUNCTION IF EXISTS pma_platform.accept_mail(uuid,bigint,text,text,text,text,text,uuid,bigint,boolean);
