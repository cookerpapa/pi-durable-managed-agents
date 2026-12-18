CREATE OR REPLACE FUNCTION pma_platform.accept_mail(
    target_session uuid, mail_source text, sender text, client_key text,
    mail_mode text, mail_content text, proposed_id uuid
)
RETURNS TABLE (mail pma_platform.user_or_agent_messages, opened boolean)
LANGUAGE plpgsql VOLATILE
AS $$
DECLARE
    accepted pma_platform.user_or_agent_messages%ROWTYPE;
    new_turn uuid;
BEGIN
    PERFORM set_config('synchronous_commit', 'on', true);
    IF mail_source NOT IN ('user','schedule') THEN
        RAISE EXCEPTION 'Agent and system mail require a projected receipt';
    END IF;
    INSERT INTO pma_platform.session_fencing (session_id,epoch) VALUES (target_session,0)
    ON CONFLICT (session_id) DO NOTHING;
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=target_session FOR UPDATE;

    IF EXISTS (SELECT FROM pma_platform.session_fencing WHERE session_id=target_session AND retired_at IS NOT NULL)
       OR EXISTS (SELECT FROM pma_platform.history_edits WHERE session_id=target_session AND finished_at IS NULL
                    AND (mail_source='user' OR keep_through IS NULL)) THEN
        RAISE EXCEPTION 'Session retired or changing history' USING ERRCODE='PMA05';
    END IF;
    IF EXISTS (SELECT FROM pma_platform.sessions s WHERE session_id=target_session AND s.tenant_id IS NOT NULL
        AND (NOT pma_platform.available(s) OR (mail_source='user' AND sender IS DISTINCT FROM s.assigned_user_id::text))) THEN
        RAISE EXCEPTION 'Access denied' USING ERRCODE='PMA07';
    END IF;
    SELECT m.* INTO accepted
    FROM pma_platform.user_or_agent_messages m
    WHERE m.session_id = target_session
      AND m.source = mail_source AND m.sender_id = sender AND m.request_key = client_key;
    IF FOUND THEN
        IF accepted.content IS NULL THEN
            RAISE EXCEPTION 'Input removed from history' USING ERRCODE='PMA06';
        END IF;
        IF accepted.content IS DISTINCT FROM mail_content THEN
            RAISE EXCEPTION 'Request key already used for a different input' USING ERRCODE='PMA04';
        END IF;
        RETURN QUERY SELECT accepted, false;
        RETURN;
    END IF;

    IF mail_source='user' THEN
        IF EXISTS(SELECT FROM pma_platform.turns WHERE session_id=target_session
                  AND state IN ('queued','running','sleeping') AND stop_requested) THEN
            RAISE EXCEPTION 'Stop is still settling' USING ERRCODE='PMA03';
        END IF;
        UPDATE pma_platform.sessions SET auto_wake_paused=false
            WHERE session_id=target_session AND auto_wake_paused;
    END IF;
    INSERT INTO pma_platform.user_or_agent_messages
        (id, session_id, source, sender_id, request_key, mode, content)
    VALUES (proposed_id, target_session, mail_source, sender, client_key, mail_mode, mail_content)
    RETURNING * INTO accepted;
    IF NOT EXISTS (SELECT 1 FROM pma_platform.turns WHERE session_id=target_session AND state IN ('queued','running','sleeping')) THEN
        new_turn := pma_platform.open_next_turn(target_session);
        IF mail_source='user' AND new_turn IS NOT NULL THEN
            -- Only this insertion has a caller that will publish the member hint after commit.
            PERFORM set_config('pma.user_mail_turn', new_turn::text, true);
        END IF;
        RETURN QUERY SELECT accepted, new_turn IS NOT NULL;
    ELSE
        RETURN QUERY SELECT accepted, false;
    END IF;
END
$$;

DROP FUNCTION IF EXISTS pma_platform.accept_mail(uuid,bigint,text,text,text,text,text,uuid,uuid,boolean);
DROP FUNCTION IF EXISTS pma_platform.accept_mail(uuid,bigint,text,text,text,text,text,uuid,bigint,boolean);
DROP FUNCTION IF EXISTS pma_platform.accept_mail(uuid,bigint,text,text,text,text,text,uuid,uuid);
DROP FUNCTION IF EXISTS pma_platform.accept_mail(uuid,bigint,text,text,text,text,text,uuid);
