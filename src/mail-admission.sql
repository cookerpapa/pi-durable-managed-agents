CREATE OR REPLACE FUNCTION pma_platform.accept_mail(
    target_session uuid, target_conversation bigint, mail_source text, sender text, client_key text,
    mail_mode text, mail_content text, proposed_id uuid, owner_lease uuid, live_busy boolean
)
RETURNS TABLE (
    mail pma_platform.user_or_agent_messages, turn_id uuid, opened boolean,
    created boolean, needs_live_read boolean
)
LANGUAGE plpgsql VOLATILE
AS $$
DECLARE
    held record;
    accepted pma_platform.user_or_agent_messages%ROWTYPE;
    next_turn record;
    existing_turn uuid;
    configured boolean;
    busy boolean;
    live record;
BEGIN
    PERFORM set_config('synchronous_commit', 'on', true);
    IF owner_lease IS NULL THEN
        INSERT INTO pma_platform.session_leases (session_id) VALUES (target_session)
        ON CONFLICT (session_id) DO NOTHING;
    END IF;
    SELECT l.lease_id, l.lease_until INTO held FROM pma_platform.session_leases l
    WHERE l.session_id = target_session FOR UPDATE;
    IF NOT FOUND OR (
        owner_lease IS NOT NULL AND (held.lease_id IS DISTINCT FROM owner_lease
            OR NOT coalesce(held.lease_until > clock_timestamp(), false))
    ) THEN
        RAISE EXCEPTION 'Session lease lost' USING ERRCODE = 'PMA01';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(target_session::text || ':' || target_conversation::text, 0));

    SELECT m.* INTO accepted
    FROM pma_platform.user_or_agent_messages m
    WHERE m.session_id = target_session AND m.conversation_id = target_conversation
      AND m.source = mail_source AND m.sender_id = sender AND m.request_key = client_key;
    IF FOUND THEN
        SELECT t.id INTO existing_turn FROM pma_platform.turns t WHERE t.opening_message_id = accepted.id
        ORDER BY t.created_at, t.id LIMIT 1;
        RETURN QUERY SELECT accepted, existing_turn, false, false, false;
        RETURN;
    END IF;

    SELECT EXISTS (SELECT 1 FROM pma_platform.conversation_settings c
                    WHERE c.session_id = target_session AND c.conversation_id = target_conversation),
        EXISTS (SELECT 1 FROM pma_platform.turns t WHERE t.session_id = target_session
                    AND t.conversation_id = target_conversation AND t.state IN ('queued', 'running'))
    INTO configured, busy;

    IF configured AND NOT busy THEN
        IF live_busy IS NOT NULL THEN
            busy := live_busy;
        ELSE
            SELECT revision.kind, revision.content INTO live
            FROM pi_durable.documents d
            LEFT JOIN LATERAL (
                SELECT r.kind, r.content FROM pi_durable.document_revisions r
                WHERE r.session_id = d.session_id AND r.document_id = d.id
                ORDER BY r.seq DESC LIMIT 1
            ) revision ON true
            WHERE d.session_id = target_session AND d.scope_kind = 'conversation'
              AND d.owner_id = target_conversation AND d.kind = '"pi.live"'
              AND NOT d.family AND d.key_value = '""' AND d.retired_at IS NULL;
            IF FOUND THEN
                IF live.kind IS DISTINCT FROM 'base' THEN
                    RETURN QUERY SELECT NULL::pma_platform.user_or_agent_messages, NULL::uuid, false, false, true;
                    RETURN;
                END IF;
                busy := live.content::jsonb ? 'run';
            END IF;
        END IF;
    END IF;

    INSERT INTO pma_platform.user_or_agent_messages
        (session_id, conversation_id, source, sender_id, request_key, id, mode, content)
    VALUES (target_session, target_conversation, mail_source, sender, client_key, proposed_id, mail_mode, mail_content)
    RETURNING * INTO accepted;
    IF configured AND NOT busy THEN
        SELECT t.* INTO next_turn
        FROM pma_platform.open_next_turns(ARRAY[target_session], ARRAY[target_conversation]) t;
        IF FOUND THEN
            RETURN QUERY SELECT accepted,
                CASE WHEN next_turn.opening_message_id = accepted.id THEN next_turn.turn_id ELSE NULL END,
                true, true, false;
            RETURN;
        END IF;
    END IF;
    RETURN QUERY SELECT accepted, NULL::uuid, false, true, false;
END
$$;

DROP FUNCTION IF EXISTS pma_platform.accept_mail(uuid,bigint,text,text,text,text,text,uuid,bigint,boolean);
