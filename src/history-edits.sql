CREATE OR REPLACE FUNCTION pma_platform.history_members(root uuid,anchor bigint) RETURNS SETOF uuid LANGUAGE sql STABLE AS $$
    WITH RECURSIVE members(id) AS (
        SELECT root
        UNION ALL
        SELECT a.child_session_id FROM members m
        JOIN pma_platform.agent_links a ON a.parent_session_id=m.id
        JOIN pma_platform.sessions c ON c.session_id=a.child_session_id
        LEFT JOIN pi_durable.tasks t ON t.session_id=m.id AND t.id=a.creation_task_id
        WHERE m.id<>root OR coalesce(anchor,0)=0
           OR (t.record::json#>>'{state,outcome,result,entryId}')::bigint>anchor
    ) SELECT id FROM members
$$;

CREATE OR REPLACE FUNCTION pma_platform.trim_history(s uuid,anchor bigint) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    prefix int8multirange := int8multirange(int8range(1,anchor+1));
    resume bigint := coalesce((SELECT next_id FROM pi_durable.sessions WHERE session_id=s),2);
BEGIN
    DELETE FROM pma_platform.history_links
        WHERE session_id=s AND source_session_id<>s AND NOT (spans && prefix);
    UPDATE pma_platform.history_links
        SET spans=(spans * prefix) + CASE WHEN source_session_id=s
            THEN int8multirange(int8range(resume,NULL)) ELSE '{}'::int8multirange END
        WHERE session_id=s;
    UPDATE pma_platform.turns SET interrupted_submission_id=NULL
        WHERE session_id=s AND interrupted_submission_id IS NOT NULL;
    UPDATE pma_platform.user_or_agent_messages m SET content=NULL
        FROM pi_durable.submissions r
        WHERE m.session_id=s AND r.session_id=s AND r.conversation_id=1 AND m.state='handed_off'
          AND m.content IS NOT NULL AND r.request_id=to_json('platform-mail:'||m.id::text)::text
          AND (r.record::json->>'entry')::bigint>anchor;
END $$;

CREATE OR REPLACE FUNCTION pma_platform.finish_history_edit(op uuid) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    member record;
    changed boolean;
BEGIN
    -- Serialize the last two arrivals even when they belong to different partitions.
    PERFORM FROM pma_platform.history_edits WHERE request_id=op AND root_session_id=session_id
        AND finished_at IS NULL FOR UPDATE;
    IF NOT FOUND OR EXISTS (
        SELECT FROM pma_platform.history_edits e JOIN pma_platform.session_fencing f USING(session_id)
        WHERE e.request_id=op AND (f.epoch_reserved OR f.epoch<>e.epoch+1)
    ) THEN RETURN; END IF;
    -- A scheduled letter to an earlier arrival must either precede the final mailbox check or open its own Turn.
    PERFORM FROM pma_platform.session_fencing f JOIN pma_platform.history_edits e USING(session_id)
        WHERE e.request_id=op ORDER BY f.session_id FOR UPDATE OF f;
    SELECT EXISTS (
        SELECT FROM pma_platform.history_edits e LEFT JOIN pi_durable.sessions p USING(session_id)
        WHERE e.request_id=op AND e.next_seq<>coalesce(p.next_seq,1)
    ) INTO changed;
    IF NOT changed THEN
        UPDATE pma_platform.history_edits e
            SET gc_sources=ARRAY(SELECT h.source_session_id FROM pma_platform.history_links h
                WHERE h.session_id=e.session_id AND (e.keep_through IS NULL OR h.source_session_id=e.session_id
                    OR upper(h.spans)-1>e.keep_through))
            WHERE request_id=op;
        FOR member IN SELECT * FROM pma_platform.history_edits WHERE request_id=op ORDER BY session_id LOOP
            IF member.keep_through IS NULL THEN
                UPDATE pma_platform.session_fencing SET retired_at=clock_timestamp() WHERE session_id=member.session_id;
                DELETE FROM pma_platform.sessions WHERE session_id=member.session_id;
            ELSE
                PERFORM pma_platform.trim_history(member.session_id,member.keep_through);
            END IF;
            PERFORM pg_notify('pma_session_changed',member.session_id::text);
        END LOOP;
    END IF;
    UPDATE pma_platform.history_edits SET finished_at=statement_timestamp(),stale=changed WHERE request_id=op;
    FOR member IN SELECT session_id FROM pma_platform.history_edits WHERE request_id=op LOOP
        IF changed THEN PERFORM pg_notify('pma_session_changed',member.session_id::text); END IF;
        IF pma_platform.open_next_turn(member.session_id) IS NOT NULL THEN PERFORM pg_notify('pma_turn_ready',''); END IF;
    END LOOP;
END $$;

CREATE OR REPLACE FUNCTION pma_platform.observe_history_fence() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE op uuid;
BEGIN
    SELECT request_id INTO op FROM pma_platform.history_edits
        WHERE session_id=NEW.session_id AND finished_at IS NULL AND epoch+1=NEW.epoch;
    IF FOUND THEN PERFORM pma_platform.finish_history_edit(op); END IF;
    RETURN NULL;
END $$;
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid='pma_platform.session_fencing'::regclass
        AND tgname='observe_history_fence') THEN
        CREATE CONSTRAINT TRIGGER observe_history_fence AFTER UPDATE OF epoch ON pma_platform.session_fencing
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
            WHEN (OLD.epoch_reserved AND NOT NEW.epoch_reserved AND NEW.epoch>OLD.epoch)
            EXECUTE FUNCTION pma_platform.observe_history_fence();
    END IF;
END $$;
