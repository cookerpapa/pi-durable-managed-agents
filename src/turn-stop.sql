CREATE OR REPLACE FUNCTION pma_platform.request_turn_stop(s uuid, target uuid) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    old pma_platform.turns%ROWTYPE;
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=s FOR UPDATE;
    SELECT * INTO old FROM pma_platform.turns WHERE id=target AND session_id=s;
    IF NOT FOUND THEN RETURN 'stale'; END IF;
    IF old.stop_requested THEN RETURN 'already_requested'; END IF;
    IF old.state='completed' THEN RETURN 'stale'; END IF;
    UPDATE pma_platform.sessions SET auto_wake_paused=true WHERE session_id=s;
    UPDATE pma_platform.turns SET stop_requested=true,
        state=CASE WHEN state='sleeping' THEN 'queued' ELSE state END, wake_at=NULL WHERE id=target;
    UPDATE pma_platform.user_or_agent_messages SET state='withdrawn'
        WHERE session_id=s AND source='user' AND state='pending';
    IF old.state='queued' AND NOT EXISTS (
        SELECT FROM pi_durable.tasks WHERE session_id=s AND status<>'terminal'
    ) AND NOT EXISTS (
        SELECT FROM pma_platform.user_or_agent_messages WHERE session_id=s AND state='sending'
    ) THEN
        UPDATE pma_platform.turns SET state='completed',finished_at=clock_timestamp() WHERE id=target;
        RETURN 'requested';
    END IF;
    PERFORM pg_notify('pma_turn_ready','stop:' || s::text || ':' || target::text);
    RETURN 'requested';
END
$$;

-- All three writers hold the same Session lock. Only mail an idle Conversation can adopt counts.
CREATE OR REPLACE FUNCTION pma_platform.check_parked_turn() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    s uuid := NEW.session_id;
BEGIN
    IF TG_TABLE_NAME='turns' THEN
        PERFORM pg_notify('pma_session_changed',s::text);
        IF NEW.state <> 'sleeping' THEN RETURN NULL; END IF;
    END IF;
    IF NOT EXISTS (SELECT FROM pma_platform.turns WHERE session_id=s AND state='sleeping') THEN RETURN NULL; END IF;
    UPDATE pma_platform.turns SET state='queued',wake_at=NULL
    WHERE session_id=s AND state='sleeping' AND (
        stop_requested OR wake_at<=clock_timestamp()
        OR (TG_TABLE_NAME='turns' AND EXISTS (
            SELECT FROM pi_durable.tasks t JOIN pi_durable.sessions h USING(session_id)
            WHERE t.session_id=s AND t.status='sleeping' AND t.kind='"pi.tool"'
              AND t.record::json #>> '{state,signals,0,signal}'='pma.history'
              AND h.next_seq > (t.record::json #>> '{memos,pma.operation,cutSeq}')::bigint
        ))
        OR EXISTS (
            SELECT FROM pma_platform.tool_operations p
            JOIN pi_durable.tasks t ON t.session_id=p.session_id AND t.id=p.task_id
            WHERE p.session_id=s AND p.result IS NOT NULL AND t.status='sleeping' AND t.kind='"pi.tool"'
              AND t.record::json #>> '{memos,pma.operation,id}'=p.operation_id::text
        )
        OR EXISTS (
            SELECT FROM pma_platform.user_or_agent_messages m
            WHERE m.session_id=s AND m.state IN ('pending','sending')
              AND NOT EXISTS (
                SELECT FROM pi_durable.tasks t WHERE t.session_id=s AND t.conversation_id=1
                    AND t.kind='"pi.generation"' AND t.status<>'terminal'
              )
        )
    );
    IF FOUND AND TG_TABLE_NAME='turns' THEN PERFORM pg_notify('pma_turn_ready',''); END IF;
    RETURN NULL;
END
$$;

DROP TRIGGER IF EXISTS recheck_park ON pma_platform.turns;
CREATE CONSTRAINT TRIGGER recheck_park AFTER INSERT OR UPDATE OF state,stop_requested ON pma_platform.turns
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
EXECUTE FUNCTION pma_platform.check_parked_turn();

CREATE OR REPLACE FUNCTION pma_platform.pause_member() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE running record;
BEGIN
    PERFORM pg_notify('pma_stream_revoked', NEW.tenant_id::text || '/' || NEW.user_id::text);
    PERFORM FROM pma_platform.sessions s JOIN pma_platform.session_fencing f USING(session_id)
        WHERE tenant_id=NEW.tenant_id AND assigned_user_id=NEW.user_id ORDER BY s.session_id FOR UPDATE OF f;
    UPDATE pma_platform.sessions SET auto_wake_paused=true
        WHERE tenant_id=NEW.tenant_id AND assigned_user_id=NEW.user_id;
    FOR running IN SELECT t.id,t.session_id FROM pma_platform.turns t JOIN pma_platform.sessions s USING(session_id)
        WHERE s.tenant_id=NEW.tenant_id AND s.assigned_user_id=NEW.user_id AND t.state<>'completed'
    LOOP
        PERFORM pma_platform.request_turn_stop(running.session_id,running.id);
    END LOOP;
    RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER pause_member AFTER UPDATE OF disabled_at ON pma_platform.tenant_members
    FOR EACH ROW WHEN (OLD.disabled_at IS NULL AND NEW.disabled_at IS NOT NULL)
    EXECUTE FUNCTION pma_platform.pause_member();
