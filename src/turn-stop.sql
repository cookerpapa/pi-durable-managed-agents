CREATE OR REPLACE FUNCTION pma_platform.request_turn_stop(s uuid, target uuid) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    old pma_platform.turns%ROWTYPE;
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=s FOR UPDATE;
    SELECT * INTO old FROM pma_platform.turns WHERE id=target AND session_id=s;
    IF NOT FOUND THEN RETURN 'stale'; END IF;
    IF old.stop_requested THEN RETURN 'already_requested'; END IF;
    IF old.state='completed' THEN RETURN 'stale'; END IF;
    UPDATE pma_platform.session_settings SET auto_wake_paused=true WHERE session_id=s;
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
    IF NOT EXISTS (SELECT FROM pma_platform.turns WHERE session_id=s AND state='sleeping') THEN RETURN NULL; END IF;
    UPDATE pma_platform.turns SET state='queued',wake_at=NULL
    WHERE session_id=s AND state='sleeping' AND (
        stop_requested OR wake_at<=clock_timestamp()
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
CREATE CONSTRAINT TRIGGER recheck_park AFTER UPDATE OF state ON pma_platform.turns
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.state='sleeping')
EXECUTE FUNCTION pma_platform.check_parked_turn();
