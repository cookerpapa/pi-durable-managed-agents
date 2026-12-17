-- A renewal can also request Stop. Both take the same lock from the outset.
CREATE OR REPLACE FUNCTION pma_platform.request_turn_stop(s uuid, target uuid) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    old pma_platform.turns%ROWTYPE;
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=s FOR NO KEY UPDATE;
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

-- Admission and late reply inserts take FOR UPDATE before checking Task status.
CREATE OR REPLACE FUNCTION pma_platform.retire_tool_reply() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=NEW.session_id FOR KEY SHARE;
    DELETE FROM pma_platform.tool_operations WHERE session_id=NEW.session_id AND task_id=NEW.id;
    RETURN NULL;
END
$$;
