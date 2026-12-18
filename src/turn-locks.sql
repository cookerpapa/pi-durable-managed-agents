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

CREATE OR REPLACE FUNCTION pma_platform.pause_member() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE running record;
BEGIN
    PERFORM pg_notify('pma_stream_revoked', NEW.tenant_id::text || '/' || NEW.user_id::text);
    PERFORM FROM pma_platform.sessions s JOIN pma_platform.session_fencing f USING(session_id)
        WHERE tenant_id=NEW.tenant_id AND assigned_user_id=NEW.user_id ORDER BY s.session_id FOR UPDATE OF f;
    UPDATE pma_platform.sessions SET auto_wake_paused=true
        WHERE tenant_id=NEW.tenant_id AND assigned_user_id=NEW.user_id;
    FOR running IN SELECT t.id,t.session_id FROM pma_platform.turns t JOIN pma_platform.sessions s USING(session_id)
        WHERE s.tenant_id=NEW.tenant_id AND s.assigned_user_id=NEW.user_id AND t.state IN ('queued','running','sleeping')
    LOOP
        PERFORM pma_platform.request_turn_stop(running.session_id,running.id);
    END LOOP;
    RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION pma_platform.guard_assignment() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND (NEW.tenant_id,NEW.assigned_user_id) IS DISTINCT FROM (OLD.tenant_id,OLD.assigned_user_id) THEN
        RAISE EXCEPTION 'Session assignment cannot be changed by configuration';
    END IF;
    IF NEW.tenant_id IS NOT NULL THEN
        IF NOT pma_platform.available(NEW) THEN RAISE EXCEPTION 'Unavailable workspace' USING ERRCODE='PMA07'; END IF;
        IF TG_OP='UPDATE' AND (NEW.workspace_id,NEW.cwd) IS DISTINCT FROM
            (OLD.workspace_id,OLD.cwd) AND EXISTS (
            SELECT FROM pma_platform.turns WHERE session_id=NEW.session_id AND state IN ('queued','running','sleeping')
        ) THEN RAISE EXCEPTION 'Workspace changes require an idle Session' USING ERRCODE='PMA08'; END IF;
    END IF;
    RETURN NEW;
END $$;

-- All three writers hold the same Session lock. Only mail an idle Conversation can adopt counts.
CREATE OR REPLACE FUNCTION pma_platform.check_parked_turn() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    s uuid := NEW.session_id;
BEGIN
    IF TG_TABLE_NAME='turns' THEN
        IF TG_OP='INSERT' AND NEW.id::text=current_setting('pma.user_mail_turn',true) THEN RETURN NULL; END IF;
        IF TG_OP='UPDATE' AND OLD.state='queued' AND NEW.state='running' THEN RETURN NULL; END IF;
        PERFORM pma_platform.notify_member(s);
        IF NEW.state <> 'sleeping' THEN RETURN NULL; END IF;
    END IF;
    IF NOT EXISTS (SELECT FROM pma_platform.turns WHERE session_id=s AND state='sleeping') THEN RETURN NULL; END IF;
    UPDATE pma_platform.turns SET state='queued',wake_at=NULL
    WHERE session_id=s AND state='sleeping' AND (
        stop_requested OR wake_at<=clock_timestamp()
        OR EXISTS (
            SELECT FROM pma_platform.tool_operations p
            JOIN pi_durable.tasks t ON t.session_id=p.session_id AND t.id=p.task_id
            WHERE p.session_id=s AND p.state='completed' AND t.status='sleeping' AND t.kind='"pi.tool"'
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
