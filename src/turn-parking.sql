ALTER TABLE pma_platform.conversation_settings ADD COLUMN auto_wake_paused boolean NOT NULL DEFAULT false;
ALTER TABLE pma_platform.turns
    DROP CONSTRAINT turns_state_check,
    ADD CONSTRAINT turns_state_check CHECK (state IN ('queued','running','sleeping','completed')),
    ADD COLUMN wake_at timestamptz,
    ADD COLUMN stop_requested boolean NOT NULL DEFAULT false,
    ADD CHECK (state <> 'sleeping' OR lease_id IS NULL),
    ADD CHECK (state = 'sleeping' OR wake_at IS NULL);

DROP INDEX pma_platform.platform_turns_one_active;
CREATE UNIQUE INDEX platform_turns_one_active ON pma_platform.turns (session_id)
    WHERE state IN ('queued','running','sleeping');
CREATE INDEX platform_turns_due ON pma_platform.turns (wake_at,session_id)
    WHERE state='sleeping' AND wake_at IS NOT NULL;

CREATE TABLE pma_platform.pending_tool_results (
    session_id uuid NOT NULL,
    task_id bigint NOT NULL,
    operation_id uuid NOT NULL,
    result text NOT NULL,
    PRIMARY KEY (session_id,task_id,operation_id)
);

CREATE FUNCTION pma_platform.park_turn(s uuid, generation bigint, owner uuid, due timestamptz)
RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing
      WHERE session_id=s AND epoch=generation AND NOT epoch_reserved FOR UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;
    UPDATE pma_platform.turns SET state='sleeping', lease_id=NULL, lease_until=NULL, wake_at=due
      WHERE session_id=s AND state='running' AND lease_id=owner AND lease_until>clock_timestamp()
        AND EXISTS (SELECT FROM pi_durable.tasks WHERE session_id=s AND status='sleeping');
    RETURN FOUND;
END
$$;

-- All three writers hold the same Session lock. Only mail an idle Conversation can adopt counts.
CREATE FUNCTION pma_platform.check_parked_turn() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    s uuid := NEW.session_id;
BEGIN
    IF NOT EXISTS (SELECT FROM pma_platform.turns WHERE session_id=s AND state='sleeping') THEN RETURN NULL; END IF;
    UPDATE pma_platform.turns SET state='queued',wake_at=NULL
    WHERE session_id=s AND state='sleeping' AND (
        stop_requested OR wake_at<=clock_timestamp()
        OR EXISTS (
            SELECT FROM pma_platform.pending_tool_results p
            JOIN pi_durable.tasks t ON t.session_id=p.session_id AND t.id=p.task_id
            WHERE p.session_id=s AND t.status='sleeping' AND t.kind='"pi.tool"'
              AND t.record::json #>> '{memos,pma.operation,id}'=p.operation_id::text
        )
        OR EXISTS (
            SELECT FROM pma_platform.user_or_agent_messages m
            WHERE m.session_id=s AND m.state IN ('pending','sending')
              AND NOT EXISTS (
                SELECT FROM pi_durable.tasks t WHERE t.session_id=s AND t.conversation_id=m.conversation_id
                    AND t.kind='"pi.generation"' AND t.status<>'terminal'
              )
        )
    );
    IF FOUND AND TG_TABLE_NAME='turns' THEN PERFORM pg_notify('pma_turn_ready',''); END IF;
    RETURN NULL;
END
$$;

-- Run after the deferred receipt triggers for the native writes preceding work_parked.
CREATE CONSTRAINT TRIGGER recheck_park AFTER UPDATE OF state ON pma_platform.turns
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.state='sleeping')
EXECUTE FUNCTION pma_platform.check_parked_turn();
CREATE TRIGGER wake_idle_conversation AFTER INSERT ON pma_platform.user_or_agent_messages
FOR EACH ROW EXECUTE FUNCTION pma_platform.check_parked_turn();
CREATE TRIGGER wake_on_reply AFTER INSERT ON pma_platform.pending_tool_results
FOR EACH ROW EXECUTE FUNCTION pma_platform.check_parked_turn();

CREATE FUNCTION pma_platform.wake_due_turns(batch_size integer) RETURNS integer LANGUAGE plpgsql AS $$
DECLARE
    ids uuid[];
    affected integer;
BEGIN
    SELECT array_agg(session_id) INTO ids FROM (
        SELECT f.session_id FROM pma_platform.turns t JOIN pma_platform.session_fencing f USING (session_id)
        WHERE t.state='sleeping' AND t.wake_at<=statement_timestamp() AND NOT f.epoch_reserved
        ORDER BY t.wake_at,t.session_id FOR UPDATE OF f SKIP LOCKED LIMIT batch_size
    ) due;
    IF ids IS NULL THEN RETURN 0; END IF;
    UPDATE pma_platform.turns SET state='queued',wake_at=NULL
      WHERE session_id=ANY(ids) AND state='sleeping' AND wake_at<=clock_timestamp();
    GET DIAGNOSTICS affected=ROW_COUNT;
    IF affected>0 THEN PERFORM pg_notify('pma_turn_ready',''); END IF;
    RETURN affected;
END
$$;

CREATE FUNCTION pma_platform.accept_tool_reply(s uuid,t bigint,op uuid,issued bigint,deadline timestamptz,body text)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    generation bigint;
    current_op text;
    phase text;
    existing text;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    SELECT epoch INTO generation FROM pma_platform.session_fencing WHERE session_id=s FOR UPDATE;
    IF NOT FOUND OR issued>generation THEN RETURN 'unrecognized'; END IF;
    SELECT status,record::json #>> '{memos,pma.operation,id}' INTO phase,current_op
      FROM pi_durable.tasks WHERE session_id=s AND id=t AND kind='"pi.tool"';
    IF phase='terminal' THEN RETURN 'closed'; END IF;
    IF current_op IS DISTINCT FROM op::text AND (
        current_op IS NOT NULL OR issued<>generation OR NOT EXISTS (
            SELECT FROM pma_platform.turns WHERE session_id=s AND state='running'
        )
    ) THEN RETURN 'unrecognized'; END IF;
    SELECT result INTO existing FROM pma_platform.pending_tool_results
        WHERE session_id=s AND task_id=t AND operation_id=op;
    IF FOUND THEN RETURN CASE WHEN existing=body THEN 'duplicate' ELSE 'conflict' END; END IF;
    IF clock_timestamp()>=deadline THEN RETURN 'late'; END IF;
    INSERT INTO pma_platform.pending_tool_results VALUES(s,t,op,body);
    RETURN 'saved';
END
$$;

CREATE FUNCTION pma_platform.retire_tool_reply() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=NEW.session_id FOR UPDATE;
    DELETE FROM pma_platform.pending_tool_results WHERE session_id=NEW.session_id AND task_id=NEW.id;
    RETURN NULL;
END
$$;
CREATE CONSTRAINT TRIGGER retire_tool_reply AFTER INSERT OR UPDATE OF status ON pi_durable.tasks
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.kind='"pi.tool"' AND NEW.status='terminal')
EXECUTE FUNCTION pma_platform.retire_tool_reply();

CREATE FUNCTION pma_platform.discard_unaccepted_replies() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM pma_platform.pending_tool_results p WHERE p.session_id=NEW.session_id AND NOT EXISTS (
        SELECT FROM pi_durable.tasks t WHERE t.session_id=p.session_id AND t.id=p.task_id
          AND t.kind='"pi.tool"' AND t.status<>'terminal'
          AND t.record::json #>> '{memos,pma.operation,id}'=p.operation_id::text
    );
    RETURN NULL;
END
$$;
CREATE TRIGGER discard_unaccepted_replies AFTER UPDATE OF epoch ON pma_platform.session_fencing
FOR EACH ROW WHEN (NEW.epoch>OLD.epoch)
EXECUTE FUNCTION pma_platform.discard_unaccepted_replies();

CREATE FUNCTION pma_platform.request_turn_stop(s uuid, target uuid) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    old pma_platform.turns%ROWTYPE;
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=s FOR UPDATE;
    SELECT * INTO old FROM pma_platform.turns WHERE id=target AND session_id=s;
    IF NOT FOUND THEN RETURN 'stale'; END IF;
    IF old.stop_requested THEN RETURN 'already_requested'; END IF;
    IF old.state='completed' THEN RETURN 'stale'; END IF;
    UPDATE pma_platform.conversation_settings SET auto_wake_paused=true WHERE session_id=s AND conversation_id=1;
    UPDATE pma_platform.turns SET stop_requested=true,
        state=CASE WHEN state='sleeping' THEN 'queued' ELSE state END, wake_at=NULL WHERE id=target;
    UPDATE pma_platform.user_or_agent_messages SET state='withdrawn'
        WHERE session_id=s AND source='user' AND state='pending';
    PERFORM pg_notify('pma_turn_ready','stop:' || s::text || ':' || target::text);
    RETURN 'requested';
END
$$;
