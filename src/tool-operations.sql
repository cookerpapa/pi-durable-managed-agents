CREATE TABLE pma_platform.tool_operations (
    session_id uuid NOT NULL,
    task_id bigint NOT NULL,
    operation_id uuid NOT NULL,
    issued_epoch bigint NOT NULL,
    deadline timestamptz,
    request_hash bytea NOT NULL,
    result text,
    PRIMARY KEY (session_id, task_id),
    UNIQUE (session_id, operation_id)
);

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
                SELECT FROM pi_durable.tasks t WHERE t.session_id=s AND t.conversation_id=m.conversation_id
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
DROP TRIGGER IF EXISTS wake_idle_conversation ON pma_platform.user_or_agent_messages;
CREATE TRIGGER wake_idle_conversation AFTER INSERT ON pma_platform.user_or_agent_messages
FOR EACH ROW EXECUTE FUNCTION pma_platform.check_parked_turn();
CREATE TRIGGER wake_on_reply AFTER UPDATE OF result ON pma_platform.tool_operations
FOR EACH ROW WHEN (OLD.result IS NULL AND NEW.result IS NOT NULL)
EXECUTE FUNCTION pma_platform.check_parked_turn();

CREATE FUNCTION pma_platform.admit_tool(
    s uuid, t bigint, op uuid, issued bigint, due timestamptz, digest bytea,
    generation bigint, owner uuid
) RETURNS TABLE(decision text, workspace jsonb) LANGUAGE plpgsql AS $$
DECLARE
    claim pma_platform.turns%ROWTYPE;
    prior pma_platform.tool_operations%ROWTYPE;
    task record;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    PERFORM 1 FROM pma_platform.session_fencing
        WHERE session_id=s AND epoch=generation AND NOT epoch_reserved FOR UPDATE;
    IF NOT FOUND THEN RETURN QUERY SELECT 'fenced', NULL::jsonb; RETURN; END IF;
    SELECT * INTO claim FROM pma_platform.turns
        WHERE session_id=s AND state='running' AND lease_id=owner AND lease_until>clock_timestamp();
    IF NOT FOUND THEN RETURN QUERY SELECT 'fenced', NULL::jsonb; RETURN; END IF;
    IF claim.stop_requested THEN RETURN QUERY SELECT 'stopped', NULL::jsonb; RETURN; END IF;

    -- An acknowledged memo can still be in Kafka. Earlier generations have already projected.
    SELECT kind, status, record::json #> '{memos,pma.operation}' AS memo INTO task
        FROM pi_durable.tasks WHERE session_id=s AND id=t;
    IF task.status='terminal' THEN RETURN QUERY SELECT 'closed', NULL::jsonb; RETURN; END IF;
    IF task.kind<>'"pi.tool"' OR issued>generation OR (issued<>generation AND task.memo IS NULL)
       OR (task.memo IS NOT NULL AND (
           task.memo->>'id' IS DISTINCT FROM op::text OR task.memo->>'epoch' IS DISTINCT FROM issued::text
           OR task.memo->>'commandHash' IS DISTINCT FROM encode(digest,'hex')
           OR (task.memo->>'deadline')::bigint IS DISTINCT FROM (extract(epoch FROM due)*1000)::bigint
       )) THEN
        RETURN QUERY SELECT 'conflict', NULL::jsonb; RETURN;
    END IF;
    SELECT * INTO prior FROM pma_platform.tool_operations
        WHERE session_id=s AND (task_id=t OR operation_id=op);
    IF FOUND THEN
        RETURN QUERY SELECT CASE WHEN prior.task_id=t AND prior.operation_id=op AND prior.issued_epoch=issued
            AND prior.deadline IS NOT DISTINCT FROM due AND prior.request_hash=digest
            THEN 'duplicate' ELSE 'conflict' END, NULL::jsonb;
        RETURN;
    END IF;
    IF clock_timestamp()>=due THEN RETURN QUERY SELECT 'expired', NULL::jsonb; RETURN; END IF;
    INSERT INTO pma_platform.tool_operations(session_id,task_id,operation_id,issued_epoch,deadline,request_hash)
        VALUES(s,t,op,issued,due,digest);
    RETURN QUERY SELECT 'accepted', claim.workspace_snapshot;
END
$$;

CREATE OR REPLACE FUNCTION pma_platform.accept_tool_reply(s uuid,t bigint,op uuid,issued bigint,deadline timestamptz,body text)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    prior pma_platform.tool_operations%ROWTYPE;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=s FOR UPDATE;
    SELECT * INTO prior FROM pma_platform.tool_operations
        WHERE session_id=s AND task_id=t AND operation_id=op;
    IF NOT FOUND THEN
        IF EXISTS (SELECT FROM pi_durable.tasks WHERE session_id=s AND id=t AND status='terminal') THEN
            RETURN 'closed';
        END IF;
        RETURN 'unrecognized';
    END IF;
    IF prior.issued_epoch<>issued OR prior.deadline IS DISTINCT FROM deadline THEN RETURN 'unrecognized'; END IF;
    IF prior.result IS NOT NULL THEN RETURN CASE WHEN prior.result=body THEN 'duplicate' ELSE 'conflict' END; END IF;
    IF clock_timestamp()>=prior.deadline THEN RETURN 'late'; END IF;
    UPDATE pma_platform.tool_operations SET result=body WHERE session_id=s AND task_id=t;
    RETURN 'saved';
END
$$;

CREATE OR REPLACE FUNCTION pma_platform.retire_tool_reply() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=NEW.session_id FOR UPDATE;
    DELETE FROM pma_platform.tool_operations WHERE session_id=NEW.session_id AND task_id=NEW.id;
    RETURN NULL;
END
$$;
DROP TRIGGER IF EXISTS retire_tool_reply ON pi_durable.tasks;
CREATE CONSTRAINT TRIGGER retire_tool_reply AFTER INSERT OR UPDATE OF status ON pi_durable.tasks
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.kind='"pi.tool"' AND NEW.status='terminal')
EXECUTE FUNCTION pma_platform.retire_tool_reply();
