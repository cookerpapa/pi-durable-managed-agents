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

DROP TRIGGER IF EXISTS wake_idle_conversation ON pma_platform.user_or_agent_messages;
CREATE TRIGGER wake_idle_conversation AFTER INSERT ON pma_platform.user_or_agent_messages
FOR EACH ROW EXECUTE FUNCTION pma_platform.check_parked_turn();
CREATE TRIGGER wake_on_reply AFTER UPDATE OF result ON pma_platform.tool_operations
FOR EACH ROW WHEN (OLD.result IS NULL AND NEW.result IS NOT NULL)
EXECUTE FUNCTION pma_platform.check_parked_turn();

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
