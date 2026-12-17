DROP TRIGGER IF EXISTS retire_tool_reply ON pi_durable.tasks;
DROP FUNCTION IF EXISTS pma_platform.retire_tool_reply();
DROP TABLE IF EXISTS pma_platform.tool_operations;

CREATE TABLE pma_platform.tool_operations (
    session_id uuid NOT NULL,
    task_id bigint NOT NULL,
    operation_id uuid NOT NULL,
    state text NOT NULL CHECK (state IN ('pending','waiting','completed')),
    content jsonb NOT NULL CHECK (jsonb_typeof(content)='object'),
    PRIMARY KEY (session_id, task_id),
    UNIQUE (session_id, operation_id),
    CHECK ((state='completed') = (content ? 'result')),
    CHECK (state<>'pending' OR
        (content ? 'tool' AND content->>'tool' IN ('subagent','send_message','schedule')))
);
CREATE INDEX platform_commands_pending ON pma_platform.tool_operations(session_id,task_id) WHERE state='pending';

DROP TRIGGER IF EXISTS wake_idle_conversation ON pma_platform.user_or_agent_messages;
CREATE TRIGGER wake_idle_conversation AFTER INSERT ON pma_platform.user_or_agent_messages
FOR EACH ROW EXECUTE FUNCTION pma_platform.check_parked_turn();
CREATE TRIGGER wake_on_reply AFTER UPDATE OF state ON pma_platform.tool_operations
FOR EACH ROW WHEN (OLD.state<>'completed' AND NEW.state='completed')
EXECUTE FUNCTION pma_platform.check_parked_turn();

CREATE OR REPLACE FUNCTION pma_platform.accept_tool_reply(s uuid,t bigint,op uuid,issued bigint,deadline timestamptz,body text)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    prior pma_platform.tool_operations%ROWTYPE;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=s FOR UPDATE;
    IF EXISTS (SELECT FROM pi_durable.tasks WHERE session_id=s AND id=t AND status='terminal') THEN
        RETURN 'closed';
    END IF;
    SELECT * INTO prior FROM pma_platform.tool_operations
        WHERE session_id=s AND task_id=t AND operation_id=op AND content->>'kind'='remote';
    IF NOT FOUND OR prior.content->>'issuedEpoch' IS DISTINCT FROM issued::text
        OR (prior.content->>'deadline')::timestamptz IS DISTINCT FROM deadline THEN RETURN 'unrecognized'; END IF;
    IF prior.state='completed' THEN
        RETURN CASE WHEN prior.content->>'result'=body THEN 'duplicate' ELSE 'conflict' END;
    END IF;
    IF clock_timestamp()>=deadline THEN RETURN 'late'; END IF;
    UPDATE pma_platform.tool_operations SET state='completed',content=content||jsonb_build_object('result',body)
        WHERE session_id=s AND task_id=t AND state='waiting';
    RETURN 'saved';
END
$$;
