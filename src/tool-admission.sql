DROP FUNCTION IF EXISTS pma_platform.admit_tool(uuid,bigint,uuid,bigint,timestamptz,bytea,bigint,uuid);
DROP FUNCTION IF EXISTS pma_platform.admit_tool(uuid,bigint,uuid,bigint,timestamptz,bytea,bigint,uuid,text,uuid);
CREATE OR REPLACE FUNCTION pma_platform.admit_tool(
    s uuid, t bigint, op uuid, issued bigint, due timestamptz, digest bytea,
    generation bigint, owner uuid
) RETURNS TABLE(decision text,workspace jsonb) LANGUAGE plpgsql AS $$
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
    IF claim.stop_requested OR EXISTS (
        SELECT FROM pma_platform.sessions cfg WHERE cfg.session_id=s AND cfg.tenant_id IS NOT NULL AND
            (NOT pma_platform.available(cfg) OR pma_platform.workspace_choice(cfg) IS DISTINCT FROM claim.workspace_snapshot)
    ) THEN RETURN QUERY SELECT 'stopped', NULL::jsonb; RETURN; END IF;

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
        RETURN QUERY SELECT CASE WHEN prior.task_id=t AND prior.operation_id=op AND prior.content->>'issuedEpoch'=issued::text
            AND (prior.content->>'deadline')::timestamptz IS NOT DISTINCT FROM due AND prior.content->>'kind'='remote' AND prior.content->>'requestHash'=encode(digest,'hex')
            THEN 'duplicate' ELSE 'conflict' END, NULL::jsonb;
        RETURN;
    END IF;
    IF clock_timestamp()>=due THEN RETURN QUERY SELECT 'expired', NULL::jsonb; RETURN; END IF;
    INSERT INTO pma_platform.tool_operations(session_id,task_id,operation_id,state,content)
        VALUES(s,t,op,'waiting',jsonb_build_object('kind','remote','issuedEpoch',issued::text,
            'deadline',due,'requestHash',encode(digest,'hex')));

    RETURN QUERY SELECT 'accepted',claim.workspace_snapshot;
END $$;
