DROP FUNCTION IF EXISTS pma_platform.admit_tool(uuid,bigint,uuid,bigint,timestamptz,bytea,bigint,uuid);
CREATE OR REPLACE FUNCTION pma_platform.admit_tool(
    s uuid, t bigint, op uuid, issued bigint, due timestamptz, digest bytea,
    generation bigint, owner uuid, backend text DEFAULT NULL, storage uuid DEFAULT NULL
) RETURNS TABLE(decision text,workspace jsonb,target uuid,instance text) LANGUAGE plpgsql AS $$
DECLARE
    claim pma_platform.turns%ROWTYPE;
    prior pma_platform.tool_operations%ROWTYPE;
    task record;
    b record;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    PERFORM 1 FROM pma_platform.session_fencing
        WHERE session_id=s AND epoch=generation AND NOT epoch_reserved FOR UPDATE;
    IF NOT FOUND THEN RETURN QUERY SELECT 'fenced', NULL::jsonb,NULL::uuid,NULL::text; RETURN; END IF;
    SELECT * INTO claim FROM pma_platform.turns
        WHERE session_id=s AND state='running' AND lease_id=owner AND lease_until>clock_timestamp();
    IF NOT FOUND THEN RETURN QUERY SELECT 'fenced', NULL::jsonb,NULL::uuid,NULL::text; RETURN; END IF;
    IF claim.stop_requested OR (backend IS NULL AND EXISTS (
        SELECT FROM pma_platform.sessions cfg WHERE cfg.session_id=s AND cfg.tenant_id IS NOT NULL AND
            (NOT pma_platform.available(cfg) OR pma_platform.workspace_choice(cfg) IS DISTINCT FROM claim.workspace_snapshot)
    )) OR (backend IS NOT NULL AND NOT EXISTS (
        SELECT FROM pma_platform.sessions settings
        JOIN pma_platform.tenant_members member ON (member.tenant_id,member.user_id)
          =(settings.tenant_id,settings.assigned_user_id)
        JOIN pma_platform.workspaces w ON (w.tenant_id,w.assigned_user_id,w.workspace_id)
          =(settings.tenant_id,settings.assigned_user_id,settings.workspace_id)
        WHERE settings.session_id=s AND member.disabled_at IS NULL AND w.deleted_at IS NULL
          AND jsonb_build_object('workspaceId',settings.workspace_id,'cwd',settings.cwd)=claim.workspace_snapshot
    )) THEN RETURN QUERY SELECT 'stopped', NULL::jsonb,NULL::uuid,NULL::text; RETURN; END IF;

    -- An acknowledged memo can still be in Kafka. Earlier generations have already projected.
    SELECT kind, status, record::json #> '{memos,pma.operation}' AS memo INTO task
        FROM pi_durable.tasks WHERE session_id=s AND id=t;
    IF task.status='terminal' THEN RETURN QUERY SELECT 'closed', NULL::jsonb,NULL::uuid,NULL::text; RETURN; END IF;
    IF task.kind<>'"pi.tool"' OR issued>generation OR (issued<>generation AND task.memo IS NULL)
       OR (task.memo IS NOT NULL AND (
           task.memo->>'id' IS DISTINCT FROM op::text OR task.memo->>'epoch' IS DISTINCT FROM issued::text
           OR task.memo->>'commandHash' IS DISTINCT FROM encode(digest,'hex')
           OR (task.memo->>'deadline')::bigint IS DISTINCT FROM (extract(epoch FROM due)*1000)::bigint
       )) THEN
        RETURN QUERY SELECT 'conflict', NULL::jsonb,NULL::uuid,NULL::text; RETURN;
    END IF;
    SELECT * INTO prior FROM pma_platform.tool_operations
        WHERE session_id=s AND (task_id=t OR operation_id=op);
    IF FOUND THEN
        RETURN QUERY SELECT CASE WHEN prior.task_id=t AND prior.operation_id=op AND prior.issued_epoch=issued
            AND prior.deadline IS NOT DISTINCT FROM due AND prior.request_hash=digest
            THEN 'duplicate' ELSE 'conflict' END, NULL::jsonb,NULL::uuid,NULL::text;
        RETURN;
    END IF;
    IF clock_timestamp()>=due THEN RETURN QUERY SELECT 'expired', NULL::jsonb,NULL::uuid,NULL::text; RETURN; END IF;
    INSERT INTO pma_platform.tool_operations(session_id,task_id,operation_id,issued_epoch,deadline,request_hash)
        VALUES(s,t,op,issued,due,digest);

    IF backend IS NULL THEN
        RETURN QUERY SELECT 'accepted',claim.workspace_snapshot,NULL::uuid,NULL::text; RETURN;
    END IF;
    SELECT * INTO STRICT b FROM pma_platform.bind_workspace(claim.workspace_snapshot->>'workspaceId',claim.id,backend,storage);
    -- Re-check the time after all potentially blocking resource work, roll back this attempt if expired.
    IF clock_timestamp()>=due THEN
        RAISE EXCEPTION 'Tool timed out during admission' USING ERRCODE='PMA91';
    END IF;
    IF clock_timestamp()>=claim.lease_until THEN
        RAISE EXCEPTION 'Lease expired during admission' USING ERRCODE='PMA92';
    END IF;
    IF b.route='wait' THEN
        RAISE EXCEPTION 'Pending file handoff' USING ERRCODE='PMA90',DETAIL=b.target::text;
    END IF;
    RETURN QUERY SELECT b.route,claim.workspace_snapshot,b.target,b.instance;
END $$;
