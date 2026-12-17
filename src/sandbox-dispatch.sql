-- Preparation may reserve compute. It receives no command and may be repeated.
CREATE OR REPLACE FUNCTION pma_platform.prepare_sandbox(s uuid, generation bigint, owner uuid, backend text, storage uuid)
RETURNS TABLE(route text,target uuid,instance text) LANGUAGE plpgsql AS $$
DECLARE claim pma_platform.turns%ROWTYPE;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=s AND epoch=generation
        AND NOT epoch_reserved AND retired_at IS NULL FOR UPDATE;
    IF NOT FOUND THEN RETURN QUERY SELECT 'fenced',NULL::uuid,NULL::text; RETURN; END IF;
    SELECT * INTO claim FROM pma_platform.turns WHERE session_id=s AND state='running'
        AND lease_id=owner AND lease_until>clock_timestamp();
    IF NOT FOUND THEN RETURN QUERY SELECT 'fenced',NULL::uuid,NULL::text; RETURN; END IF;
    IF NOT EXISTS (
        SELECT FROM pma_platform.sessions a WHERE a.session_id=s AND a.tenant_id IS NOT NULL
            AND pma_platform.available(a) AND pma_platform.workspace_choice(a)=claim.workspace_snapshot
    ) THEN RETURN QUERY SELECT 'stopped',NULL::uuid,NULL::text; RETURN; END IF;
    RETURN QUERY SELECT * FROM pma_platform.bind_workspace(claim.workspace_snapshot->>'workspaceId',claim.id,backend,storage);
    IF clock_timestamp()>=claim.lease_until THEN
        RAISE EXCEPTION 'Lease expired during preparation' USING ERRCODE='PMA92';
    END IF;
END $$;

DROP FUNCTION IF EXISTS pma_platform.check_sandbox_dispatch(uuid,bigint,uuid,bigint,uuid,timestamptz,bytea,text,uuid,uuid);

-- A late result never creates a second dispatch. Before projection only the issuing lease can vouch
-- for it. After handoff the projected memo establishes the original identity and deadline.
CREATE OR REPLACE FUNCTION pma_platform.save_sandbox_reply(
    s uuid,t bigint,op uuid,issued bigint,due timestamptz,digest bytea,origin_owner uuid,body text
) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    prior pma_platform.tool_operations%ROWTYPE;
    native record;
    f pma_platform.session_fencing%ROWTYPE;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    SELECT * INTO f FROM pma_platform.session_fencing WHERE session_id=s AND retired_at IS NULL FOR UPDATE;
    IF NOT FOUND OR issued>f.epoch THEN RETURN 'unrecognized'; END IF;
    SELECT kind,status,(record::json #> '{memos,pma.operation}')::jsonb AS memo INTO native
        FROM pi_durable.tasks WHERE session_id=s AND id=t;
    IF native.status='terminal' THEN RETURN 'closed'; END IF;
    IF native.kind<>'"pi.tool"' THEN RETURN 'unrecognized'; END IF;
    IF native.memo IS NULL THEN
        IF issued<>f.epoch OR f.epoch_reserved OR NOT EXISTS (SELECT FROM pma_platform.turns
            WHERE session_id=s AND lease_id=origin_owner AND state='running' AND lease_until>clock_timestamp())
        THEN RETURN 'unrecognized'; END IF;
    ELSIF NOT (native.memo @> jsonb_build_object('id',op,'epoch',issued::text,'commandHash',encode(digest,'hex'),
            'deadline',(extract(epoch FROM due)*1000)::bigint)) THEN RETURN 'unrecognized';
    END IF;
    SELECT * INTO prior FROM pma_platform.tool_operations WHERE session_id=s AND (task_id=t OR operation_id=op);
    IF FOUND THEN RETURN CASE WHEN prior.operation_id=op AND prior.task_id=t AND prior.content->>'kind'='sandbox'
        AND prior.content->>'requestHash'=encode(digest,'hex')
        AND prior.content->>'result'=body AND prior.content->>'issuedEpoch'=issued::text
        AND (prior.content->>'deadline')::timestamptz=due THEN 'duplicate' ELSE 'conflict' END;
    END IF;
    IF due IS NULL OR clock_timestamp()>=due THEN RETURN 'late'; END IF;
    INSERT INTO pma_platform.tool_operations(session_id,task_id,operation_id,state,content)
        VALUES(s,t,op,'completed',jsonb_build_object('kind','sandbox','issuedEpoch',issued::text,
            'deadline',due,'requestHash',encode(digest,'hex'),'result',body));
    RETURN 'saved';
END $$;

DROP TRIGGER IF EXISTS wake_on_sandbox_reply ON pma_platform.tool_operations;
CREATE TRIGGER wake_on_sandbox_reply AFTER INSERT ON pma_platform.tool_operations
FOR EACH ROW WHEN (NEW.state='completed') EXECUTE FUNCTION pma_platform.check_parked_turn();
