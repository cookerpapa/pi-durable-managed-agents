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
    IF claim.stop_requested OR NOT EXISTS (
        SELECT FROM pma_platform.sessions a WHERE a.session_id=s AND a.tenant_id IS NOT NULL
            AND pma_platform.available(a) AND pma_platform.workspace_choice(a)=claim.workspace_snapshot
    ) THEN RETURN QUERY SELECT 'stopped',NULL::uuid,NULL::text; RETURN; END IF;
    RETURN QUERY SELECT * FROM pma_platform.bind_workspace(claim.workspace_snapshot->>'workspaceId',claim.id,backend,storage);
    IF clock_timestamp()>=claim.lease_until THEN
        RAISE EXCEPTION 'Lease expired during preparation' USING ERRCODE='PMA92';
    END IF;
END $$;

-- Only the issuer of a consumed number can call this gate. No durable mutation belongs here.
CREATE OR REPLACE FUNCTION pma_platform.check_sandbox_dispatch(
    s uuid,t bigint,op uuid,generation bigint,owner uuid,due timestamptz,digest bytea,
    backend text,storage uuid,allocation uuid
) RETURNS TABLE(decision text,workspace jsonb,instance text) LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    claim pma_platform.turns%ROWTYPE;
    native record;
    vm text;
BEGIN
    PERFORM set_config('synchronous_commit','off',true);
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=s AND epoch=generation
        AND NOT epoch_reserved AND retired_at IS NULL FOR UPDATE;
    IF NOT FOUND THEN RETURN QUERY SELECT 'fenced',NULL::jsonb,NULL::text; RETURN; END IF;
    SELECT * INTO claim FROM pma_platform.turns WHERE session_id=s AND state='running'
        AND lease_id=owner AND lease_until>clock_timestamp();
    IF NOT FOUND THEN RETURN QUERY SELECT 'fenced',NULL::jsonb,NULL::text; RETURN; END IF;
    IF claim.stop_requested OR NOT EXISTS (
        SELECT FROM pma_platform.sessions a JOIN pma_platform.workspaces w ON w.workspace_id=a.workspace_id
        WHERE a.session_id=s AND a.tenant_id IS NOT NULL AND pma_platform.available(a)
          AND w.storage_pool_id=storage AND pma_platform.workspace_choice(a)=claim.workspace_snapshot
    ) THEN RETURN QUERY SELECT 'stopped',NULL::jsonb,NULL::text; RETURN; END IF;

    -- The current lease can reach us before its Task or memo projects.
    SELECT kind,status,(record::json #> '{memos,pma.operation}')::jsonb AS memo INTO native
        FROM pi_durable.tasks WHERE session_id=s AND id=t;
    IF native.status='terminal' THEN RETURN QUERY SELECT 'closed',NULL::jsonb,NULL::text; RETURN; END IF;
    IF native.kind<>'"pi.tool"' OR (native.memo IS NOT NULL AND NOT (native.memo @>
            jsonb_build_object('id',op,'epoch',generation::text,'commandHash',encode(digest,'hex'),
                               'deadline',(extract(epoch FROM due)*1000)::bigint)))
       OR EXISTS (SELECT FROM pma_platform.tool_operations o WHERE o.session_id=s AND (o.task_id=t OR o.operation_id=op))
    THEN RETURN QUERY SELECT 'conflict',NULL::jsonb,NULL::text; RETURN; END IF;

    SELECT x.instance_id INTO vm FROM pma_platform.sandbox_turn_uses u
    JOIN pma_platform.workspace_allocations x USING(allocation_id)
    WHERE u.turn_id=claim.id AND u.release_at IS NULL AND x.allocation_id=allocation
        AND x.workspace_id=claim.workspace_snapshot->>'workspaceId' AND x.backend_id=backend
        AND x.phase='ready' AND x.recheck_id IS NULL FOR SHARE OF x;
    IF NOT FOUND THEN RETURN QUERY SELECT 'unavailable',NULL::jsonb,NULL::text; RETURN; END IF;
    IF clock_timestamp()>=claim.lease_until THEN RETURN QUERY SELECT 'fenced',NULL::jsonb,NULL::text; RETURN; END IF;
    IF due IS NULL OR clock_timestamp()>=due THEN RETURN QUERY SELECT 'expired',NULL::jsonb,NULL::text; RETURN; END IF;
    RETURN QUERY SELECT 'guest',claim.workspace_snapshot,vm;
END $$;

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
    IF FOUND THEN RETURN CASE WHEN prior.operation_id=op AND prior.task_id=t AND prior.request_hash=digest
        AND prior.result=body AND prior.issued_epoch=issued AND prior.deadline=due THEN 'duplicate' ELSE 'conflict' END;
    END IF;
    IF due IS NULL OR clock_timestamp()>=due THEN RETURN 'late'; END IF;
    INSERT INTO pma_platform.tool_operations(session_id,task_id,operation_id,issued_epoch,deadline,request_hash,result)
        VALUES(s,t,op,issued,due,digest,body);
    RETURN 'saved';
END $$;

DROP TRIGGER IF EXISTS wake_on_sandbox_reply ON pma_platform.tool_operations;
CREATE TRIGGER wake_on_sandbox_reply AFTER INSERT ON pma_platform.tool_operations
FOR EACH ROW WHEN (NEW.result IS NOT NULL) EXECUTE FUNCTION pma_platform.check_parked_turn();
