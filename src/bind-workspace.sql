-- Caller already checked membership and got workspace ID from trusted state.
CREATE OR REPLACE FUNCTION pma_platform.bind_workspace(w text, t uuid, backend text, storage uuid) RETURNS TABLE(route text, target uuid, instance text)
LANGUAGE plpgsql AS $$
DECLARE a pma_platform.workspace_allocations%ROWTYPE; existing boolean := false; ready_id uuid;
BEGIN
    -- A repeated use has no extra domain-row writes. It still checks current availability.
    IF t IS NOT NULL THEN
        SELECT x.allocation_id,x.phase,x.recheck_id,x.backend_id,x.instance_id INTO a.allocation_id,a.phase,a.recheck_id,a.backend_id,a.instance_id
          FROM pma_platform.sandbox_turn_uses u JOIN pma_platform.workspace_allocations x USING(allocation_id)
          WHERE u.turn_id=t AND u.release_at IS NULL AND x.workspace_id=w
          FOR SHARE OF x;
        existing:=FOUND;
        IF NOT existing THEN
            -- Keep workspace-before-allocation lock order. Never upgrade a shared lock after expiry wins.
            SELECT x.allocation_id INTO ready_id
              FROM pma_platform.workspaces v JOIN pma_platform.workspace_allocations x USING (workspace_id)
              WHERE v.workspace_id=w AND v.deleted_at IS NULL AND x.phase='ready'
              FOR SHARE OF v;
            IF FOUND THEN
                SELECT * INTO a FROM pma_platform.workspace_allocations WHERE allocation_id=ready_id FOR SHARE;
                IF NOT FOUND THEN RETURN QUERY SELECT 'wait',ready_id,NULL::text; RETURN; END IF;
            END IF;
        END IF;
    END IF;
    IF a.allocation_id IS NULL THEN
        PERFORM FROM pma_platform.workspaces WHERE workspace_id=w AND deleted_at IS NULL FOR UPDATE;
        IF NOT FOUND THEN RETURN QUERY SELECT 'retired',NULL::uuid,NULL::text; RETURN; END IF;
        SELECT * INTO a FROM pma_platform.workspace_allocations WHERE workspace_id=w FOR UPDATE;
        IF NOT FOUND THEN
            UPDATE pma_platform.workspaces SET storage_pool_id=storage
            WHERE workspace_id=w AND storage_pool_id IS NULL;
            IF NOT EXISTS (SELECT FROM pma_platform.workspaces WHERE workspace_id=w AND storage_pool_id=storage) THEN
                RETURN QUERY SELECT 'unavailable',NULL::uuid,NULL::text; RETURN;
            END IF;
            INSERT INTO pma_platform.workspace_allocations(workspace_id,phase,backend_id)
            VALUES(w, CASE WHEN t IS NULL THEN 'upload' ELSE 'reserved' END,backend) RETURNING * INTO a;
            IF t IS NULL THEN
                RETURN QUERY SELECT CASE WHEN v.storage_receipt IS NULL THEN 'initialize' ELSE 'direct' END,
                    a.allocation_id,NULL::text FROM pma_platform.workspaces v WHERE v.workspace_id=w;
                RETURN;
            END IF;
        END IF;
    END IF;
    IF a.recheck_id IS NOT NULL THEN RETURN QUERY SELECT 'unavailable',NULL::uuid,NULL::text; RETURN; END IF;
    IF a.backend_id<>backend THEN
        RAISE EXCEPTION 'Workspace owned by another service' USING ERRCODE='PMA93',DETAIL=a.backend_id;
    END IF;
    IF a.phase IN ('retiring','upload') OR (t IS NULL AND a.phase<>'ready') THEN
        RETURN QUERY SELECT 'wait',a.allocation_id,NULL::text; RETURN;
    END IF;
    IF t IS NOT NULL AND NOT existing THEN
        INSERT INTO pma_platform.sandbox_turn_uses(turn_id,allocation_id) VALUES(t,a.allocation_id);
    END IF;
    RETURN QUERY SELECT CASE WHEN a.phase='ready' THEN 'guest' ELSE 'preparing' END,a.allocation_id,a.instance_id;
END $$;
