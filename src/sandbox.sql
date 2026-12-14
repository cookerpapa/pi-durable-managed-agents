ALTER TABLE pma_platform.workspaces ADD storage_pool_id uuid, ADD storage_receipt uuid,
   ADD CHECK(storage_receipt IS NULL OR storage_pool_id IS NOT NULL);

CREATE INDEX workspaces_pending_cleanup ON pma_platform.workspaces(storage_pool_id,workspace_id)
    WHERE deleted_at IS NOT NULL AND storage_pool_id IS NOT NULL;

CREATE TABLE pma_platform.workspace_allocations (
    allocation_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    workspace_id text NOT NULL UNIQUE REFERENCES pma_platform.workspaces(workspace_id),
    phase text NOT NULL CHECK(phase IN ('reserved','starting','ready','retiring','upload')),
    backend_id text NOT NULL,
    instance_id text,
    recheck_id uuid,
    CHECK(phase<>'ready' OR instance_id IS NOT NULL)
);
CREATE INDEX allocations_reconcile ON pma_platform.workspace_allocations(phase,allocation_id)
    WHERE recheck_id IS NOT NULL OR phase IN ('reserved','starting','retiring','upload');
-- Instance events are scoped to a management endpoint.
CREATE UNIQUE INDEX allocations_instance ON pma_platform.workspace_allocations(backend_id,instance_id)
    WHERE instance_id IS NOT NULL;

CREATE TABLE pma_platform.sandbox_turn_uses (
    turn_id uuid PRIMARY KEY,
    allocation_id uuid NOT NULL REFERENCES pma_platform.workspace_allocations(allocation_id) ON DELETE CASCADE,
    release_at timestamptz
);
CREATE INDEX uses_by_allocation ON pma_platform.sandbox_turn_uses(allocation_id);
CREATE INDEX uses_due ON pma_platform.sandbox_turn_uses(release_at,allocation_id) WHERE release_at IS NOT NULL;

CREATE FUNCTION pma_platform.finish_sandbox_use() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE pma_platform.sandbox_turn_uses SET release_at=NEW.finished_at+interval '30 minutes'
    WHERE turn_id=NEW.id AND release_at IS NULL;
    RETURN NULL;
END $$;
CREATE TRIGGER finish_sandbox_use AFTER UPDATE OF state ON pma_platform.turns
FOR EACH ROW WHEN (NEW.state='completed' AND OLD.state IS DISTINCT FROM NEW.state)
EXECUTE FUNCTION pma_platform.finish_sandbox_use();

CREATE FUNCTION pma_platform.hint_allocation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('pma_allocation',CASE WHEN TG_OP='DELETE' THEN OLD.allocation_id ELSE NEW.allocation_id END::text);
    RETURN NULL;
END $$;
CREATE TRIGGER hint_allocations AFTER INSERT OR DELETE OR UPDATE OF phase,recheck_id ON pma_platform.workspace_allocations
FOR EACH ROW EXECUTE FUNCTION pma_platform.hint_allocation();

-- Caller already checked membership and got workspace ID from trusted state.
CREATE FUNCTION pma_platform.bind_workspace(w text, t uuid, backend text, storage uuid) RETURNS TABLE(route text, target uuid, instance text)
LANGUAGE plpgsql AS $$
DECLARE a pma_platform.workspace_allocations%ROWTYPE; existing boolean := false;
BEGIN
    -- A repeated use has no extra domain-row writes. It still checks current availability.
    IF t IS NOT NULL THEN
        SELECT x.allocation_id,x.phase,x.recheck_id,x.backend_id,x.instance_id INTO a.allocation_id,a.phase,a.recheck_id,a.backend_id,a.instance_id
          FROM pma_platform.sandbox_turn_uses u JOIN pma_platform.workspace_allocations x USING(allocation_id)
          WHERE u.turn_id=t AND u.release_at IS NULL AND x.workspace_id=w
          FOR SHARE OF x;
        existing:=FOUND;
    ELSE
        a.allocation_id:=NULL;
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

CREATE FUNCTION pma_platform.expire_sandbox_uses(batch integer DEFAULT 128)
RETURNS TABLE(target uuid, action text) LANGUAGE plpgsql AS $$
DECLARE a record;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    IF batch IS NULL OR batch<1 OR batch>1024 THEN RAISE EXCEPTION 'invalid batch size'; END IF;
    FOR a IN
        WITH due AS MATERIALIZED (
           SELECT u.turn_id,u.allocation_id FROM pma_platform.sandbox_turn_uses u
           WHERE u.release_at<=statement_timestamp() ORDER BY u.release_at,u.allocation_id LIMIT batch
        ), grouped AS (
           SELECT allocation_id,array_agg(turn_id) AS ids FROM due GROUP BY allocation_id
        )
        SELECT x.allocation_id,x.phase,g.ids FROM grouped g
        JOIN pma_platform.workspace_allocations x ON x.allocation_id=g.allocation_id
        ORDER BY x.allocation_id FOR UPDATE OF x SKIP LOCKED
    LOOP
        -- Fresh snapshot after owning this allocation, same exclusion as admission.
        DELETE FROM pma_platform.sandbox_turn_uses WHERE turn_id=ANY(a.ids)
            AND allocation_id=a.allocation_id AND release_at<=statement_timestamp();
        IF NOT FOUND THEN CONTINUE; END IF;
        IF EXISTS(SELECT FROM pma_platform.sandbox_turn_uses WHERE allocation_id=a.allocation_id) THEN
            RETURN QUERY SELECT a.allocation_id,'kept'::text;
        ELSIF a.phase='reserved' THEN
            DELETE FROM pma_platform.workspace_allocations WHERE allocation_id=a.allocation_id AND phase='reserved';
            RETURN QUERY SELECT a.allocation_id,'cancelled'::text;
        ELSE
            UPDATE pma_platform.workspace_allocations SET phase='retiring' WHERE allocation_id=a.allocation_id;
            RETURN QUERY SELECT a.allocation_id,'retiring'::text;
        END IF;
    END LOOP;
END $$;

-- A never-issued reservation can be dropped. Other writers require positive closure.
CREATE FUNCTION pma_platform.retire_workspace() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('pma_allocation',NEW.workspace_id);
    DELETE FROM pma_platform.workspace_allocations WHERE workspace_id=NEW.workspace_id AND phase='reserved';
    UPDATE pma_platform.workspace_allocations SET phase='retiring' WHERE workspace_id=NEW.workspace_id AND phase IN ('starting','ready');
    RETURN NULL;
END $$;
CREATE TRIGGER close_allocations AFTER UPDATE OF deleted_at ON pma_platform.workspaces
FOR EACH ROW WHEN (OLD.deleted_at IS NULL AND NEW.deleted_at IS NOT NULL)
EXECUTE FUNCTION pma_platform.retire_workspace();
