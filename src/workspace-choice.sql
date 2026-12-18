LOCK TABLE pma_platform.session_fencing, pma_platform.sessions, pma_platform.turns IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM pma_platform.turns WHERE lease_id IS NOT NULL)
        OR EXISTS (SELECT FROM pma_platform.session_fencing WHERE epoch_reserved)
        OR EXISTS (SELECT FROM pma_platform.history_edits WHERE finished_at IS NULL) THEN
        RAISE EXCEPTION 'Drain writers, pending fences and edits before upgrading workspace choices';
    END IF;
END $$;

DROP TRIGGER IF EXISTS guard_assignment ON pma_platform.sessions;
ALTER TABLE pma_platform.sessions
    DROP COLUMN IF EXISTS sandbox_type,
    ADD CONSTRAINT assigned_workspace_required CHECK (tenant_id IS NULL OR (workspace_id IS NOT NULL AND cwd IS NOT NULL));
UPDATE pma_platform.turns SET workspace_snapshot=workspace_snapshot-'sandboxType'
WHERE workspace_snapshot ? 'sandboxType';

CREATE OR REPLACE FUNCTION pma_platform.workspace_choice(s pma_platform.sessions) RETURNS jsonb LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN s.workspace_id IS NOT NULL THEN
        jsonb_build_object('workspaceId',s.workspace_id,'cwd',s.cwd) END
$$;

CREATE TRIGGER guard_assignment BEFORE INSERT OR UPDATE OF tenant_id,assigned_user_id,workspace_id,cwd
    ON pma_platform.sessions FOR EACH ROW EXECUTE FUNCTION pma_platform.guard_assignment();
