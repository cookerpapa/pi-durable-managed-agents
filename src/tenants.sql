LOCK TABLE pma_platform.session_fencing,pma_platform.session_settings IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM pma_platform.turns WHERE lease_id IS NOT NULL)
        OR EXISTS (SELECT FROM pma_platform.session_fencing WHERE epoch_reserved)
        OR EXISTS (SELECT FROM pma_platform.history_edits WHERE finished_at IS NULL) THEN
        RAISE EXCEPTION 'Drain writers, pending fences and edits before upgrading Session ownership';
    END IF;
END $$;

CREATE TABLE pma_platform.tenants (
    tenant_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL CHECK (length(btrim(name)) BETWEEN 1 AND 128),
    personal boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE pma_platform.tenant_members (
    tenant_id uuid NOT NULL REFERENCES pma_platform.tenants,
    user_id uuid NOT NULL REFERENCES pma_auth."user",
    role text NOT NULL CHECK (role IN ('admin','member')),
    disabled_at timestamptz,
    PRIMARY KEY (tenant_id,user_id)
);
CREATE INDEX memberships_by_user ON pma_platform.tenant_members(user_id,tenant_id);
CREATE TABLE pma_platform.workspaces (
    workspace_id text PRIMARY KEY DEFAULT gen_random_uuid()::text,
    tenant_id uuid NOT NULL,
    assigned_user_id uuid NOT NULL,
    name text NOT NULL CHECK (length(btrim(name)) BETWEEN 1 AND 128),
    created_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    FOREIGN KEY (tenant_id,assigned_user_id) REFERENCES pma_platform.tenant_members(tenant_id,user_id),
    UNIQUE (tenant_id,assigned_user_id,workspace_id)
);
CREATE UNIQUE INDEX active_workspace_name ON pma_platform.workspaces(tenant_id,assigned_user_id,name)
    WHERE deleted_at IS NULL;

CREATE FUNCTION pma_platform.initialize_member() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (SELECT personal FROM pma_platform.tenants WHERE tenant_id=NEW.tenant_id FOR UPDATE)
       AND (NEW.role<>'admin' OR EXISTS(SELECT FROM pma_platform.tenant_members
            WHERE tenant_id=NEW.tenant_id AND user_id<>NEW.user_id)) THEN
        RAISE EXCEPTION 'Personal tenant cannot add members';
    END IF;
    INSERT INTO pma_platform.workspaces(tenant_id,assigned_user_id,name) VALUES(NEW.tenant_id,NEW.user_id,'Default');
    RETURN NULL;
END $$;
CREATE TRIGGER initialize_member AFTER INSERT ON pma_platform.tenant_members
    FOR EACH ROW EXECUTE FUNCTION pma_platform.initialize_member();

CREATE FUNCTION pma_platform.initialize_user() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE personal_id uuid;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    INSERT INTO pma_platform.tenants(name,personal) VALUES('Personal',true) RETURNING tenant_id INTO personal_id;
    INSERT INTO pma_platform.tenant_members(tenant_id,user_id,role) VALUES(personal_id,NEW.id,'admin');
    RETURN NULL;
END $$;
CREATE TRIGGER initialize_user AFTER INSERT ON pma_auth."user"
    FOR EACH ROW EXECUTE FUNCTION pma_platform.initialize_user();

ALTER TABLE pma_platform.session_settings RENAME TO sessions;
ALTER TABLE pma_platform.sessions
    ADD COLUMN tenant_id uuid,
    ADD COLUMN assigned_user_id uuid,
    ADD COLUMN workspace_id text,
    ADD COLUMN cwd text,
    ADD COLUMN sandbox_type text,
    ADD CHECK ((tenant_id IS NULL)=(assigned_user_id IS NULL)),
    ADD CHECK (tenant_id IS NULL OR (workspace_id IS NOT NULL AND cwd IS NOT NULL AND sandbox_type IS NOT NULL)),
    ADD FOREIGN KEY (tenant_id,assigned_user_id,workspace_id)
        REFERENCES pma_platform.workspaces(tenant_id,assigned_user_id,workspace_id);
UPDATE pma_platform.sessions SET workspace_id=desired_workspace->>'workspaceId',
    cwd=desired_workspace->>'cwd',sandbox_type=desired_workspace->>'sandboxType' WHERE desired_workspace IS NOT NULL;
ALTER TABLE pma_platform.sessions DROP COLUMN desired_workspace;
CREATE INDEX sessions_by_member ON pma_platform.sessions(tenant_id,assigned_user_id,session_id)
    WHERE tenant_id IS NOT NULL;

CREATE FUNCTION pma_platform.workspace_choice(s pma_platform.sessions) RETURNS jsonb LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN s.workspace_id IS NOT NULL THEN
        jsonb_build_object('workspaceId',s.workspace_id,'cwd',s.cwd,'sandboxType',s.sandbox_type) END
$$;

CREATE FUNCTION pma_platform.available(s pma_platform.sessions) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT s.tenant_id IS NULL OR EXISTS (
        SELECT FROM pma_platform.tenant_members m JOIN pma_platform.workspaces w
          ON (m.tenant_id,m.user_id)=(w.tenant_id,w.assigned_user_id)
        WHERE m.tenant_id=s.tenant_id AND m.user_id=s.assigned_user_id AND m.disabled_at IS NULL
            AND w.workspace_id=s.workspace_id AND w.deleted_at IS NULL)
$$;

CREATE FUNCTION pma_platform.guard_assignment() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND (NEW.tenant_id,NEW.assigned_user_id) IS DISTINCT FROM (OLD.tenant_id,OLD.assigned_user_id) THEN
        RAISE EXCEPTION 'Session assignment cannot be changed by configuration';
    END IF;
    IF NEW.tenant_id IS NOT NULL THEN
        IF NOT pma_platform.available(NEW) THEN RAISE EXCEPTION 'Unavailable workspace' USING ERRCODE='PMA07'; END IF;
        IF TG_OP='UPDATE' AND (NEW.workspace_id,NEW.cwd,NEW.sandbox_type) IS DISTINCT FROM
            (OLD.workspace_id,OLD.cwd,OLD.sandbox_type) AND EXISTS (
            SELECT FROM pma_platform.turns WHERE session_id=NEW.session_id AND state<>'completed'
        ) THEN RAISE EXCEPTION 'Workspace changes require an idle Session' USING ERRCODE='PMA08'; END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_assignment BEFORE INSERT OR UPDATE OF tenant_id,assigned_user_id,workspace_id,cwd,sandbox_type
    ON pma_platform.sessions FOR EACH ROW EXECUTE FUNCTION pma_platform.guard_assignment();

CREATE FUNCTION pma_platform.pause_member() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE running record;
BEGIN
    PERFORM FROM pma_platform.sessions s JOIN pma_platform.session_fencing f USING(session_id)
        WHERE tenant_id=NEW.tenant_id AND assigned_user_id=NEW.user_id ORDER BY s.session_id FOR UPDATE OF f;
    UPDATE pma_platform.sessions SET auto_wake_paused=true
        WHERE tenant_id=NEW.tenant_id AND assigned_user_id=NEW.user_id;
    FOR running IN SELECT t.id,t.session_id FROM pma_platform.turns t JOIN pma_platform.sessions s USING(session_id)
        WHERE s.tenant_id=NEW.tenant_id AND s.assigned_user_id=NEW.user_id AND t.state<>'completed'
    LOOP
        PERFORM pma_platform.request_turn_stop(running.session_id,running.id);
    END LOOP;
    RETURN NULL;
END $$;
CREATE TRIGGER pause_member AFTER UPDATE OF disabled_at ON pma_platform.tenant_members
    FOR EACH ROW WHEN (OLD.disabled_at IS NULL AND NEW.disabled_at IS NOT NULL)
    EXECUTE FUNCTION pma_platform.pause_member();

CREATE OR REPLACE FUNCTION pma_platform.guard_history_link() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND OLD.session_id=OLD.source_session_id AND NEW.session_id=OLD.session_id
       AND NEW.source_session_id=OLD.source_session_id AND NEW.spans=int8multirange(range_merge(OLD.spans))
       AND NOT EXISTS (SELECT FROM pi_durable.entries e WHERE e.session_id=OLD.session_id
           AND e.conversation_id=1 AND e.id <@ NEW.spans AND NOT e.id <@ OLD.spans)
    THEN RETURN NEW; END IF;
    IF EXISTS (SELECT FROM pma_platform.sessions WHERE session_id=OLD.session_id)
       AND NOT pma_platform.edit_pending(OLD.session_id) THEN
        RAISE EXCEPTION 'Existing Session still uses this history' USING ERRCODE='23503';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS guard_history_link ON pma_platform.history_links;
CREATE TRIGGER guard_history_link BEFORE UPDATE OR DELETE ON pma_platform.history_links
    FOR EACH ROW EXECUTE FUNCTION pma_platform.guard_history_link();
