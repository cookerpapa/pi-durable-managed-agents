CREATE TABLE IF NOT EXISTS pma_platform.agent_links (
    child_session_id uuid PRIMARY KEY,
    root_session_id uuid NOT NULL,
    parent_session_id uuid NOT NULL,
    creation_task_id bigint NOT NULL,
    name text NOT NULL,
    UNIQUE (parent_session_id,creation_task_id),
    UNIQUE (root_session_id,name),
    CHECK (child_session_id <> parent_session_id AND child_session_id <> root_session_id)
);

LOCK TABLE pma_platform.conversation_settings, pma_platform.user_or_agent_messages IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM pma_platform.conversation_settings WHERE conversation_id<>1)
       OR EXISTS (SELECT FROM pma_platform.user_or_agent_messages WHERE conversation_id<>1) THEN
        RAISE EXCEPTION 'Export or migrate non-root platform addresses before the Session upgrade';
    END IF;
    IF EXISTS (SELECT FROM pma_platform.turns WHERE lease_id IS NOT NULL)
       OR EXISTS (SELECT FROM pma_platform.session_fencing WHERE epoch_reserved) THEN
        RAISE EXCEPTION 'Drain writers and pending fences before the Session upgrade';
    END IF;
END $$;
ALTER TABLE pma_platform.conversation_settings RENAME TO session_settings;
ALTER TABLE pma_platform.session_settings DROP COLUMN conversation_id, ADD PRIMARY KEY(session_id);
UPDATE pma_platform.session_settings SET desired_agent=desired_agent-'cwd' WHERE desired_agent ? 'cwd';
ALTER TABLE pma_platform.user_or_agent_messages DROP COLUMN conversation_id,
    ADD UNIQUE (session_id,source,sender_id,request_key);
ALTER TABLE pma_platform.turns ADD COLUMN interrupted_submission_id bigint,
    ADD CHECK (interrupted_submission_id IS NULL OR stop_requested);
ALTER TABLE pma_platform.session_fencing ADD COLUMN storage_binding text
    CHECK (storage_binding='postgres' OR storage_binding LIKE 'kafka:_%');
DO $$
DECLARE topic_name text;
BEGIN
    IF EXISTS (SELECT FROM pma_platform.session_fencing WHERE kafka_partition IS NOT NULL) THEN
        SELECT min(topic) INTO topic_name FROM pi_durable.projection_offsets HAVING count(DISTINCT topic)=1;
        IF topic_name IS NULL THEN RAISE EXCEPTION 'Cannot infer a unique Kafka topic for existing Sessions'; END IF;
        UPDATE pma_platform.session_fencing SET storage_binding='kafka:'||topic_name WHERE kafka_partition IS NOT NULL;
    END IF;
    IF NOT EXISTS (SELECT FROM pi_durable.projection_offsets) THEN
        UPDATE pma_platform.session_fencing f SET storage_binding='postgres'
        WHERE EXISTS (SELECT FROM pma_platform.turns t WHERE t.session_id=f.session_id AND state IN ('completed','sleeping'));
    END IF;
END $$;

CREATE TABLE pma_platform.history_links (
    session_id uuid PRIMARY KEY REFERENCES pi_durable.sessions(session_id),
    source_session_id uuid NOT NULL,
    through_entry_id bigint NOT NULL,
    FOREIGN KEY (source_session_id,through_entry_id) REFERENCES pi_durable.entries(session_id,id),
    CHECK (session_id<>source_session_id)
);
CREATE INDEX history_links_by_source ON pma_platform.history_links(source_session_id,through_entry_id);
DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_attribute WHERE attrelid='pma_platform.agent_links'::regclass
        AND attname='fork_entry_id' AND NOT attisdropped) THEN
        INSERT INTO pma_platform.history_links
            SELECT child_session_id,parent_session_id,fork_entry_id FROM pma_platform.agent_links WHERE fork_entry_id IS NOT NULL;
        ALTER TABLE pma_platform.agent_links DROP COLUMN fork_entry_id;
    END IF;
END $$;

CREATE FUNCTION pma_platform.retain_branch_history() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.conversation_id=1 THEN
        PERFORM FROM pma_platform.session_fencing WHERE session_id=OLD.session_id FOR UPDATE;
        IF EXISTS (SELECT FROM pma_platform.history_links
                   WHERE source_session_id=OLD.session_id AND through_entry_id>=OLD.id) THEN
            RAISE EXCEPTION 'Retained branch depends on this history' USING ERRCODE='23503';
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER retain_branch_history BEFORE UPDATE OR DELETE ON pi_durable.entries
    FOR EACH ROW EXECUTE FUNCTION pma_platform.retain_branch_history();

CREATE INDEX documents_with_live_drafts ON pi_durable.documents (session_id)
    WHERE kafka_draft_start IS NOT NULL;

CREATE FUNCTION pma_platform.guard_history_link() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' OR EXISTS (SELECT FROM pma_platform.session_settings WHERE session_id=OLD.session_id)
       OR EXISTS (SELECT FROM pma_platform.history_links WHERE source_session_id=OLD.session_id)
       OR EXISTS (SELECT FROM pma_platform.turns WHERE session_id=OLD.session_id AND state<>'completed') THEN
        RAISE EXCEPTION 'Existing Session or descendant still uses this history' USING ERRCODE='23503';
    END IF;
    RETURN OLD;
END $$;
CREATE TRIGGER guard_history_link BEFORE UPDATE OR DELETE ON pma_platform.history_links
    FOR EACH ROW EXECUTE FUNCTION pma_platform.guard_history_link();
