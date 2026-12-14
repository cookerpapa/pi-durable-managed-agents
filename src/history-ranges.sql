LOCK TABLE pma_platform.session_fencing,pma_platform.session_settings,pma_platform.history_links IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM pma_platform.turns WHERE lease_id IS NOT NULL)
       OR EXISTS (SELECT FROM pma_platform.session_fencing WHERE epoch_reserved) THEN
        RAISE EXCEPTION 'Drain writers and pending fences before upgrading history';
    END IF;
END $$;

ALTER TABLE pma_platform.session_fencing ADD COLUMN retired_at timestamptz;
ALTER TABLE pma_platform.user_or_agent_messages ALTER COLUMN content DROP NOT NULL,
    ADD CHECK (content IS NOT NULL OR state='handed_off');

CREATE TABLE pma_platform.history_edits (
    request_id uuid NOT NULL,
    root_session_id uuid NOT NULL,
    session_id uuid NOT NULL,
    keep_through bigint CHECK (keep_through >= 0),
    epoch bigint NOT NULL,
    next_seq bigint NOT NULL,
    finished_at timestamptz,
    stale boolean NOT NULL DEFAULT false,
    gc_sources uuid[] NOT NULL DEFAULT '{}',
    PRIMARY KEY (request_id,session_id),
    CHECK (session_id=root_session_id OR keep_through IS NULL)
);
CREATE UNIQUE INDEX history_request ON pma_platform.history_edits(request_id) WHERE root_session_id=session_id;
CREATE UNIQUE INDEX history_pending ON pma_platform.history_edits(session_id) WHERE finished_at IS NULL;
CREATE INDEX history_due ON pma_platform.history_edits(finished_at) WHERE finished_at IS NOT NULL;
CREATE INDEX agent_children ON pma_platform.agent_links(parent_session_id);

CREATE FUNCTION pma_platform.edit_pending(s uuid) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS(SELECT FROM pma_platform.history_edits WHERE session_id=s AND finished_at IS NULL)
$$;

DROP TRIGGER guard_history_link ON pma_platform.history_links;
ALTER TABLE pma_platform.history_links RENAME TO old_history_links;
CREATE TABLE pma_platform.history_links (
    session_id uuid CONSTRAINT history_reader REFERENCES pma_platform.session_settings(session_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    source_session_id uuid REFERENCES pma_platform.session_fencing(session_id),
    spans int8multirange NOT NULL,
    CONSTRAINT history_sources PRIMARY KEY (session_id,source_session_id),
    CHECK (NOT isempty(spans) AND lower(spans) IS NOT NULL AND lower(spans)>0
           AND (upper(spans) IS NULL)=(session_id=source_session_id))
);

WITH RECURSIVE visible(reader,source,cap) AS (
    SELECT session_id,session_id,NULL::bigint FROM pma_platform.session_settings
    UNION ALL
    SELECT v.reader,h.source_session_id,h.through_entry_id
    FROM visible v JOIN pma_platform.old_history_links h ON h.session_id=v.source
    WHERE v.cap IS NULL OR h.through_entry_id<v.cap
)
INSERT INTO pma_platform.history_links
SELECT reader,source,int8multirange(int8range(coalesce(h.through_entry_id,0)+1,v.cap,'[]'))
FROM visible v LEFT JOIN pma_platform.old_history_links h ON h.session_id=v.source;

DO $$
BEGIN
    IF EXISTS (
        SELECT FROM pma_platform.old_history_links h JOIN pma_platform.session_settings s USING(session_id)
        LEFT JOIN pma_platform.history_links r USING(session_id,source_session_id)
        WHERE r.spans IS NULL OR NOT r.spans @> h.through_entry_id
    ) THEN RAISE EXCEPTION 'Incomplete inherited history'; END IF;
END $$;
DROP TABLE pma_platform.old_history_links;
SET CONSTRAINTS pma_platform.history_reader IMMEDIATE;
SET CONSTRAINTS pma_platform.history_reader DEFERRED;
CREATE INDEX history_links_by_source ON pma_platform.history_links(source_session_id);

CREATE OR REPLACE FUNCTION pma_platform.guard_history_link() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND OLD.session_id=OLD.source_session_id AND NEW.session_id=OLD.session_id
       AND NEW.source_session_id=OLD.source_session_id AND NEW.spans=int8multirange(range_merge(OLD.spans))
       AND NOT EXISTS (SELECT FROM pi_durable.entries e WHERE e.session_id=OLD.session_id
           AND e.conversation_id=1 AND e.id <@ NEW.spans AND NOT e.id <@ OLD.spans)
    THEN RETURN NEW; END IF;
    IF EXISTS (SELECT FROM pma_platform.session_settings WHERE session_id=OLD.session_id)
       AND NOT pma_platform.edit_pending(OLD.session_id) THEN
        RAISE EXCEPTION 'Existing Session still uses this history' USING ERRCODE='23503';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_history_link BEFORE UPDATE OR DELETE ON pma_platform.history_links
    FOR EACH ROW EXECUTE FUNCTION pma_platform.guard_history_link();

CREATE OR REPLACE FUNCTION pma_platform.retain_branch_history() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.conversation_id=1 AND EXISTS (
        SELECT FROM pma_platform.history_links WHERE source_session_id=OLD.session_id AND spans @> OLD.id
    ) THEN
        RAISE EXCEPTION 'Retained branch depends on this history' USING ERRCODE='23503';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;

CREATE FUNCTION pma_platform.initialize_history() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO pma_platform.history_links VALUES(NEW.session_id,NEW.session_id,'{[1,)}') ON CONFLICT DO NOTHING;
    RETURN NULL;
END $$;
CREATE TRIGGER initialize_history AFTER INSERT ON pma_platform.session_settings
    FOR EACH ROW EXECUTE FUNCTION pma_platform.initialize_history();

CREATE FUNCTION pma_platform.inherit_history(origin uuid,destination uuid,anchor bigint) RETURNS void LANGUAGE plpgsql AS $$
DECLARE prefix int8multirange := int8multirange(int8range(1,anchor,'[]'));
BEGIN
    IF NOT EXISTS (SELECT FROM pma_platform.history_links h JOIN pi_durable.entries e
        ON e.session_id=h.source_session_id AND e.conversation_id=1 AND e.id=anchor
        WHERE h.session_id=origin AND h.spans @> anchor) THEN
        RAISE EXCEPTION 'Invisible history anchor';
    END IF;
    INSERT INTO pma_platform.history_links
        SELECT destination,source_session_id,spans * prefix FROM pma_platform.history_links
        WHERE session_id=origin AND spans && prefix;
    INSERT INTO pma_platform.history_links VALUES(destination,destination,int8multirange(int8range(anchor+1,NULL)));
END $$;

CREATE FUNCTION pma_platform.guard_settings() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM pma_platform.session_fencing WHERE session_id=NEW.session_id AND retired_at IS NOT NULL)
        OR pma_platform.edit_pending(NEW.session_id) THEN
        RAISE EXCEPTION 'Session retired or changing history' USING ERRCODE='PMA05';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_settings BEFORE INSERT ON pma_platform.session_settings
    FOR EACH ROW EXECUTE FUNCTION pma_platform.guard_settings();

CREATE FUNCTION pma_platform.merge_empty_gaps(s uuid) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    UPDATE pma_platform.history_links h SET spans=int8multirange(range_merge(spans))
    WHERE h.session_id=s AND h.source_session_id=s AND spans<>int8multirange(range_merge(spans))
      AND NOT EXISTS (SELECT FROM pi_durable.entries e WHERE e.session_id=s AND e.conversation_id=1
          AND e.id <@ range_merge(h.spans) AND NOT e.id <@ h.spans)
      AND NOT EXISTS (SELECT FROM pma_platform.history_links other WHERE other.session_id=s
          AND other.source_session_id<>s AND other.spans && int8multirange(range_merge(h.spans)));
END $$;
