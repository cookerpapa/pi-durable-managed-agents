ALTER TABLE pma_platform.agent_links
    DROP CONSTRAINT IF EXISTS agent_links_root_session_id_name_key,
    ADD CONSTRAINT agent_siblings UNIQUE (parent_session_id,name),
    ADD CONSTRAINT agent_segment CHECK (length(name) BETWEEN 1 AND 128
        AND name NOT IN ('main','parent','.','..') AND name !~ '[/[:cntrl:]]'
        AND name !~* '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$');
DROP INDEX IF EXISTS pma_platform.agent_children;
CREATE INDEX agent_family ON pma_platform.agent_links(root_session_id);

CREATE FUNCTION pma_platform.agent_path(member uuid)
RETURNS text LANGUAGE plpgsql STABLE STRICT AS $$
DECLARE
    part text;
    path text := '';
BEGIN
    LOOP
        SELECT a.parent_session_id,a.name INTO member,part
        FROM pma_platform.agent_links a WHERE a.child_session_id=member;
        EXIT WHEN NOT FOUND;
        path := '/'||part||path;
    END LOOP;
    RETURN coalesce(nullif(path,''),'main');
END $$;

CREATE FUNCTION pma_platform.notify_member(s uuid)
RETURNS void LANGUAGE sql AS $$
    SELECT pg_notify('pma_session_changed',s::text||':'||coalesce(
        (SELECT root_session_id FROM pma_platform.agent_links WHERE child_session_id=s),s)::text)
$$;
