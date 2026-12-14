ALTER TABLE pma_platform.user_or_agent_messages DROP CONSTRAINT IF EXISTS user_or_agent_messages_source_check;
ALTER TABLE pma_platform.user_or_agent_messages ADD CONSTRAINT user_or_agent_messages_source_check
    CHECK (source IN ('user','agent','schedule','system'));

CREATE OR REPLACE FUNCTION pma_platform.agent_target(sender uuid, address text)
RETURNS uuid LANGUAGE sql STABLE AS $$
    WITH origin AS (
        SELECT coalesce(a.root_session_id, sender) AS family, a.parent_session_id AS parent
        FROM (VALUES (sender)) s(id)
        LEFT JOIN pma_platform.agent_links a ON a.child_session_id=s.id
    )
    SELECT CASE
        WHEN address='parent' THEN parent
        WHEN address='main' OR address=family::text THEN family
        ELSE (SELECT child_session_id FROM pma_platform.agent_links
              WHERE root_session_id=family AND (name=address OR child_session_id::text=address))
    END FROM origin
$$;

CREATE OR REPLACE FUNCTION pma_platform.route_agent_result()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    result json := NEW.record::json #> '{model,0}';
    sender uuid := NEW.session_id;
    task_id bigint := (NEW.record::json->>'byTaskId')::bigint;
    tool text := result->>'toolName';
    meta json;
    proposal json;
    target uuid;
    family uuid;
    label text;
    cut bigint;
    config jsonb;
    workspace jsonb;
    mode text;
    body text;
    failure text;
    message_id uuid;
    origin text := 'agent';
    key text := tool || ':' || task_id;
BEGIN
    IF NEW.conversation_id<>1 OR task_id IS NULL OR NEW.record::json->>'kind'<>'pi.tool-result'
       OR result->>'role' IS DISTINCT FROM 'toolResult' OR result->>'isError' IS DISTINCT FROM 'false'
    THEN RETURN NULL; END IF;
    meta := result->'details'->(CASE tool WHEN 'subagent' THEN 'agentChild' WHEN 'send_message' THEN 'agentMail' END);
    IF meta IS NULL OR NOT EXISTS (
        SELECT 1 FROM pma_platform.sessions WHERE session_id=sender AND pma_platform.available(sessions)
    ) THEN RETURN NULL; END IF;

    -- A committed, successful model tool and its own call must both agree with the receipt.
    SELECT part->'arguments' INTO proposal
    FROM pi_durable.tasks t
    JOIN pi_durable.entries e ON e.session_id=t.session_id AND e.id=(t.record::json#>>'{input,assistant}')::bigint,
      LATERAL json_array_elements(e.record::json#>'{model,0,content}') part
    WHERE t.session_id=sender AND t.id=task_id AND t.kind='"pi.tool"' AND t.status='terminal'
      AND t.conversation_id=1 AND e.conversation_id=1 AND t.record::json#>>'{input,kind}'='model'
      AND t.record::json#>>'{state,outcome,status}'='completed'
      AND t.record::json#>>'{state,outcome,result,entryId}'=NEW.id::text
      AND t.record::json#>>'{input,callId}'=result->>'toolCallId'
      AND part->>'type'='toolCall' AND part->>'name'=tool AND part->>'id'=result->>'toolCallId';
    IF NOT FOUND THEN RETURN NULL; END IF;

    SELECT coalesce((SELECT root_session_id FROM pma_platform.agent_links WHERE child_session_id=sender),sender)
        INTO family;
    IF tool='subagent' THEN
        target := (meta->>'sessionId')::uuid;
        label := meta->>'name';
        cut := (meta->>'cut')::bigint;
        mode := 'followUp';
        body := coalesce(meta->'task',proposal->'task')::text;
        message_id := (meta->>'messageId')::uuid;

        SELECT r.content::jsonb INTO config FROM pi_durable.documents d
        JOIN pi_durable.document_revisions r ON r.session_id=d.session_id AND r.document_id=d.id
        WHERE d.session_id=sender AND d.kind='"pi.agent"' AND d.scope_kind='conversation' AND d.owner_id=1
          AND r.kind='base' AND r.seq<=CASE WHEN cut IS NULL THEN NEW.commit_seq ELSE
              (SELECT commit_seq FROM pi_durable.entries
               WHERE session_id=sender AND conversation_id=1 AND id=cut AND id<NEW.id) END
        ORDER BY r.seq DESC LIMIT 1;
        IF config->'model' IS NULL THEN RAISE EXCEPTION 'Missing delegation configuration'; END IF;
        SELECT workspace_snapshot INTO STRICT workspace FROM pma_platform.turns
        WHERE session_id=sender AND state='running';

        INSERT INTO pma_platform.agent_links(child_session_id,root_session_id,parent_session_id,creation_task_id,name)
        VALUES(target,family,sender,task_id,label) ON CONFLICT DO NOTHING;
        IF FOUND THEN
            INSERT INTO pi_durable.sessions(session_id,next_id) VALUES(target,coalesce(cut+1,2));
            INSERT INTO pma_platform.session_fencing(session_id) VALUES(target);
            IF cut IS NOT NULL THEN PERFORM pma_platform.inherit_history(sender,target,cut); END IF;
            INSERT INTO pma_platform.sessions(session_id,tenant_id,assigned_user_id,desired_agent,workspace_id,cwd,sandbox_type)
            SELECT target,tenant_id,assigned_user_id,config - 'cwd',workspace->>'workspaceId',workspace->>'cwd',workspace->>'sandboxType'
            FROM pma_platform.sessions WHERE session_id=sender;
        ELSIF EXISTS (SELECT 1 FROM pma_platform.agent_links WHERE parent_session_id=sender AND creation_task_id=task_id) THEN
            RETURN NULL;
        ELSE
            failure := 'Delegation failed. That agent name is already in use.';
        END IF;
    ELSE
        label := meta->>'target';
        target := pma_platform.agent_target(sender,label);
        message_id := (meta->>'messageId')::uuid;
        mode := meta->>'mode';
        body := coalesce(meta->'message',proposal->'message')::text;
        IF target IS NULL OR NOT EXISTS (
            SELECT 1 FROM pma_platform.sessions JOIN pma_platform.session_fencing USING (session_id)
            WHERE session_id=target AND retired_at IS NULL AND pma_platform.available(sessions)
              AND EXISTS (SELECT FROM pma_platform.sessions a WHERE a.session_id=sender AND
                 (a.tenant_id,a.assigned_user_id) IS NOT DISTINCT FROM (sessions.tenant_id,sessions.assigned_user_id))
              AND NOT EXISTS (SELECT FROM pma_platform.history_edits
                  WHERE session_id=target AND finished_at IS NULL AND keep_through IS NULL)
        ) THEN
            failure := 'Delivery failed. The recipient is unavailable.';
        END IF;
    END IF;

    IF failure IS NOT NULL THEN
        target := sender;
        origin := 'system';
        mode := 'steer';
        body := to_json('System notice. ' || failure || ' Target ' || label || '. Request ' || key || E'.\nOriginal text\n' || body)::text;
    ELSIF tool='send_message' THEN
        body := json_build_array(json_build_object('type','text','text','Message from agent ' || sender::text),
                                 json_build_object('type','text','text',body::json))::text;
    END IF;

    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=target FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Missing recipient Session'; END IF;
    INSERT INTO pma_platform.user_or_agent_messages(id,session_id,source,sender_id,request_key,mode,content)
    VALUES(message_id,target,origin,CASE WHEN origin='system' THEN 'platform' ELSE sender::text END,key,mode,body)
    ON CONFLICT DO NOTHING;
    IF FOUND THEN
        PERFORM pma_platform.open_next_turn(target);
        PERFORM pg_notify('pma_turn_ready',json_build_array(json_build_array(target,1))::text);
    END IF;
    RETURN NULL;
END
$$;

DROP TRIGGER IF EXISTS route_agent_result ON pi_durable.entries;
CREATE CONSTRAINT TRIGGER route_agent_result AFTER INSERT ON pi_durable.entries
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
WHEN (strpos(NEW.record,'"kind":"pi.tool-result"')>0 AND
      (strpos(NEW.record,'"agentChild":')>0 OR strpos(NEW.record,'"agentMail":')>0))
EXECUTE FUNCTION pma_platform.route_agent_result();
