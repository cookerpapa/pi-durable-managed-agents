ALTER TABLE pma_platform.user_or_agent_messages DROP CONSTRAINT IF EXISTS user_or_agent_messages_source_check;
ALTER TABLE pma_platform.user_or_agent_messages ADD CONSTRAINT user_or_agent_messages_source_check
    CHECK (source IN ('user','agent','schedule','system'));

CREATE OR REPLACE FUNCTION pma_platform.agent_target(sender uuid, address text)
RETURNS uuid LANGUAGE plpgsql STABLE AS $$
DECLARE
    family uuid;
    parent uuid;
    candidate uuid;
    part text;
BEGIN
    SELECT root_session_id,parent_session_id INTO family,parent
        FROM pma_platform.agent_links WHERE child_session_id=sender;
    family := coalesce(family,sender);
    IF address='main' THEN RETURN family;
    ELSIF address='parent' THEN RETURN parent;
    ELSIF address ~* '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$' THEN
        candidate := address::uuid;
        IF candidate=family OR EXISTS (SELECT FROM pma_platform.agent_links
              WHERE root_session_id=family AND child_session_id=candidate)
        THEN RETURN candidate; END IF;
        RETURN NULL;
    ELSIF left(address,1)<>'/' THEN
        RETURN (SELECT child_session_id FROM pma_platform.agent_links
                WHERE parent_session_id=sender AND name=address);
    END IF;
    IF address='/' THEN RETURN NULL; END IF;
    candidate := family;
    FOREACH part IN ARRAY string_to_array(substr(address,2),'/') LOOP
        SELECT child_session_id INTO candidate FROM pma_platform.agent_links
            WHERE parent_session_id=candidate AND name=part;
        IF NOT FOUND THEN RETURN NULL; END IF;
    END LOOP;
    RETURN candidate;
END $$;

DROP TRIGGER IF EXISTS route_agent_result ON pi_durable.entries;
DROP FUNCTION IF EXISTS pma_platform.route_agent_result();

CREATE OR REPLACE FUNCTION pma_platform.run_agent_tool(
    sender uuid, task bigint, op jsonb, generation bigint, owner uuid, args json
) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
    tool text := op->>'tool';
    op_id uuid := (op->>'id')::uuid;
    due timestamptz := to_timestamp((op->>'deadline')::bigint/1000.0);
    letter uuid := (op->>'messageId')::uuid;
    label text := CASE WHEN tool='subagent' THEN coalesce(args->>'name','agent-'||(op->>'childId'))
                       ELSE args->>'target' END;
    family uuid;
    target uuid;
    anchor bigint := (op->>'cut')::bigint;
    through_seq bigint := (op->>'cutSeq')::bigint;
    mode text;
    body text;
    cfg jsonb;
    failure text;
    details jsonb;
    reply jsonb;
    grant_row record;
    actor pma_platform.sessions%ROWTYPE;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    PERFORM set_config('lock_timeout','3s',true);
    IF tool IS NULL OR tool NOT IN ('send_message','subagent') OR label IS NULL OR length(label)<1
       OR op_id IS NULL OR letter IS NULL OR due IS NULL OR (op->>'epoch') IS NULL
       OR (op->>'commandHash') IS NULL OR op->>'commandHash' !~ '^[a-f0-9]{64}$'
    THEN RAISE EXCEPTION 'Invalid agent operation'; END IF;

    -- Revocation takes membership before Session locks. Opposite mail directions lock in UUID order.
    PERFORM FROM pma_platform.tenant_members m JOIN pma_platform.sessions s
      ON (s.tenant_id,s.assigned_user_id)=(m.tenant_id,m.user_id) WHERE s.session_id=sender FOR SHARE OF m;
    family := pma_platform.agent_target(sender,'main');
    IF tool='send_message' THEN target := pma_platform.agent_target(sender,label); END IF;
    PERFORM FROM pma_platform.session_fencing f WHERE f.session_id IN (sender,target,family)
        ORDER BY f.session_id FOR UPDATE;
    SELECT * INTO actor FROM pma_platform.sessions WHERE session_id=sender;
    IF NOT FOUND OR pma_platform.edit_pending(sender) OR EXISTS (
        SELECT FROM pma_platform.session_fencing WHERE session_id=sender AND retired_at IS NOT NULL
    ) THEN RETURN jsonb_build_object('decision','fenced'); END IF;
    PERFORM FROM pma_platform.workspaces w JOIN pma_platform.sessions s ON s.workspace_id=w.workspace_id
        WHERE s.session_id IN (sender,target) ORDER BY w.workspace_id FOR SHARE OF w;

    SELECT * INTO STRICT grant_row FROM pma_platform.admit_tool(
        sender,task,op_id,(op->>'epoch')::bigint,due,decode(op->>'commandHash','hex'),generation,owner);
    IF grant_row.decision='duplicate' THEN
        SELECT result::jsonb INTO STRICT reply FROM pma_platform.tool_operations
            WHERE session_id=sender AND task_id=task AND operation_id=op_id;
        RETURN coalesce(reply,jsonb_build_object('decision','conflict'));
    ELSIF grant_row.decision<>'accepted' THEN
        RETURN jsonb_build_object('decision',grant_row.decision);
    END IF;

    IF tool='subagent' THEN
        target := (op->>'childId')::uuid;
        mode := 'followUp';
        body := (args->'task')::text;
        IF target IS NULL OR args->>'context' IS NULL OR args->>'context' NOT IN ('fresh','branch')
           OR (args->>'context'='branch') IS DISTINCT FROM (anchor IS NOT NULL)
           OR (anchor IS NULL)<>(through_seq IS NULL)
           OR json_typeof(args->'task') IS DISTINCT FROM 'string'
           OR (args->>'name') ~* '^(agent-)?[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
        THEN RAISE EXCEPTION 'Invalid delegation'; END IF;
        IF anchor IS NOT NULL THEN
            IF (SELECT next_seq FROM pi_durable.sessions WHERE session_id=sender)<=through_seq THEN
                RAISE EXCEPTION 'History not yet projected' USING ERRCODE='PMA96';
            END IF;
            IF NOT EXISTS (
                SELECT FROM pma_platform.history_links h JOIN pi_durable.entries e
                  ON e.session_id=h.source_session_id AND e.conversation_id=1 AND e.id=anchor
                WHERE h.session_id=sender AND h.spans @> anchor
                  AND (CASE WHEN e.session_id=sender THEN e.commit_seq ELSE 1 END)=through_seq
            ) THEN failure := 'The original branch point is no longer available.';
            ELSE
                SELECT r.content::jsonb INTO cfg FROM pi_durable.documents d
                JOIN pi_durable.document_revisions r ON r.session_id=d.session_id AND r.document_id=d.id
                WHERE d.session_id=sender AND d.kind='"pi.agent"' AND d.scope_kind='conversation' AND d.owner_id=1
                  AND r.kind='base' AND r.seq<=through_seq ORDER BY r.seq DESC LIMIT 1;
            END IF;
        ELSE
            cfg := op->'agent';
        END IF;
        IF failure IS NULL THEN
            IF cfg->'model' IS NULL THEN RAISE EXCEPTION 'Missing delegation configuration'; END IF;
            INSERT INTO pma_platform.agent_links(child_session_id,root_session_id,parent_session_id,creation_task_id,name)
                VALUES(target,family,sender,task,label) ON CONFLICT (parent_session_id,name) DO NOTHING;
            IF NOT FOUND THEN
                failure := 'Delegation failed. That agent name is already in use.';
            ELSE
                INSERT INTO pi_durable.sessions(session_id,next_id) VALUES(target,coalesce(anchor+1,2));
                INSERT INTO pma_platform.session_fencing(session_id) VALUES(target);
                IF anchor IS NOT NULL THEN PERFORM pma_platform.inherit_history(sender,target,anchor); END IF;
                INSERT INTO pma_platform.sessions(session_id,tenant_id,assigned_user_id,desired_agent,workspace_id,cwd)
                VALUES(target,actor.tenant_id,actor.assigned_user_id,cfg-'cwd',
                       grant_row.workspace->>'workspaceId',grant_row.workspace->>'cwd');
                details := jsonb_strip_nulls(jsonb_build_object('sessionId',target,'messageId',letter,'name',label,
                    'address',pma_platform.agent_path(target),'cut',anchor));
            END IF;
        END IF;
    ELSE
        mode := args->>'mode';
        IF mode IS NULL OR mode NOT IN ('steer','followUp') OR json_typeof(args->'message') IS DISTINCT FROM 'string'
        THEN RAISE EXCEPTION 'Invalid agent message'; END IF;
        IF target IS NULL OR NOT EXISTS (
            SELECT FROM pma_platform.sessions s JOIN pma_platform.session_fencing f USING (session_id)
            WHERE s.session_id=target AND f.retired_at IS NULL AND pma_platform.available(s)
              AND (s.tenant_id,s.assigned_user_id) IS NOT DISTINCT FROM (actor.tenant_id,actor.assigned_user_id)
              AND NOT EXISTS (SELECT FROM pma_platform.history_edits
                  WHERE session_id=target AND finished_at IS NULL AND keep_through IS NULL)
        ) THEN failure := 'Delivery failed. The recipient is unavailable.';
        ELSE
            body := json_build_array(json_build_object('type','text','text','Message from agent '||sender::text),
                                     json_build_object('type','text','text',args->'message'))::text;
            details := jsonb_build_object('messageId',letter,'recipientId',target,'mode',mode,
                'address',pma_platform.agent_path(target));
        END IF;
    END IF;
    IF failure IS NULL THEN
        INSERT INTO pma_platform.user_or_agent_messages(id,session_id,source,sender_id,request_key,mode,content)
            VALUES(letter,target,'agent',sender::text,tool||':'||task,mode,body);
        IF pma_platform.open_next_turn(target) IS NULL THEN
            IF tool='subagent' THEN RAISE EXCEPTION 'Child Turn not queued'; END IF;
            IF EXISTS(SELECT FROM pma_platform.sessions WHERE session_id=target AND auto_wake_paused) THEN
                PERFORM pg_notify('pma_session_changed',target::text);
            END IF;
        END IF;
        PERFORM pg_notify('pma_turn_ready',json_build_array(json_build_array(target,1))::text);
    END IF;
    IF clock_timestamp()>=due THEN RAISE EXCEPTION 'Expired agent operation' USING ERRCODE='PMA91'; END IF;
    IF NOT EXISTS (SELECT FROM pma_platform.turns WHERE session_id=sender AND lease_id=owner
                   AND state='running' AND lease_until>clock_timestamp() AND NOT stop_requested)
    THEN RAISE EXCEPTION 'Expired agent lease' USING ERRCODE='PMA92'; END IF;
    reply := jsonb_strip_nulls(jsonb_build_object('isError',failure IS NOT NULL,'details',details,
        'text',coalesce(failure,CASE WHEN tool='subagent' THEN 'Created '||label||' at '||(details->>'address')||' (Session '||target::text||'). Initial task queued.'
            ELSE 'Message delivered to the mailbox of '||label||'.' END)));
    UPDATE pma_platform.tool_operations SET result=reply::text
        WHERE session_id=sender AND task_id=task AND operation_id=op_id;
    RETURN reply;
EXCEPTION
    WHEN SQLSTATE 'PMA96' THEN RETURN jsonb_build_object('decision','wait_history');
    WHEN SQLSTATE 'PMA91' THEN RETURN jsonb_build_object('decision','expired');
    WHEN SQLSTATE 'PMA92' THEN RETURN jsonb_build_object('decision','fenced');
END $$;
REVOKE ALL ON FUNCTION pma_platform.run_agent_tool(uuid,bigint,jsonb,bigint,uuid,json) FROM PUBLIC;
