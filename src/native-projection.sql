CREATE OR REPLACE FUNCTION pi_durable.apply_native_projection(data jsonb)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    updated integer;
BEGIN
    IF current_setting('pma.projecting', true) IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION 'Native batches require a projection transaction';
    END IF;

    IF EXISTS (
        SELECT FROM jsonb_to_recordset(data->'ids') AS incoming(session_id uuid, id bigint, record_type text)
        JOIN pi_durable.record_ids stored USING (session_id, id)
        WHERE incoming.record_type IN ('conversation', 'entry') OR stored.record_type <> incoming.record_type
    ) THEN
        RAISE EXCEPTION 'Conflicting native record ID';
    END IF;

    INSERT INTO pi_durable.record_ids (session_id, id, record_type)
    SELECT session_id, id, record_type
    FROM jsonb_to_recordset(data->'ids') AS r(session_id uuid, id bigint, record_type text)
    ON CONFLICT (session_id, id) DO NOTHING;

    INSERT INTO pi_durable.conversations (session_id, id, owner_conversation_id, owner_task_id, record)
    SELECT session_id, id, owner_conversation_id, owner_task_id, record
    FROM jsonb_to_recordset(data->'conversations') AS r(
        session_id uuid, id bigint, owner_conversation_id bigint, owner_task_id bigint, record text);

    INSERT INTO pi_durable.entries (session_id, id, conversation_id, head, commit_seq, record)
    SELECT session_id, id, conversation_id, head, commit_seq, record
    FROM ROWS FROM (jsonb_to_recordset(data->'entries') AS (
        session_id uuid, id bigint, conversation_id bigint, head bigint, commit_seq bigint, record text))
        WITH ORDINALITY AS r ORDER BY ordinality;

    INSERT INTO pi_durable.tasks (session_id, id, conversation_id, kind, status, abort_requested, background, record)
    SELECT session_id, id, conversation_id, kind, status, abort_requested, background, record
    FROM jsonb_to_recordset(data->'tasks') AS r(
        session_id uuid, id bigint, conversation_id bigint, kind text, status text,
        abort_requested boolean, background boolean, record text)
    ON CONFLICT (session_id, id) DO UPDATE SET
        conversation_id = excluded.conversation_id, kind = excluded.kind, status = excluded.status,
        abort_requested = excluded.abort_requested, background = excluded.background, record = excluded.record;

    INSERT INTO pi_durable.submissions (session_id, id, conversation_id, request_id, status, record)
    SELECT session_id, id, conversation_id, request_id, status, record
    FROM jsonb_to_recordset(data->'submissions') AS r(
        session_id uuid, id bigint, conversation_id bigint, request_id text, status text, record text)
    ON CONFLICT (session_id, id) DO UPDATE SET
        conversation_id = excluded.conversation_id, request_id = excluded.request_id,
        status = excluded.status, record = excluded.record;

    DELETE FROM pi_durable.document_revisions stored
    USING jsonb_to_recordset(data->'resets') AS r(session_id uuid, id bigint)
    WHERE (stored.session_id, stored.document_id) = (r.session_id, r.id);

    INSERT INTO pi_durable.document_revisions (session_id, document_id, seq, kind, version, content)
    SELECT session_id, id, seq, kind, version, content
    FROM jsonb_to_recordset(data->'revisions') AS r(
        session_id uuid, id bigint, seq bigint, kind text, version integer, content text);

    UPDATE pi_durable.sessions s SET next_id = greatest(s.next_id, r.next_id), next_seq = r.next_seq
    FROM jsonb_to_recordset(data->'sessions') AS r(
        session_id uuid, epoch bigint, first_seq bigint, next_seq bigint, next_id bigint)
    JOIN pma_platform.session_fencing f ON (f.session_id,f.epoch)=(r.session_id,r.epoch)
    WHERE s.session_id = r.session_id AND s.next_seq = r.first_seq;
    GET DIAGNOSTICS updated = ROW_COUNT;
    IF updated <> jsonb_array_length(data->'sessions') THEN
        RAISE EXCEPTION 'Kafka projection Session position changed';
    END IF;
END
$$;
