CREATE OR REPLACE FUNCTION pi_durable.append_document_delta(
    target_session uuid,
    expected_seq bigint,
    candidate_next_id bigint,
    target_document bigint,
    delta_version integer,
    delta_content text
)
RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
    committed_seq bigint;
    kafka_partition integer;
    retired_at_seq bigint;
    previous_version integer;
BEGIN
    SELECT s.next_seq, f.kafka_partition INTO committed_seq, kafka_partition
    FROM pi_durable.sessions s LEFT JOIN pma_platform.session_fencing f USING (session_id)
    WHERE s.session_id = target_session FOR UPDATE OF s;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Durable Session metadata is missing';
    END IF;
    IF kafka_partition IS NOT NULL AND current_setting('pma.projecting', true) IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION 'Session writes belong to the Kafka Projector';
    END IF;
    IF committed_seq <> expected_seq THEN
        RAISE EXCEPTION 'A different storage instance advanced this Session; reopen before writing';
    END IF;

    SELECT retired_at INTO retired_at_seq
    FROM pi_durable.documents WHERE session_id = target_session AND id = target_document;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Unknown document: %', target_document USING ERRCODE='PMA02';
    END IF;
    IF retired_at_seq IS NOT NULL THEN
        RAISE EXCEPTION 'Document % is retired', target_document USING ERRCODE='PMA02';
    END IF;

    SELECT version INTO previous_version
    FROM pi_durable.document_revisions
    WHERE session_id = target_session AND document_id = target_document
    ORDER BY seq DESC LIMIT 1;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Document % delta has no base', target_document USING ERRCODE='PMA02';
    END IF;
    IF previous_version <> delta_version THEN
        RAISE EXCEPTION 'Document % version transition requires a base', target_document USING ERRCODE='PMA02';
    END IF;

    INSERT INTO pi_durable.document_revisions (session_id, document_id, seq, kind, version, content)
    VALUES (target_session, target_document, committed_seq, 'delta', delta_version, delta_content);

    UPDATE pi_durable.sessions
    SET next_id = greatest(next_id, candidate_next_id), next_seq = committed_seq + 1
    WHERE session_id = target_session;

    RETURN committed_seq;
END
$$;
