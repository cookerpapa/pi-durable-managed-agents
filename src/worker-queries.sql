CREATE OR REPLACE FUNCTION pma_platform.reserve_mail(s uuid, boundary text, owner uuid)
RETURNS SETOF pma_platform.user_or_agent_messages LANGUAGE plpgsql AS $$
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    IF NOT pma_platform.turn_writer_is_live(s,owner) THEN
        RAISE EXCEPTION 'Lease lost' USING ERRCODE='PMA97';
    END IF;
    IF EXISTS (SELECT FROM pma_platform.turns WHERE session_id=s AND state='running' AND stop_requested)
        THEN RETURN; END IF;
    IF boundary IN ('start','recover') THEN
        RETURN QUERY SELECT * FROM pma_platform.user_or_agent_messages WHERE session_id=s AND state='sending';
        IF FOUND OR boundary='recover' THEN RETURN; END IF;
        boundary:='idle';
    END IF;
    RETURN QUERY WITH selected AS MATERIALIZED (
        SELECT id FROM pma_platform.user_or_agent_messages
        WHERE session_id=s AND state='pending' AND (
            boundary='idle' OR mode='steer' OR (boundary='yield' AND id=(
                SELECT id FROM pma_platform.user_or_agent_messages
                WHERE session_id=s AND state='pending' AND mode='followUp' ORDER BY position LIMIT 1)))
        ORDER BY position LIMIT CASE WHEN boundary='idle' THEN 1 END
    ) UPDATE pma_platform.user_or_agent_messages SET state='sending'
      WHERE session_id=s AND id IN (SELECT id FROM selected) RETURNING *;
END $$;

CREATE OR REPLACE FUNCTION pma_platform.renew_worker_leases(
    ids uuid[], owners uuid[], generations bigint[], refresh boolean[], managed boolean[], binding text, ms bigint
) RETURNS TABLE(slot bigint, must_stop boolean, next_seq bigint, busy boolean)
LANGUAGE plpgsql AS $$
DECLARE
    locked bigint[];
    r record;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    -- Bound all three lookups even when statistics predate a burst of claims.
    SELECT array_agg(i) INTO locked FROM (
        SELECT q.i FROM unnest(ids,owners,generations) WITH ORDINALITY q(s,l,g,i)
        JOIN pma_platform.session_fencing f ON (f.session_id,f.epoch)=(q.s,q.g)
        JOIN pma_platform.turns t ON (t.session_id,t.lease_id)=(q.s,q.l)
        WHERE f.storage_binding=binding AND NOT f.epoch_reserved AND f.retired_at IS NULL
          AND t.session_id=ANY(ids) AND t.state='running' AND t.lease_until>clock_timestamp()
        ORDER BY f.session_id
        FOR NO KEY UPDATE OF f SKIP LOCKED
        FOR UPDATE OF t SKIP LOCKED
    ) acquired;
    FOR r IN
        UPDATE pma_platform.turns t SET lease_until=clock_timestamp()+ms*interval '1 millisecond'
        FROM unnest(ids,owners,refresh,managed) WITH ORDINALITY q(s,l,wants_seq,requires_access,i)
        WHERE (t.session_id,t.lease_id)=(q.s,q.l) AND q.i=ANY(locked)
          AND t.session_id=ANY(ids) AND t.state='running' AND t.lease_until>clock_timestamp()
        RETURNING t.session_id,t.id,q.i,t.stop_requested,
            NOT q.requires_access OR EXISTS(SELECT FROM pma_platform.sessions a WHERE a.session_id=t.session_id AND pma_platform.available(a)) AS allowed,
            CASE WHEN q.wants_seq THEN (SELECT h.next_seq FROM pi_durable.sessions h WHERE h.session_id=t.session_id) END AS seq
    LOOP
        IF NOT r.allowed AND NOT r.stop_requested THEN
            PERFORM pma_platform.request_turn_stop(r.session_id,r.id);
        END IF;
        RETURN QUERY SELECT r.i,r.stop_requested OR NOT r.allowed,r.seq,false;
    END LOOP;
    -- Only still-plausible owners skipped due to a lock may retry under their old local deadline.
    IF coalesce(cardinality(locked),0)<cardinality(ids) THEN
        RETURN QUERY SELECT q.i,false,NULL::bigint,true
        FROM unnest(ids,owners,generations) WITH ORDINALITY q(s,l,g,i)
        JOIN pma_platform.session_fencing f ON (f.session_id,f.epoch)=(q.s,q.g)
        JOIN pma_platform.turns t ON (t.session_id,t.lease_id)=(q.s,q.l)
        WHERE (locked IS NULL OR q.i<>ALL(locked))
          AND f.storage_binding=binding AND NOT f.epoch_reserved AND f.retired_at IS NULL
          AND t.session_id=ANY(ids) AND t.state='running' AND t.lease_until>clock_timestamp();
    END IF;
END $$;
