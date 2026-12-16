CREATE OR REPLACE FUNCTION pma_platform.claim_turns(
    capacity integer, excluded uuid[], preferred uuid, binding text, lease_ms bigint
) RETURNS TABLE(
    id uuid, session_id uuid, state text, workspace_snapshot jsonb, stop_requested boolean,
    continued_from uuid, wake_at timestamptz, epoch bigint, lease_id uuid,
    projected_next_seq bigint, tenant_id uuid, assigned_user_id uuid, agent_path text
) LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    kafka boolean := binding <> 'postgres';
    chosen uuid[] := '{}';
    candidate record;
    wanted uuid;
BEGIN
    IF capacity IS NULL OR capacity NOT BETWEEN 1 AND 128 OR lease_ms IS NULL OR lease_ms < 1
       OR binding IS NULL OR (kafka AND binding NOT LIKE 'kafka:_%') THEN
        RAISE EXCEPTION 'Invalid Turn claim';
    END IF;
    PERFORM set_config('synchronous_commit','on',true);
    PERFORM set_config('lock_timeout','10s',true);
    PERFORM set_config('pma.lease_ms',lease_ms::text,true);

    -- Lock both rows before counting the claim. A competing claimant may commit during the scan.
    FOR pass IN (CASE WHEN preferred IS NULL THEN 2 ELSE 1 END)..2 LOOP
        wanted := CASE WHEN pass=1 THEN preferred END;
        FOR candidate IN
            SELECT t.session_id FROM pma_platform.turns t
            JOIN pma_platform.session_fencing f ON f.session_id=t.session_id
            WHERE (t.state='queued' OR (NOT kafka AND t.state='running'
                   AND (t.lease_id IS NULL OR t.lease_until<=statement_timestamp())))
              AND (wanted IS NULL OR t.session_id=wanted)
              AND t.session_id<>ALL(excluded || chosen)
              AND f.retired_at IS NULL AND NOT f.epoch_reserved
              AND (f.storage_binding IS NULL OR f.storage_binding=binding)
              AND (CASE WHEN kafka THEN f.epoch>0 ELSE f.kafka_partition IS NULL END)
              AND NOT EXISTS (
                  SELECT FROM pma_platform.turns held WHERE held.session_id=f.session_id
                  AND held.lease_id IS NOT NULL AND (kafka OR held.lease_until>clock_timestamp()))
            ORDER BY t.created_at,t.session_id
            FOR UPDATE OF f,t SKIP LOCKED LIMIT capacity-cardinality(chosen)
        LOOP
            chosen := array_append(chosen,candidate.session_id);
        END LOOP;
        EXIT WHEN cardinality(chosen)=capacity;
    END LOOP;
    IF cardinality(chosen)=0 THEN RETURN; END IF;

    IF kafka THEN
        INSERT INTO pi_durable.sessions(session_id)
        SELECT s FROM unnest(chosen) s
        WHERE NOT EXISTS (SELECT FROM pi_durable.sessions h WHERE h.session_id=s)
        ON CONFLICT DO NOTHING;
    ELSE
        -- Recheck after acquiring the Session locks, including a renewal that beat this claim.
        chosen := ARRAY(
            SELECT s FROM unnest(chosen) WITH ORDINALITY q(s,pos)
            WHERE NOT EXISTS (SELECT FROM pma_platform.turns held WHERE held.session_id=s
                              AND held.lease_id IS NOT NULL AND held.lease_until>clock_timestamp())
            ORDER BY pos
        );
        UPDATE pma_platform.session_fencing f SET epoch=f.epoch+1
        WHERE f.session_id=ANY(chosen) AND (f.epoch=0 OR EXISTS (
            SELECT FROM pma_platform.turns t WHERE t.session_id=f.session_id AND t.state='running'));
        UPDATE pma_platform.turns t SET lease_id=NULL,lease_until=NULL,
            state=CASE WHEN t.state='running' THEN 'queued' ELSE t.state END
        WHERE t.session_id=ANY(chosen) AND ((t.lease_id IS NOT NULL AND t.lease_until<=clock_timestamp())
            OR (t.lease_id IS NULL AND t.state='running'));
    END IF;
    UPDATE pma_platform.session_fencing f SET storage_binding=binding
        WHERE f.session_id=ANY(chosen) AND f.storage_binding IS NULL;

    FOR candidate IN
        WITH eligible AS MATERIALIZED (
            SELECT t.id,q.pos,f.epoch,h.next_seq,a.tenant_id,a.assigned_user_id,pma_platform.available(a) AS allowed
            FROM unnest(chosen) WITH ORDINALITY q(s,pos)
            JOIN pma_platform.session_fencing f ON f.session_id=q.s
            JOIN pma_platform.turns t ON t.session_id=q.s AND t.state='queued'
            LEFT JOIN pi_durable.sessions h ON h.session_id=q.s
            LEFT JOIN pma_platform.sessions a ON a.session_id=q.s
            WHERE f.storage_binding=binding AND f.retired_at IS NULL AND NOT f.epoch_reserved
              AND (CASE WHEN kafka THEN f.epoch>0 ELSE f.kafka_partition IS NULL END)
              AND NOT EXISTS (SELECT FROM pma_platform.turns held WHERE held.session_id=q.s AND held.lease_id IS NOT NULL)
        ), started AS (
            UPDATE pma_platform.turns t SET state='running' FROM eligible e WHERE t.id=e.id
            RETURNING t.*,e.pos,e.epoch,e.next_seq,e.tenant_id,e.assigned_user_id,e.allowed
        ) SELECT * FROM started ORDER BY pos
    LOOP
        IF candidate.tenant_id IS NOT NULL AND NOT candidate.allowed AND NOT candidate.stop_requested THEN
            PERFORM pma_platform.request_turn_stop(candidate.session_id,candidate.id);
            candidate.stop_requested := true;
        END IF;
        RETURN QUERY SELECT candidate.id,candidate.session_id,candidate.state,candidate.workspace_snapshot,
            candidate.stop_requested,candidate.continued_from,candidate.wake_at,candidate.epoch,candidate.lease_id,
            candidate.next_seq,candidate.tenant_id,candidate.assigned_user_id,pma_platform.agent_path(candidate.session_id);
    END LOOP;
END $$;
