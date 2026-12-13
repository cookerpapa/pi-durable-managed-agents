CREATE OR REPLACE FUNCTION pma_platform.expire_turn_leases(batch_size integer)
RETURNS integer LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    locked uuid[];
    expired integer;
BEGIN
    PERFORM set_config('synchronous_commit', 'on', true);
    SELECT array_agg(session_id) INTO locked FROM (
        SELECT f.session_id
        FROM pma_platform.turns t JOIN pma_platform.session_fencing f USING (session_id)
        WHERE t.lease_id IS NOT NULL AND t.lease_until <= statement_timestamp() AND NOT f.epoch_reserved AND f.storage_binding LIKE 'kafka:%'
        ORDER BY t.lease_until, t.session_id
        FOR UPDATE OF f SKIP LOCKED LIMIT batch_size
    ) due;
    IF locked IS NULL THEN
        RETURN 0;
    END IF;

    -- Re-read the deadline after acquiring the same lock as renewals and claims.
    UPDATE pma_platform.session_fencing f
    SET epoch_reserved=true
    WHERE f.session_id=ANY(locked) AND NOT f.epoch_reserved AND f.storage_binding LIKE 'kafka:%' AND EXISTS (
        SELECT 1 FROM pma_platform.turns t WHERE t.session_id=f.session_id
          AND t.lease_id IS NOT NULL AND t.lease_until <= clock_timestamp()
    );
    GET DIAGNOSTICS expired = ROW_COUNT;
    RETURN expired;
END
$$;
