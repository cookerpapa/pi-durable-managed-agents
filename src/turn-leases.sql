ALTER TABLE pma_platform.session_leases RENAME TO session_fencing;
ALTER TABLE pma_platform.turns ADD COLUMN lease_id uuid, ADD COLUMN lease_until timestamptz;

-- A live lease may still be draining after its Turn completes.
WITH previous AS (
    SELECT DISTINCT ON (t.session_id) t.id, f.lease_id, f.lease_until
    FROM pma_platform.turns t JOIN pma_platform.session_fencing f USING (session_id)
    WHERE f.lease_id IS NOT NULL AND f.lease_until IS NOT NULL AND t.state IN ('running','completed')
    ORDER BY t.session_id,(t.state='running') DESC,t.created_at DESC,t.id
)
UPDATE pma_platform.turns t SET lease_id=p.lease_id, lease_until=p.lease_until FROM previous p WHERE t.id=p.id;

ALTER TABLE pma_platform.session_fencing DROP COLUMN lease_id, DROP COLUMN lease_until;
CREATE INDEX platform_session_fences_pending ON pma_platform.session_fencing (session_id) WHERE epoch_reserved;
ALTER TABLE pma_platform.turns ADD CHECK ((lease_id IS NULL) = (lease_until IS NULL));
CREATE UNIQUE INDEX platform_turns_one_lease ON pma_platform.turns (session_id) WHERE lease_id IS NOT NULL;
CREATE INDEX platform_turns_lease_expiry ON pma_platform.turns (lease_until,session_id) WHERE lease_id IS NOT NULL;

CREATE FUNCTION pma_platform.grant_turn_lease()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.lease_id := gen_random_uuid();
    NEW.lease_until := clock_timestamp() + current_setting('pma.lease_ms')::bigint * interval '1 millisecond';
    RETURN NEW;
END
$$;

CREATE TRIGGER grant_turn_lease
BEFORE UPDATE OF state ON pma_platform.turns FOR EACH ROW
WHEN (OLD.state = 'queued' AND NEW.state = 'running')
EXECUTE FUNCTION pma_platform.grant_turn_lease();

CREATE OR REPLACE FUNCTION pma_platform.requeue_on_projected_fence()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE pma_platform.session_fencing SET epoch_reserved = false
    WHERE session_id = NEW.session_id AND epoch = NEW.projected_epoch AND epoch_reserved;
    IF FOUND THEN
        UPDATE pma_platform.turns
        SET state = CASE WHEN state = 'running' THEN 'queued' ELSE state END, lease_id = NULL, lease_until = NULL
        WHERE session_id = NEW.session_id AND (state = 'running' OR lease_id IS NOT NULL);
        PERFORM pg_notify('pma_turn_ready', '');
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION pma_platform.expire_turn_leases(batch_size integer)
RETURNS integer LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    locked uuid[];
    expired integer;
BEGIN
    PERFORM set_config('synchronous_commit', 'on', true);
    SELECT array_agg(session_id) INTO locked FROM (
        SELECT f.session_id
        FROM pma_platform.turns t JOIN pma_platform.session_fencing f USING (session_id)
        WHERE t.lease_id IS NOT NULL AND t.lease_until <= statement_timestamp() AND NOT f.epoch_reserved
        ORDER BY t.lease_until, t.session_id
        FOR UPDATE OF f SKIP LOCKED LIMIT batch_size
    ) due;
    IF locked IS NULL THEN
        RETURN 0;
    END IF;

    -- Re-read the deadline after acquiring the same lock as renewals and claims.
    UPDATE pma_platform.session_fencing f
    SET epoch=f.epoch+1, epoch_reserved=true, kafka_partition=NULL, kafka_offset=NULL
    WHERE f.session_id=ANY(locked) AND EXISTS (
        SELECT 1 FROM pma_platform.turns t WHERE t.session_id=f.session_id
          AND t.lease_id IS NOT NULL AND t.lease_until <= clock_timestamp()
    );
    GET DIAGNOSTICS expired = ROW_COUNT;
    IF expired > 0 THEN
        PERFORM pg_notify('pma_fences_pending', '');
    END IF;
    RETURN expired;
END
$$;

CREATE FUNCTION pma_platform.turn_writer_is_live(target_session uuid, owner_lease uuid)
RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    current_epoch bigint;
    reserved boolean;
BEGIN
    SELECT epoch, epoch_reserved INTO current_epoch, reserved
    FROM pma_platform.session_fencing WHERE session_id=target_session FOR UPDATE;
    IF NOT FOUND OR reserved THEN
        RETURN false;
    END IF;
    IF owner_lease IS NULL THEN
        RETURN current_epoch=0;
    END IF;
    RETURN EXISTS (SELECT 1 FROM pma_platform.turns WHERE session_id=target_session
        AND lease_id=owner_lease AND lease_until>clock_timestamp());
END
$$;
