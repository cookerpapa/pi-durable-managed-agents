ALTER TABLE pma_platform.session_leases
    ADD COLUMN lease_id uuid,
    ADD COLUMN epoch_reserved boolean NOT NULL DEFAULT false,
    ADD COLUMN kafka_partition integer,
    ADD COLUMN kafka_offset bigint;

UPDATE pma_platform.turns SET state = 'completed' WHERE state = 'unanswered';
ALTER TABLE pma_platform.turns DROP CONSTRAINT turns_state_check;
ALTER TABLE pma_platform.turns ADD CONSTRAINT turns_state_check
    CHECK (state IN ('queued', 'running', 'completed'));

CREATE FUNCTION pma_platform.requeue_on_projected_fence()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    UPDATE pma_platform.session_leases
    SET epoch_reserved = false
    WHERE session_id = NEW.session_id AND epoch = NEW.projected_epoch AND epoch_reserved;
    IF FOUND THEN
        UPDATE pma_platform.turns SET state = 'queued'
        WHERE session_id = NEW.session_id AND state = 'running';
        PERFORM pg_notify('pma_turn_ready', '');
    END IF;
    RETURN NULL;
END
$$;
