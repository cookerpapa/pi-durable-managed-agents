CREATE OR REPLACE FUNCTION pma_platform.requeue_on_projected_fence()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE pma_platform.turns
    SET state = CASE WHEN state = 'running' THEN 'queued' ELSE state END, lease_id = NULL, lease_until = NULL
    WHERE session_id = NEW.session_id AND (state = 'running' OR lease_id IS NOT NULL);
    PERFORM pg_notify('pma_turn_ready', '');
    RETURN NULL;
END
$$;

CREATE CONSTRAINT TRIGGER requeue_on_projected_fence
AFTER UPDATE OF epoch ON pma_platform.session_fencing
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW WHEN (OLD.epoch_reserved AND NOT NEW.epoch_reserved AND NEW.epoch > OLD.epoch)
EXECUTE FUNCTION pma_platform.requeue_on_projected_fence();
