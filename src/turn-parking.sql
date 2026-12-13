ALTER TABLE pma_platform.conversation_settings ADD COLUMN auto_wake_paused boolean NOT NULL DEFAULT false;
ALTER TABLE pma_platform.turns
    DROP CONSTRAINT turns_state_check,
    ADD CONSTRAINT turns_state_check CHECK (state IN ('queued','running','sleeping','completed')),
    ADD COLUMN wake_at timestamptz,
    ADD COLUMN stop_requested boolean NOT NULL DEFAULT false,
    ADD CHECK (state <> 'sleeping' OR lease_id IS NULL),
    ADD CHECK (state = 'sleeping' OR wake_at IS NULL);

DROP INDEX pma_platform.platform_turns_one_active;
CREATE UNIQUE INDEX platform_turns_one_active ON pma_platform.turns (session_id)
    WHERE state IN ('queued','running','sleeping');
CREATE INDEX platform_turns_due ON pma_platform.turns (wake_at,session_id)
    WHERE state='sleeping' AND wake_at IS NOT NULL;

CREATE FUNCTION pma_platform.park_turn(s uuid, generation bigint, owner uuid, due timestamptz)
RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing
      WHERE session_id=s AND epoch=generation AND NOT epoch_reserved FOR UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;
    UPDATE pma_platform.turns SET state='sleeping', lease_id=NULL, lease_until=NULL, wake_at=due
      WHERE session_id=s AND state='running' AND lease_id=owner AND lease_until>clock_timestamp()
        AND EXISTS (SELECT FROM pi_durable.tasks WHERE session_id=s AND status='sleeping');
    RETURN FOUND;
END
$$;

CREATE FUNCTION pma_platform.wake_due_turns(batch_size integer) RETURNS integer LANGUAGE plpgsql AS $$
DECLARE
    ids uuid[];
    affected integer;
BEGIN
    SELECT array_agg(session_id) INTO ids FROM (
        SELECT f.session_id FROM pma_platform.turns t JOIN pma_platform.session_fencing f USING (session_id)
        WHERE t.state='sleeping' AND t.wake_at<=statement_timestamp() AND NOT f.epoch_reserved
        ORDER BY t.wake_at,t.session_id FOR UPDATE OF f SKIP LOCKED LIMIT batch_size
    ) due;
    IF ids IS NULL THEN RETURN 0; END IF;
    UPDATE pma_platform.turns SET state='queued',wake_at=NULL
      WHERE session_id=ANY(ids) AND state='sleeping' AND wake_at<=clock_timestamp();
    GET DIAGNOSTICS affected=ROW_COUNT;
    IF affected>0 THEN PERFORM pg_notify('pma_turn_ready',''); END IF;
    RETURN affected;
END
$$;
