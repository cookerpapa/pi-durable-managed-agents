ALTER TABLE pi_durable.sessions
    ADD COLUMN projected_epoch bigint CHECK (projected_epoch > 0),
    ADD COLUMN projected_open boolean NOT NULL DEFAULT false;

ALTER TABLE pi_durable.documents ADD COLUMN kafka_draft_start jsonb;

CREATE TABLE pi_durable.projection_offsets (
    topic text NOT NULL,
    partition integer NOT NULL CHECK (partition >= 0),
    next_offset bigint NOT NULL CHECK (next_offset >= 0),
    PRIMARY KEY (topic, partition)
);

CREATE OR REPLACE FUNCTION pma_platform.settle_on_terminal_input()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF current_setting('pma.projecting', true) IS DISTINCT FROM 'on' THEN
        PERFORM pma_platform.settle_idle_turn(NEW.session_id, NEW.conversation_id, false);
    END IF;
    RETURN NULL;
END
$$;
