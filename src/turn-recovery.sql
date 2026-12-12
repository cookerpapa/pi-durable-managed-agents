ALTER TABLE pma_platform.session_leases
    ADD COLUMN lease_id uuid,
    ADD COLUMN epoch_reserved boolean NOT NULL DEFAULT false,
    ADD COLUMN kafka_partition integer;

UPDATE pma_platform.turns SET state = 'completed' WHERE state = 'unanswered';
ALTER TABLE pma_platform.turns DROP CONSTRAINT turns_state_check;
ALTER TABLE pma_platform.turns ADD CONSTRAINT turns_state_check
    CHECK (state IN ('queued', 'running', 'completed'));
