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
