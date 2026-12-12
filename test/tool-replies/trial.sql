CREATE SCHEMA result_trial;

CREATE TABLE result_trial.pending (
    session_id uuid NOT NULL,
    task_id bigint NOT NULL,
    operation_id uuid NOT NULL,
    result text NOT NULL,
    PRIMARY KEY (session_id,task_id,operation_id)
);

CREATE FUNCTION result_trial.accept(s uuid, t bigint, op uuid, issuing_epoch bigint, deadline timestamptz, body text, inline_notify boolean DEFAULT false)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    current_epoch bigint;
    current_op text;
    phase text;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    SELECT epoch INTO current_epoch FROM pma_platform.session_fencing WHERE session_id=s FOR UPDATE;
    IF NOT FOUND OR issuing_epoch>current_epoch THEN RETURN 'unrecognized'; END IF;
    SELECT status, record::json #>> '{memos,operation}' INTO phase,current_op
    FROM pi_durable.tasks WHERE session_id=s AND id=t AND kind='"pi.tool"';
    IF phase='terminal' THEN RETURN 'closed'; END IF;
    IF current_op IS DISTINCT FROM op::text AND
        (current_op IS NOT NULL OR issuing_epoch<>current_epoch OR NOT EXISTS (
            SELECT FROM pma_platform.turns WHERE session_id=s AND state='running'
        )) THEN RETURN 'unrecognized'; END IF;
    IF clock_timestamp()>=deadline AND NOT EXISTS(
        SELECT FROM result_trial.pending WHERE session_id=s AND task_id=t AND operation_id=op
    ) THEN RETURN 'late'; END IF;
    INSERT INTO result_trial.pending VALUES(s,t,op,body) ON CONFLICT DO NOTHING;
    IF FOUND THEN
        IF inline_notify THEN PERFORM pg_notify('result_trial',s::text); END IF;
        RETURN 'saved';
    END IF;
    IF EXISTS(SELECT FROM result_trial.pending WHERE session_id=s AND task_id=t AND operation_id=op AND result=body)
        THEN RETURN 'duplicate';
    END IF;
    RETURN 'conflict';
END $$;

CREATE FUNCTION result_trial.resolve(s uuid, t bigint, op uuid, deadline timestamptz)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE answer text;
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=s FOR UPDATE;
    SELECT result INTO answer FROM result_trial.pending WHERE session_id=s AND task_id=t AND operation_id=op;
    IF FOUND THEN RETURN answer; END IF;
    IF clock_timestamp()<deadline THEN RAISE EXCEPTION 'Deadline has not arrived'; END IF;
    RETURN NULL;
END $$;

CREATE FUNCTION result_trial.retire() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=NEW.session_id FOR UPDATE;
    DELETE FROM result_trial.pending WHERE session_id=NEW.session_id AND task_id=NEW.id;
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER trial_retire
AFTER INSERT OR UPDATE OF status ON pi_durable.tasks
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
WHEN (NEW.kind='"pi.tool"' AND NEW.status='terminal')
EXECUTE FUNCTION result_trial.retire();

CREATE FUNCTION result_trial.refence() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM result_trial.pending p WHERE p.session_id=NEW.session_id AND NOT EXISTS (
        SELECT 1 FROM pi_durable.tasks t WHERE t.session_id=p.session_id AND t.id=p.task_id
            AND t.kind='"pi.tool"' AND t.status<>'terminal'
            AND t.record::json #>> '{memos,operation}'=p.operation_id::text
    );
    RETURN NULL;
END $$;
CREATE TRIGGER trial_refence AFTER UPDATE OF epoch ON pma_platform.session_fencing
FOR EACH ROW WHEN (OLD.epoch_reserved AND NOT NEW.epoch_reserved AND NEW.epoch>OLD.epoch)
EXECUTE FUNCTION result_trial.refence();
