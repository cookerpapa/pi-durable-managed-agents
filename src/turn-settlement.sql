CREATE OR REPLACE FUNCTION pma_platform.settle_session_turn(target_session uuid, empty_only boolean)
RETURNS boolean
LANGUAGE plpgsql
AS $$
DECLARE
    settled boolean;
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id = target_session FOR UPDATE;

    -- Only the owner, after draining its native writes, can return unadopted reservations.
    IF empty_only AND EXISTS (SELECT FROM pma_platform.turns
          WHERE session_id=target_session AND state='running' AND stop_requested)
       AND NOT EXISTS (SELECT FROM pi_durable.tasks WHERE session_id=target_session AND status<>'terminal') THEN
        UPDATE pma_platform.user_or_agent_messages
        SET state=CASE WHEN source='user' THEN 'withdrawn' ELSE 'pending' END
        WHERE session_id=target_session AND state='sending';
        empty_only := false;
    END IF;
    IF EXISTS (SELECT 1 FROM pi_durable.tasks
               WHERE session_id = target_session AND status IN ('pending','running','waiting','sleeping','completing'))
        OR EXISTS (SELECT 1 FROM pma_platform.user_or_agent_messages
                   WHERE session_id = target_session AND (state = 'sending' OR (empty_only AND state = 'pending'))) THEN
        RETURN false;
    END IF;

    UPDATE pma_platform.turns
    SET state = 'completed', finished_at = clock_timestamp(), lease_id = NULL, lease_until = NULL
    WHERE session_id = target_session AND (state = 'running' OR (empty_only AND state = 'queued' AND continued_from IS NULL));
    settled := FOUND;
    IF settled THEN
        DELETE FROM pma_platform.tool_operations o
        WHERE o.session_id=target_session AND o.state<>'pending' AND EXISTS (
            SELECT FROM pi_durable.tasks t WHERE t.session_id=target_session AND t.id=o.task_id
              AND t.kind='"pi.tool"' AND t.status='terminal'
        );
    END IF;
    IF pma_platform.open_next_turn(target_session) IS NOT NULL OR settled THEN
        PERFORM pg_notify('pma_turn_ready', 'session:' || target_session::text);
    END IF;
    RETURN settled;
END
$$;

CREATE OR REPLACE FUNCTION pma_platform.record_interruption()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE pma_platform.turns
    SET interrupted_submission_id=greatest(interrupted_submission_id,NEW.id)
    WHERE session_id=NEW.session_id AND state='running' AND stop_requested;
    RETURN NULL;
END
$$;
DROP TRIGGER IF EXISTS record_interruption ON pi_durable.submissions;
-- Pi serializes these flags canonically. Decoding the entire receipt can fail on a NUL in model error detail.
CREATE TRIGGER record_interruption AFTER INSERT OR UPDATE OF status ON pi_durable.submissions
FOR EACH ROW WHEN (NEW.conversation_id=1 AND NEW.status='unanswered'
    AND strpos(NEW.record,'"reason":"aborted"')>0 AND
    (strpos(NEW.record,'"type":"continue"')>0 OR
     (strpos(NEW.record,'"type":"input"')>0 AND strpos(NEW.record,'"entry":')>0)))
EXECUTE FUNCTION pma_platform.record_interruption();

-- Neutralize Unicode escapes in opaque error details before PG decodes the numeric field.
CREATE OR REPLACE FUNCTION pma_platform.mail_entry_id(receipt text) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT (replace(receipt, '\u', '\u005Cu')::json->>'entry')::bigint
$$;

CREATE OR REPLACE FUNCTION pma_platform.observe_mail_submission()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    message_id uuid;
    origin text;
    entry_id bigint;
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id = NEW.session_id FOR UPDATE;
    IF NEW.request_id LIKE '"platform-mail:%' THEN
        entry_id := pma_platform.mail_entry_id(NEW.record);
        UPDATE pma_platform.user_or_agent_messages
        SET state = CASE WHEN NEW.status='unanswered' AND entry_id IS NULL
                    AND strpos(NEW.record,'"reason":"aborted"')>0 AND source='user'
                    THEN 'withdrawn' ELSE 'handed_off' END
        WHERE id = split_part(NEW.request_id::jsonb #>> '{}', ':', 2)::uuid
          AND session_id = NEW.session_id AND state IN ('pending','sending')
        RETURNING id,source INTO message_id,origin;
        IF FOUND AND origin='user' AND entry_id IS NOT NULL THEN
            PERFORM pg_notify('pma_mail_read',json_build_object(
                'sessionId',NEW.session_id,'messageId',message_id,'entryId',entry_id)::text);
        END IF;
    END IF;
    IF NEW.status IN ('done','unanswered')
       AND EXISTS (SELECT FROM pma_platform.turns WHERE session_id=NEW.session_id AND state='running') THEN
        PERFORM pma_platform.settle_session_turn(NEW.session_id, false);
    END IF;
    RETURN NULL;
END
$$;

DROP TRIGGER IF EXISTS settle_on_terminal_input ON pi_durable.submissions;
DROP TRIGGER IF EXISTS observe_mail_submission ON pi_durable.submissions;
CREATE CONSTRAINT TRIGGER observe_mail_submission
AFTER INSERT OR UPDATE OF status ON pi_durable.submissions
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW
WHEN (NEW.conversation_id=1 AND NEW.status <> 'queued' AND NEW.request_id ~ '^"platform-(mail|continue):[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"$')
EXECUTE FUNCTION pma_platform.observe_mail_submission();

CREATE OR REPLACE FUNCTION pma_platform.settle_on_terminal_task()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF EXISTS (SELECT FROM pma_platform.turns WHERE session_id=NEW.session_id AND state='running') THEN
        PERFORM pma_platform.settle_session_turn(NEW.session_id, false);
    END IF;
    RETURN NULL;
END
$$;

DROP TRIGGER IF EXISTS settle_on_terminal_generation ON pi_durable.tasks;
DROP FUNCTION IF EXISTS pma_platform.settle_on_terminal_generation();
DROP TRIGGER IF EXISTS settle_on_terminal_task ON pi_durable.tasks;
-- The final receipt drives settlement while an adopted platform input is outstanding.
-- Later after-run work and background Tasks still get their own terminal check.
CREATE OR REPLACE FUNCTION pma_platform.awaiting_run_receipt(s uuid) RETURNS boolean
LANGUAGE sql VOLATILE AS $$
    SELECT EXISTS (
        SELECT FROM pma_platform.user_or_agent_messages WHERE session_id=s AND state='sending'
    ) OR EXISTS (
        SELECT FROM pi_durable.submissions WHERE session_id=s AND conversation_id=1 AND status='placed'
          AND request_id ~ '^"platform-(mail|continue):[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"$'
    )
$$;
CREATE CONSTRAINT TRIGGER settle_on_terminal_task
AFTER INSERT OR UPDATE OF status ON pi_durable.tasks
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW
WHEN (NEW.status = 'terminal' AND NEW.kind <> '"pi.tool"' AND
      (NEW.kind <> '"pi.generation"' OR NEW.conversation_id<>1 OR NOT pma_platform.awaiting_run_receipt(NEW.session_id)))
EXECUTE FUNCTION pma_platform.settle_on_terminal_task();

DROP FUNCTION IF EXISTS pma_platform.settle_on_terminal_input();
DROP FUNCTION IF EXISTS pma_platform.settle_idle_turn(uuid, bigint);
DROP FUNCTION IF EXISTS pma_platform.settle_idle_turn(uuid, bigint, boolean);
