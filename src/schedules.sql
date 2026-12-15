CREATE TABLE pma_platform.schedules (
    id uuid PRIMARY KEY,
    session_id uuid NOT NULL REFERENCES pma_platform.sessions(session_id) ON DELETE CASCADE,
    name text NOT NULL CHECK (length(name) BETWEEN 1 AND 128),
    message text NOT NULL CHECK (length(message) BETWEEN 1 AND 16000),
    mode text NOT NULL CHECK (mode IN ('steer','followUp')),
    cron text,
    timezone text NOT NULL,
    next_fire_at timestamptz(3),
    paused boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (session_id,name)
);
CREATE INDEX schedules_due ON pma_platform.schedules(next_fire_at,id)
    WHERE NOT paused AND next_fire_at IS NOT NULL;

CREATE FUNCTION pma_platform.schedule_busy(s uuid, plan uuid)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT FROM (
            SELECT id,state,content IS NOT NULL AS retained
            FROM pma_platform.user_or_agent_messages
            WHERE session_id=s AND source='schedule' AND sender_id=plan::text
            ORDER BY request_key DESC LIMIT 1
        ) m LEFT JOIN pi_durable.submissions r ON r.session_id=s AND r.conversation_id=1
            AND r.request_id=to_json('platform-mail:'||m.id::text)::text
        WHERE m.retained AND m.state<>'withdrawn' AND (r.status IS NULL OR r.status NOT IN ('done','unanswered'))
    )
$$;

CREATE FUNCTION pma_platform.send_occurrences(batch jsonb)
RETURNS integer LANGUAGE plpgsql AS $$
DECLARE
    p record;
    body text;
    advanced integer := 0;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    FOR p IN SELECT s.*,b.due,b.next_time
        FROM jsonb_to_recordset(batch) b(id uuid,due text,next_time timestamptz,
            expected timestamptz,cron text,timezone text)
        JOIN pma_platform.schedules s ON s.id=b.id
        JOIN pma_platform.session_fencing f ON f.session_id=s.session_id
        WHERE NOT s.paused AND s.next_fire_at=b.expected AND s.timezone=b.timezone
          AND s.cron IS NOT DISTINCT FROM b.cron AND s.next_fire_at<=b.due::timestamptz
          AND b.due::timestamptz<=statement_timestamp() AND f.retired_at IS NULL
        ORDER BY s.next_fire_at,s.id FOR UPDATE OF f,s SKIP LOCKED
    LOOP
        IF pma_platform.edit_pending(p.session_id)
           OR NOT EXISTS (SELECT FROM pma_platform.sessions a WHERE a.session_id=p.session_id AND pma_platform.available(a))
        THEN CONTINUE; END IF;
        IF NOT pma_platform.schedule_busy(p.session_id,p.id) THEN
            body := json_build_object('message',p.message,'schedule',
                json_build_object('name',p.name,'scheduledAt',p.due,'timezone',p.timezone))::text;
            PERFORM pma_platform.accept_mail(p.session_id,'schedule',p.id::text,p.due,p.mode,body,gen_random_uuid());
            PERFORM pg_notify('pma_turn_ready',json_build_array(json_build_array(p.session_id,1))::text);
            IF EXISTS (SELECT FROM pma_platform.sessions WHERE session_id=p.session_id AND auto_wake_paused) THEN
                PERFORM pg_notify('pma_session_changed',p.session_id::text);
            END IF;
        ELSIF p.cron IS NULL THEN
            CONTINUE;
        END IF;
        UPDATE pma_platform.schedules SET next_fire_at=p.next_time WHERE id=p.id;
        advanced := advanced+1;
    END LOOP;
    RETURN advanced;
END $$;
REVOKE ALL ON FUNCTION pma_platform.send_occurrences(jsonb) FROM PUBLIC;

CREATE FUNCTION pma_platform.schedule_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('pma_schedule_changed',coalesce(NEW.session_id,OLD.session_id)::text);
    RETURN NULL;
END $$;
CREATE TRIGGER schedule_changed AFTER INSERT OR UPDATE OR DELETE ON pma_platform.schedules
FOR EACH ROW EXECUTE FUNCTION pma_platform.schedule_changed();
