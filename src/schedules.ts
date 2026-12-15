import { randomUUID } from "node:crypto";
import type { Pool, PoolClient } from "pg";
import { afterTime, calendar, instant, ScheduleError, timezone } from "./schedule-time.ts";

export type Schedule = {
    id: string;
    name: string;
    message: string;
    mode: "steer" | "followUp";
    cron: string | null;
    timezone: string;
    nextFireAt: string | null;
    paused: boolean;
};

const fields = `id,name,message,mode,cron,timezone,next_fire_at AS "nextFireAt",paused`;
type Plan = Omit<Schedule, "nextFireAt"> & { nextFireAt: Date | null };

export async function schedules(db: PoolClient, session: string): Promise<Schedule[]> {
    const { rows } = await db.query<Plan>(
        `SELECT ${fields} FROM pma_platform.schedules WHERE session_id=$1 ORDER BY created_at,id`,
        [session],
    );
    return rows.map((row) => ({ ...row, nextFireAt: row.nextFireAt?.toISOString() ?? null }));
}

function text(value: unknown, max: number, field: string) {
    if (typeof value !== "string" || !value.trim() || value.length > max || value.includes("\0"))
        throw new ScheduleError("Invalid schedule " + field + ".");
    return value;
}

type Args = Record<string, unknown>;
function keys(input: Args, allowed: string) {
    if (Object.keys(input).some((k) => k !== "action" && !allowed.split(" ").includes(k)))
        throw new ScheduleError("Unexpected schedule argument. Only this Session can be targeted.");
}

// Both entry points take the Session lock before reading or changing its plans.
export async function manageSchedule(
    db: PoolClient,
    session: string,
    input: Args,
    now = Date.now(),
    id: string = randomUUID(),
    memoTime?: string,
) {
    const { action } = input;
    if (action === "list") {
        keys(input, "");
        return { schedules: await schedules(db, session) };
    }
    const create = action === "create";
    if (typeof action !== "string" || (!create && !["update", "pause", "resume", "delete"].includes(action)))
        throw new ScheduleError("Unknown schedule action.");
    const config = "message mode after at cron timezone";
    keys(input, create ? "name " + config : action === "update" ? "id name renameTo " + config : "id name");
    if (!create && (input.name === undefined) === (input.id === undefined))
        throw new ScheduleError("Supply either the schedule ID or its exact name.");
    const selector = input.name !== undefined ? text(input.name, 128, "name").trim() : undefined;
    if (
        input.id !== undefined &&
        (typeof input.id !== "string" || !/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(input.id))
    )
        throw new ScheduleError("Invalid schedule ID.");
    const all = await schedules(db, session);
    const old = create
        ? undefined
        : all.find((p) => (selector ? p.name === selector : p.id === String(input.id).toLowerCase()));
    if (!create && !old) throw new ScheduleError("Schedule not found.", 404);
    if (old && action === "delete") {
        await db.query("DELETE FROM pma_platform.schedules WHERE session_id=$1 AND id=$2", [session, old.id]);
        return { deleted: old.id, name: old.name };
    }
    if (input.renameTo !== undefined) text(input.renameTo, 128, "name");
    if (create && all.length >= 32) throw new ScheduleError("The Session already has 32 schedules.", 409);
    const name = text(input.renameTo ?? selector ?? old?.name, 128, "name").trim();
    if (all.some((p) => p.name === name && p.id !== old?.id))
        throw new ScheduleError("Schedule name already in use.", 409);
    const message = text(input.message === undefined ? old?.message : input.message, 16000, "message");
    const mode = input.mode === undefined ? (old?.mode ?? "followUp") : input.mode;
    if (mode !== "steer" && mode !== "followUp") throw new ScheduleError("Invalid delivery mode.");
    const count = ["cron", "at", "after"].filter((k) => input[k] !== undefined).length;
    if (create ? count !== 1 : count > 1) throw new ScheduleError("Specify exactly one of after, at or cron.");
    const cron = count ? (input.cron === undefined ? null : text(input.cron, 128, "cron").trim()) : old!.cron;
    const tz = timezone(
        input.timezone === undefined ? (old?.timezone ?? (cron ? undefined : "UTC")) : input.timezone,
    );
    const paused = action === "pause" || (action !== "resume" && !!old?.paused);
    let next = old?.nextFireAt ?? null;
    if (cron && (cron !== old?.cron || tz !== old?.timezone || (action === "resume" && old?.paused)))
        next = calendar(cron, tz, now).next.toISOString();
    else if (input.after !== undefined) next = memoTime ?? afterTime(input.after, now);
    else if (input.at !== undefined) next = instant(input.at, now);
    if (!next && (action === "pause" || action === "resume"))
        throw new ScheduleError("This one-time schedule already fired.", 409);
    const schedule = { id: old?.id ?? id, name, message, mode, cron, timezone: tz, nextFireAt: next, paused };
    await db.query(
        create
            ? `INSERT INTO pma_platform.schedules(session_id,id,name,message,mode,cron,timezone,next_fire_at,paused)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`
            : `UPDATE pma_platform.schedules SET name=$3,message=$4,mode=$5,cron=$6,timezone=$7,next_fire_at=$8,paused=$9
         WHERE session_id=$1 AND id=$2`,
        [session, schedule.id, name, message, mode, cron, tz, next, paused],
    );
    return { schedule };
}

export async function fireSchedules(pool: Pool, limit = 128) {
    const { rows } = await pool.query<{
        id: string;
        cron: string | null;
        timezone: string;
        next_fire_at: Date;
        now: Date;
    }>(
        `
        SELECT p.id,p.cron,p.timezone,p.next_fire_at,statement_timestamp() AS now
        FROM pma_platform.schedules p JOIN pma_platform.sessions s USING(session_id)
        WHERE NOT p.paused AND p.next_fire_at IS NOT NULL AND p.next_fire_at<=statement_timestamp()
            AND NOT pma_platform.edit_pending(p.session_id) AND pma_platform.available(s)
            AND (p.cron IS NOT NULL OR NOT pma_platform.schedule_busy(p.session_id,p.id))
        ORDER BY p.next_fire_at,p.id LIMIT $1
    `,
        [limit],
    );
    if (!rows.length) return 0;
    // Calculate dates before taking Session locks. PG matches the original rule and instant under lock.
    const timings = new Map<string, { next: Date; latest?: Date; previous: () => Date }>();
    const batch = rows.map(({ id, cron, timezone, next_fire_at: expected, now }) => {
        let due = expected,
            next: Date | null = null;
        if (cron) {
            const key = timezone + " " + cron;
            let times = timings.get(key);
            if (!times) {
                const rule = calendar(cron, timezone, now.getTime());
                times = { next: rule.next, previous: rule.latest };
                timings.set(key, times);
            }
            next = times.next;
            if (now.getTime() - expected.getTime() >= 300000) {
                const missed = (times.latest ??= times.previous());
                if (missed > due && missed <= now) due = missed;
            }
        }
        return { id, cron, timezone, expected, due: due.toISOString(), next_time: next };
    });
    const result = await pool.query<{ count: number }>(
        "SELECT pma_platform.send_occurrences($1::jsonb) AS count",
        [JSON.stringify(batch)],
    );
    return result.rows[0].count;
}
