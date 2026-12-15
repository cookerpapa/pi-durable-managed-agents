import { randomUUID as uuid } from "node:crypto";
import { Pool } from "pg";
import { beforeEach, afterEach, describe, it, expect } from "vitest";
import {
    migratePostgres,
    PlatformMailbox,
    PlatformTurns,
    SessionLeases,
    agentControl,
    historyVersion,
    changeHistory,
} from "../src/index.ts";
import { inTransaction } from "../src/postgres.ts";
import { afterTime, calendar, instant, timezone } from "../src/schedule-time.ts";
import { fireSchedules, manageSchedule } from "../src/schedules.ts";
import { commandHash } from "../src/tool-executor.ts";
import type { TaskId } from "@earendil-works/pi-durable";

const url = process.env.PMA_TEST_DATABASE_URL;
const noon = Date.parse("2026-12-15T04:00:00Z");
const daily = {
    action: "create",
    name: "日报",
    message: "查看进展",
    cron: "0 12 * * *",
    timezone: "Asia/Shanghai",
};
const ago = () => Date.now() - 5 * 86400000;
it("uses local calendar time, catches up at most once and enforces the minimum interval", () => {
    expect(afterTime("30m", noon)).toBe("2026-12-15T04:30:00.000Z");
    expect(instant("2026-12-15T12:30+08:00", noon)).toBe(afterTime("30m", noon));
    expect(calendar(daily.cron, daily.timezone, noon).latest().getTime()).toBe(noon);
    expect(
        calendar(daily.cron, daily.timezone, noon - 1)
            .latest()
            .getTime(),
    ).toBe(noon - 86400000);
    expect(
        calendar("0 9 * * 1-5", "America/New_York", Date.parse("2026-03-06T14:00:00Z")).next.toISOString(),
    ).toBe("2026-03-09T13:00:00.000Z");
    for (const expr of ["* * * * *", "59,0 * * * *", "*/3 * * * *", "60 0 * * *", "0 0 31 2 *", "0 0 0 * * *"])
        expect(() => calendar(expr, "UTC", noon)).toThrow();
    expect(() => timezone("Bogus/Timezone")).toThrow();
    for (const bad of ["2026-12-17T00:00", "2027-02-30T00:00:00Z", "2026-12-12T00:00:00Z"])
        expect(() => instant(bad, noon)).toThrow();
});

describe.skipIf(!url)("schedule delivery", () => {
    let pool: Pool, admin: Pool, db: string, s: string, turns: PlatformTurns, mail: PlatformMailbox;
    const change = (args: Record<string, unknown>, now = Date.now()) =>
        inTransaction(pool, "write", async (c) => {
            await c.query("SELECT FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [s]);
            return manageSchedule(c, s, args, now);
        });
    const due = () =>
        pool.query(
            "UPDATE pma_platform.schedules SET next_fire_at=now()-interval '5 days' WHERE session_id=$1",
            [s],
        );
    const inbox = async () =>
        (
            await pool.query(
                `SELECT id, sender_id,mode,state,request_key,content::jsonb AS body
        FROM pma_platform.user_or_agent_messages WHERE session_id=$1 AND source='schedule' ORDER BY position`,
                [s],
            )
        ).rows;
    beforeEach(async () => {
        admin = new Pool({ connectionString: url });
        db = "plans_" + uuid().replaceAll("-", "");
        await admin.query("CREATE DATABASE " + db);
        const uri = new URL(url!);
        uri.pathname = "/" + db;
        pool = new Pool({ connectionString: uri.toString() });
        await migratePostgres(pool);
        s = uuid();
        turns = new PlatformTurns(pool);
        mail = new PlatformMailbox(pool);
        await turns.configure({ sessionId: s }, { model: { provider: "pma-test", modelId: "faux-1" } });
    });
    afterEach(async () => {
        await pool.end();
        await admin.query("DROP DATABASE " + db);
        await admin.end();
    });

    it("coalesces missed occurrences and competing timers and releases only on done or unanswered", async () => {
        const plan = (await change(daily, ago())).schedule!;
        expect(
            (await Promise.all(Array.from({ length: 6 }, () => fireSchedules(pool)))).reduce((a, b) => a + b),
        ).toBe(1);
        const [m] = await inbox();
        expect(m).toMatchObject({
            sender_id: plan.id,
            mode: "followUp",
            state: "pending",
            body: {
                message: "查看进展",
                schedule: { name: "日报", timezone: daily.timezone, scheduledAt: m.request_key },
            },
        });
        expect(Date.parse(m.request_key)).toBeGreaterThan(Date.now() - 86401000);
        expect(await turns.active(s)).toMatchObject({ state: "queued" });
        await pool.query(
            "UPDATE pma_platform.user_or_agent_messages SET request_key='2020-01-01T04:00:00.000Z'",
        );
        const skip = async () => {
            await due();
            expect(await fireSchedules(pool)).toBe(1);
            expect(await fireSchedules(pool)).toBe(0);
            expect(await inbox()).toHaveLength(1);
        };
        await skip();
        await pool.query("UPDATE pma_platform.user_or_agent_messages SET state='sending'");
        await skip();
        await pool.query(`INSERT INTO pi_durable.submissions VALUES($1,7,1,$2,'placed','{"entry":6}')`, [
            s,
            JSON.stringify("platform-mail:" + m.id),
        ]);
        expect((await inbox())[0].state).toBe("handed_off");
        await skip();
        await pool.query("UPDATE pi_durable.submissions SET status='done'");
        await due();
        await fireSchedules(pool);
        expect(await inbox()).toHaveLength(2);
        const last = (await inbox())[1];
        await pool.query(
            "UPDATE pma_platform.user_or_agent_messages SET request_key='2020-01-02T04:00:00.000Z' WHERE id=$1",
            [last.id],
        );
        await pool.query(`INSERT INTO pi_durable.submissions VALUES($1,9,1,$2,'unanswered','{}')`, [
            s,
            JSON.stringify("platform-mail:" + last.id),
        ]);
        await due();
        await fireSchedules(pool);
        expect(await inbox()).toHaveLength(3);
        expect((await pool.query("SELECT FROM pma_platform.turns")).rowCount).toBe(1);
    });
    it("ignores stale calculations after a pause or rule change, and enforces the Session quota", async () => {
        const p = (await change(daily, ago())).schedule!;
        const stale = () =>
            pool.query("SELECT pma_platform.send_occurrences($1) AS count", [
                JSON.stringify([
                    {
                        id: p.id,
                        due: p.nextFireAt,
                        expected: p.nextFireAt,
                        cron: p.cron,
                        timezone: p.timezone,
                        next_time: new Date(),
                    },
                ]),
            ]);
        await change({ action: "pause", id: p.id });
        expect((await stale()).rows[0].count).toBe(0);
        await change({ action: "resume", name: p.name });
        await change({ action: "update", id: p.id, cron: "0 15 * * *" });
        expect((await stale()).rows[0].count).toBe(0);
        expect(await inbox()).toHaveLength(0);
        await Promise.all(
            Array.from({ length: 31 }, (_, i) =>
                change({ action: "create", name: "reminder" + i, message: "ping", after: "1h" }),
            ),
        );
        await expect(change({ ...daily, name: "33" })).rejects.toMatchObject({ status: 409 });
        expect((await change({ action: "list" })).schedules).toHaveLength(32);
        await expect(change({ ...daily, name: "X", after: "30m" })).rejects.toThrow();
    });

    it("rolls back the letter and Turn if advancing the schedule fails", async () => {
        await change({ action: "create", name: "once", message: "one", after: "1m" }, ago());
        await pool.query(`CREATE FUNCTION fail_plan() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'injected failure'; END $$;
            CREATE TRIGGER fail_plan BEFORE UPDATE ON pma_platform.schedules FOR EACH ROW EXECUTE FUNCTION fail_plan()`);
        await expect(fireSchedules(pool)).rejects.toThrow("injected failure");
        expect(await inbox()).toEqual([]);
        expect(await turns.active(s)).toBeUndefined();
        await pool.query("DROP TRIGGER fail_plan ON pma_platform.schedules");
        expect(await fireSchedules(pool)).toBe(1);
        expect(await fireSchedules(pool)).toBe(0);
        expect(await inbox()).toHaveLength(1);
    });
    it("honours a stopped Session, preserves a delivered plan snapshot and never wakes on plan deletion", async () => {
        const sessionId = s;
        await mail.accept(
            { sessionId },
            { source: "user", senderId: "u", mode: "steer", requestKey: "u", content: "start" },
        );
        const turn = (await turns.active(s))!;
        await turns.requestStop(s, turn.id);
        await change({ ...daily, mode: "steer" }, ago());
        await fireSchedules(pool);
        await change({ action: "update", name: "日报", renameTo: "改名", message: "other" });
        await change({ action: "delete", name: "改名" });
        expect(await turns.active(s)).toBeUndefined();
        expect(await turns.continuationOffer(s)).toMatchObject({ action: "mail" });
        await turns.continueAfterStop(s, turn.id);
        const lease = (await new SessionLeases(pool, 30000).claimNext())!;
        const [letter] = await mail.reserveSession(s, lease, false);
        expect(letter).toMatchObject({ mode: "steer", content: "查看进展", schedule: { name: "日报" } });
    });
    it("pauses plans, resumes future cycles, preserves names per Session and removes plans on retirement", async () => {
        const plan = (await change(daily, ago())).schedule!;
        await expect(change(daily)).rejects.toMatchObject({ status: 409 });
        await change({ action: "pause", id: plan.id });
        expect(await fireSchedules(pool)).toBe(0);
        const edited = (await change({ action: "update", name: plan.name, cron: "0 9 * * 1-5" })).schedule!;
        expect(edited).toMatchObject({ id: plan.id, paused: true, timezone: daily.timezone });
        await due();
        const next = (await change({ action: "resume", name: plan.name })).schedule!;
        expect(Date.parse(next.nextFireAt!)).toBeGreaterThan(Date.now());
        await changeHistory(pool, s, {
            kind: "delete",
            version: (await historyVersion(pool, s))!,
            requestId: uuid(),
        });
        expect((await pool.query("SELECT FROM pma_platform.schedules")).rowCount).toBe(0);
    });
    it.each(["stop", "lease", "fence"])("refuses a stale agent mutation after %s", async (reason) => {
        await mail.accept(
            { sessionId: s },
            { source: "user", senderId: "u", mode: "steer", requestKey: "u", content: "job" },
        );
        const leases = new SessionLeases(pool, 30000, undefined, "test");
        const lease = (await leases.claimNext())!;
        if (reason === "stop") await turns.requestStop(s, lease.turn.id);
        if (reason === "lease") await leases.expire(lease);
        if (reason === "fence") await pool.query("UPDATE pma_platform.session_fencing SET epoch_reserved=true");
        const control = agentControl(pool, lease);
        const op = {
            tool: "schedule" as const,
            id: uuid(),
            deadline: Date.now() + 60000,
            epoch: lease.epoch,
            commandHash: commandHash({ name: "schedule", arguments: daily }),
        };
        await expect(control.submit(16 as TaskId, op, daily)).resolves.toEqual({
            decision: reason === "stop" ? "stopped" : "fenced",
        });
        await expect(control.plans()).rejects.toThrow("unavailable");
        expect((await pool.query("SELECT FROM pma_platform.schedules")).rowCount).toBe(0);
    });
});
