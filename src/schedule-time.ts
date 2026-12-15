import { CronExpressionParser } from "cron-parser";

export class ScheduleError extends Error {
    readonly status: number;
    constructor(message: string, status = 400) {
        super(message);
        this.status = status;
    }
}

export function timezone(value: unknown) {
    if (typeof value === "string" && /^[a-zA-Z][\w+./-]{0,95}$/.test(value)) {
        try {
            return new Intl.DateTimeFormat("en", { timeZone: value }).resolvedOptions().timeZone;
        } catch {}
    }
    throw new ScheduleError("Use a valid IANA time zone, e.g. Asia/Shanghai.");
}

export function afterTime(after: unknown, now: number) {
    const match = typeof after === "string" && /^([1-9]\d{0,5})(m|h|d)$/.exec(after);
    if (!match) throw new ScheduleError("Use a positive duration such as 30m, 2h or 1d.");
    const minutes = Number(match[1]) * (match[2] === "d" ? 1440 : match[2] === "h" ? 60 : 1);
    return new Date(now + minutes * 60_000).toISOString();
}

export function instant(value: unknown, now: number) {
    const match =
        typeof value === "string" &&
        /^(\d{4}-\d{2}-\d{2})T(?:[01]\d|2[0-3]):[0-5]\d(?::[0-5]\d(?:\.\d{1,3})?)?(?:Z|[+-](?:0\d|1[0-4]):[0-5]\d)$/.exec(
            value,
        );
    if (
        typeof value === "string" &&
        match &&
        Date.parse(value) > now &&
        new Date(match[1]).toISOString().slice(0, 10) === match[1]
    )
        return new Date(value).toISOString();
    throw new ScheduleError("Use a future ISO time with Z or an explicit UTC offset.");
}

export function calendar(expression: string, tz: string, now: number) {
    const parts = expression.trim().split(/\s+/);
    if (expression.length > 128 || parts.length !== 5 || !parts.every((p) => /^[\d,*/-]+$/.test(p)))
        throw new ScheduleError("Use five numeric cron fields, e.g. 0 9 * * 1-5.");
    try {
        const iterator = CronExpressionParser.parse(expression, { tz, currentDate: new Date(now) });
        const m = iterator.fields.minute.values;
        const h = iterator.fields.hour.values;
        if (
            m.some((v, i) => i > 0 && v - m[i - 1] < 5) ||
            (60 + m[0] - m.at(-1)! < 5 && h.some((v, i) => (v + 1) % 24 === h[(i + 1) % h.length]))
        )
            throw new ScheduleError("Recurring schedules must be at least five minutes apart.");
        const next = iterator.next().toDate();
        return {
            next,
            latest: () =>
                CronExpressionParser.parse(expression, {
                    tz,
                    currentDate: new Date(Math.floor(now / 1000) * 1000 + 1000),
                })
                    .prev()
                    .toDate(),
        };
    } catch (error) {
        if (error instanceof ScheduleError) throw error;
        throw new ScheduleError("Invalid cron expression or no matching date.");
    }
}
