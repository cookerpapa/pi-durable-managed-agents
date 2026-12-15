import { useEffect, useState } from "react";
import { CalendarClock, Pause, Pencil, Play, Plus, Trash2 } from "lucide-react";
import type { Schedule } from "../src/schedules.ts";
import { api, explain, Refusal } from "./feed.ts";
import "./schedules.css";

const zone = Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
function localTime(value: string | null) {
    const d = new Date(value ?? Date.now() + 30 * 60000);
    return new Date(d.getTime() - 60000 * d.getTimezoneOffset()).toISOString().slice(0, 16);
}
function when(plan: Schedule) {
    const rule = plan.cron && /^(\d+) (\d+) \* \* (\*|1-5)$/.exec(plan.cron);
    const rhythm = rule ? (rule[3] === "*" ? "每天" : "周一至周五") : plan.cron || "单次";
    const next =
        plan.nextFireAt &&
        new Date(plan.nextFireAt).toLocaleString("zh-CN", {
            dateStyle: "medium",
            timeStyle: "short",
            timeZone: plan.timezone,
        });
    return [
        rhythm,
        next && (plan.paused ? "原定 " : "下次 ") + next,
        next && plan.timezone,
        plan.mode === "steer" ? "即时引导" : "排队跟进",
    ]
        .filter(Boolean)
        .join(" · ");
}

type Save = (body: Record<string, unknown>) => Promise<void>;
function Editor({
    plan,
    save,
    cancel,
    busy,
}: {
    plan?: Schedule;
    save: Save;
    cancel: () => void;
    busy: boolean;
}) {
    const rule = plan?.cron && /^(\d+) (\d+) \* \* (\*|1-5)$/.exec(plan.cron);
    const [timing, choose] = useState(
        !plan ? "daily" : rule ? (rule[3] === "*" ? "daily" : "weekdays") : plan.cron ? "cron" : "once",
    );
    const once = timing === "once",
        relative = timing === "after";
    const hhmm = rule ? rule[2].padStart(2, "0") + ":" + rule[1].padStart(2, "0") : "12:00";
    return (
        <form
            onSubmit={async (event) => {
                event.preventDefault();
                const data = new FormData(event.currentTarget);
                const read = (key: string) => String(data.get(key) ?? "").trim();
                const [hour, minute] = read("time").split(":").map(Number);
                const cron =
                    timing === "cron"
                        ? read("cron")
                        : [minute, hour, "*", "*", timing === "weekdays" ? "1-5" : "*"].join(" ");
                const trigger = relative
                    ? { after: read("minutes") + "m" }
                    : once
                      ? { at: new Date(read("at")).toISOString() }
                      : { cron };
                await save({
                    ...(plan
                        ? { action: "update", id: plan.id, renameTo: read("name") }
                        : { action: "create", name: read("name") }),
                    message: read("message"),
                    mode: read("mode"),
                    ...trigger,
                    timezone: once || relative ? zone : read("zone"),
                });
            }}
        >
            <label>
                计划名称
                <input
                    name="name"
                    required
                    maxLength={128}
                    defaultValue={plan?.name}
                    placeholder="例如，每日代码审查"
                />
            </label>
            <div className="plan-grid">
                <label>
                    执行频率
                    <select value={timing} onChange={(e) => choose(e.target.value)}>
                        <option value="daily">每天</option>
                        <option value="weekdays">周一至周五</option>
                        <option value="after">延时一次</option>
                        <option value="once">指定时间</option>
                        <option value="cron">自定义 Cron</option>
                    </select>
                </label>
                {relative ? (
                    <label>
                        多少分钟后
                        <input type="number" name="minutes" min={1} max={999999} required defaultValue={30} />
                    </label>
                ) : once ? (
                    <label>
                        执行时间
                        <input
                            type="datetime-local"
                            name="at"
                            required
                            defaultValue={localTime(plan?.nextFireAt ?? null)}
                        />
                    </label>
                ) : timing === "cron" ? (
                    <label>
                        Cron 表达式
                        <input name="cron" required defaultValue={plan?.cron ?? "0 9 * * 1-5"} />
                    </label>
                ) : (
                    <label>
                        执行时间
                        <input name="time" type="time" required defaultValue={hhmm} />
                    </label>
                )}
            </div>
            {once || relative ? (
                <span className="tiny">本机时区 · {zone}</span>
            ) : (
                <label>
                    时区
                    <input
                        name="zone"
                        required
                        defaultValue={plan?.timezone ?? zone}
                        placeholder="Asia/Shanghai"
                    />
                </label>
            )}
            <label>
                任务内容
                <textarea
                    name="message"
                    required
                    maxLength={16000}
                    rows={4}
                    defaultValue={plan?.message}
                    placeholder="写下到点时要交给这个 Agent 的指令"
                />
            </label>
            <label>
                投递方式
                <select name="mode" defaultValue={plan?.mode ?? "followUp"}>
                    <option value="followUp">排队跟进 · 等当前回答结束</option>
                    <option value="steer">即时引导 · 等当前工具批次结束</option>
                </select>
            </label>
            <span className="tiny">周期至少间隔 5 分钟。上一封信尚未处理完时，跳过本次投递。</span>
            <div className="row">
                <button className="secondary" type="button" disabled={busy} onClick={cancel}>
                    取消
                </button>
                <button className="primary" disabled={busy}>
                    保存计划
                </button>
            </div>
        </form>
    );
}

export default function Schedules({
    path,
    version,
    paused,
}: {
    path: string;
    version: number;
    paused: boolean;
}) {
    const [items, set] = useState<Schedule[]>();
    const [editing, edit] = useState<Schedule | "new">();
    const [deleting, remove] = useState<string>();
    const [revision, refresh] = useState(0);
    const [busy, wait] = useState(false);
    const [error, fail] = useState("");
    useEffect(() => {
        const abort = new AbortController();
        api<{ schedules: Schedule[] }>(path, undefined, abort.signal)
            .then((r) => {
                if (!abort.signal.aborted) set(r.schedules);
            })
            .catch((e) => {
                if (!abort.signal.aborted) fail(explain(e));
            });
        return () => abort.abort();
    }, [path, version, revision]);
    const save: Save = async (body) => {
        if (busy) return;
        wait(true);
        fail("");
        try {
            await api(path, body);
            edit(undefined);
            remove(undefined);
            refresh((n) => n + 1);
        } catch (e) {
            fail(
                e instanceof Refusal && e.code === 400
                    ? "请检查名称、任务内容、时区和时间。单次时间须在未来，Cron 使用五个数字字段。"
                    : e instanceof Refusal && e.code === 409
                      ? "请检查计划是否重名、数量是否已达 32，或会话正在调整历史。"
                      : explain(e),
            );
        } finally {
            wait(false);
        }
    };
    return (
        <div className="plans">
            {paused && <p className="plan-note">当前会话已停止。定时消息会留在信箱，等你主动恢复。</p>}
            {editing ? (
                <Editor
                    plan={editing === "new" ? undefined : editing}
                    save={save}
                    busy={busy}
                    cancel={() => {
                        edit(undefined);
                        fail("");
                    }}
                />
            ) : (
                <>
                    <div className="row plan-toolbar">
                        <span className="fill tiny">仅此会话 · {items?.length ?? 0} / 32</span>
                        <button
                            className="primary"
                            disabled={!items || busy || items.length >= 32}
                            onClick={() => {
                                fail("");
                                remove(undefined);
                                edit("new");
                            }}
                        >
                            <Plus />
                            新建计划
                        </button>
                    </div>
                    {items?.length === 0 ? (
                        <div className="plan-empty">
                            <CalendarClock />
                            <strong>还没有定时任务</strong>
                            <span>安排一次提醒，或让这个 Agent 定期工作。</span>
                        </div>
                    ) : (
                        items?.map((plan) => (
                            <div key={plan.id} className="plan-item">
                                <div className="row">
                                    <strong className="fill">{plan.name}</strong>
                                    <span className={plan.nextFireAt && !plan.paused ? "ok" : "muted"}>
                                        {!plan.nextFireAt ? "已投递" : plan.paused ? "已暂停" : "已启用"}
                                    </span>
                                </div>
                                <div className="tiny">{when(plan)}</div>
                                <div className="plan-body">{plan.message}</div>
                                <div className="row plan-actions">
                                    {deleting === plan.id ? (
                                        <>
                                            <span className="fill">已投递的消息会保留</span>
                                            <button disabled={busy} onClick={() => remove(undefined)}>
                                                取消
                                            </button>
                                            <button
                                                className="error"
                                                disabled={busy}
                                                onClick={() => save({ action: "delete", id: plan.id })}
                                            >
                                                确认删除
                                            </button>
                                        </>
                                    ) : (
                                        <>
                                            {plan.nextFireAt && (
                                                <button
                                                    disabled={busy}
                                                    onClick={() =>
                                                        save({
                                                            action: plan.paused ? "resume" : "pause",
                                                            id: plan.id,
                                                        })
                                                    }
                                                >
                                                    {plan.paused ? <Play /> : <Pause />}
                                                    {plan.paused ? "恢复" : "暂停"}
                                                </button>
                                            )}
                                            <button
                                                disabled={busy}
                                                onClick={() => {
                                                    fail("");
                                                    remove(undefined);
                                                    edit(plan);
                                                }}
                                            >
                                                <Pencil />
                                                编辑
                                            </button>
                                            <button disabled={busy} onClick={() => remove(plan.id)}>
                                                <Trash2 />
                                                删除
                                            </button>
                                        </>
                                    )}
                                </div>
                            </div>
                        ))
                    )}
                </>
            )}
            {error && (
                <p role="alert" className="error">
                    {error}
                </p>
            )}
        </div>
    );
}
