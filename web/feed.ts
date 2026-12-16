import { useCallback, useEffect, useRef, useState } from "react";
import { snapshot, update, type Feed, type Page, type Session, type Status } from "./model.ts";

export class Refusal extends Error {
    readonly code: number;
    constructor(code: number) {
        super(
            (
                {
                    400: "请检查输入内容",
                    403: "没有操作权限",
                    404: "内容已不可用",
                    409: "状态已变化，请检查最新内容",
                    413: "消息过长，请分段发送",
                    429: "操作过于频繁，稍后再试",
                } as Record<number, string>
            )[code] ?? "连接失败，请重试",
        );
        this.code = code;
    }
}

export async function api<T>(path: string, body?: object, signal?: AbortSignal): Promise<T> {
    const reply = await fetch("/v1/" + path, {
        signal,
        method: body ? "POST" : "GET",
        headers: body && { "content-type": "application/json" },
        body: body && JSON.stringify(body),
    });
    if (!reply.ok) {
        if (reply.status === 401 && path !== "auth/login") window.dispatchEvent(new Event("signed-out"));
        throw new Refusal(reply.status);
    }
    return !reply.headers.get("content-type")?.includes("application/json") ? (undefined as T) : reply.json();
}

export function explain(error: unknown) {
    return error instanceof Refusal ? error.message : "网络连接中断，请重试";
}

export function useFeed(path: string | null, unavailable: () => void, family: (members: Session[]) => void) {
    const [feed, setFeed] = useState<Feed | null>(null);
    const [status, setStatus] = useState<Status>();
    const [offline, setOffline] = useState(false);
    const [plansVersion, refreshPlans] = useState(0);
    const [olderError, setOlderError] = useState(false);
    const [loading, setLoading] = useState(false);
    const pending = useRef(new Set<string>());
    const paging = useRef<AbortController | null>(null);
    const [restart, setRestart] = useState(0);
    const reconnect = useCallback(() => setRestart((n) => n + 1), []);
    useEffect(() => {
        if (!path) return;
        let source: EventSource,
            retry: number,
            closed = false,
            delay = 500;
        let read = new Set<string>();
        const abort = new AbortController();
        let timer: number | undefined,
            reading = false,
            dirty = false;
        const refresh = async () => {
            timer = undefined;
            dirty = false;
            reading = true;
            try {
                const members = await api<Session[]>(path + "/family", undefined, abort.signal);
                if (!closed) family(members);
            } catch (error) {
                if (closed) return;
                if (error instanceof Refusal && [401, 403, 404].includes(error.code)) return unavailable();
                timer = window.setTimeout(refresh, 3000);
            } finally {
                reading = false;
                if (!closed && dirty) changed();
            }
        };
        function changed() {
            dirty = true;
            if (!closed && !reading && timer === undefined) timer = window.setTimeout(refresh, 80);
        }
        function connect() {
            const params = new URLSearchParams({ live: "1" });
            for (const id of [...pending.current].slice(0, 128)) params.append("pending", id);
            source = new EventSource("/v1/" + path + "/events?" + params);
            source.addEventListener("open", () => {
                changed();
                refreshPlans((n) => n + 1);
            });
            source.addEventListener("schedules.changed", () => refreshPlans((n) => n + 1));
            source.addEventListener("family.changed", changed);
            source.addEventListener("session.state", (e) => {
                setStatus(JSON.parse(e.data));
            });
            source.addEventListener("mail.read", (e) => {
                const { messageId } = JSON.parse(e.data);
                pending.current.delete(messageId);
                read = new Set(read).add(messageId);
                const receipts = read;
                setFeed((old) => old && { ...old, read: receipts });
            });
            source.addEventListener("session.snapshot", (e) => {
                const page: Feed = JSON.parse(e.data);
                const ids = page.preview.flatMap((item) =>
                    item.type === "input" && item.messageId ? [item.messageId] : [],
                );
                ids.push(...page.pending.map((m) => m.messageId));
                read = new Set(ids.filter((id) => read.has(id)));
                pending.current = new Set(ids.filter((id) => !read.has(id)));
                const receipts = read;
                setFeed((old) => snapshot(old, page, receipts));
                setOffline(false);
                delay = 500;
            });
            source.addEventListener("session.update", (e) => {
                const change = JSON.parse(e.data);
                for (const row of change.entries)
                    if (row.type === "input" && row.messageId && !read.has(row.messageId))
                        pending.current.add(row.messageId);
                const received = performance.now();
                setFeed((old) => old && update(old, change, received));
            });
            source.onerror = async () => {
                source.close();
                setOffline(true);
                try {
                    await api(path + "/messages", undefined, abort.signal);
                } catch (error) {
                    if (closed) return;
                    if (error instanceof Refusal && [401, 403, 404].includes(error.code)) {
                        setFeed(null);
                        unavailable();
                        return;
                    }
                }
                if (closed) return;
                retry = window.setTimeout(connect, delay);
                delay = Math.min(15000, delay * 2);
            };
        }
        connect();
        return () => {
            closed = true;
            abort.abort();
            source.close();
            clearTimeout(retry);
            clearTimeout(timer);
            paging.current?.abort();
        };
    }, [path, restart, unavailable, family]);

    const before = feed?.before;
    const earlier = useCallback(async () => {
        if (!path || !before || paging.current) return;
        const job = new AbortController();
        paging.current = job;
        setLoading(true);
        setOlderError(false);
        try {
            const page = await api<Page>(path + "/messages?before=" + before, undefined, job.signal);
            setFeed((old) =>
                old && old.before === before
                    ? {
                          ...old,
                          entries: page.entries.concat(old.entries),
                          before: page.before,
                      }
                    : old,
            );
        } catch {
            if (!job.signal.aborted) setOlderError(true);
        } finally {
            paging.current = null;
            setLoading(false);
        }
    }, [before, path]);
    return { feed, status, plansVersion, offline, olderError, loading, earlier, reconnect };
}
