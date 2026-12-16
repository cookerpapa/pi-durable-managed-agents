import { memo, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { Virtuoso, type VirtuosoHandle } from "react-virtuoso";
import Markdown from "react-markdown";
import remarkGfm from "remark-gfm";
import {
    ArrowDown,
    ArrowUpRight,
    Bot,
    Send,
    Network,
    Check,
    CheckCheck,
    ChevronRight,
    Copy,
    FileText,
    GitFork,
    Scissors,
    SquareTerminal,
    Wrench,
} from "lucide-react";
import { agentLink, type Navigation } from "./agents.ts";
import { draftPlayback, navigators, timeline, type Feed, type Row } from "./model.ts";
import type { useFeed } from "./feed.ts";

export function Logo() {
    return (
        <span className="logo" aria-hidden="true">
            <svg viewBox="0 0 24 24">
                <path d="M3.4 8.5Q4.2 5.8 7.2 5.8H21M10 6 7.6 17q-.6 2-2.6 2M16.8 6 15 15q-.7 4 3 3.6" />
            </svg>
        </span>
    );
}

const Body = memo(function Body({ text }: { text: string }) {
    return (
        <div className="ans">
            <Markdown
                remarkPlugins={[remarkGfm]}
                skipHtml
                components={{
                    a: ({ href, children }) =>
                        /^https?:\/\//i.test(href ?? "") ? (
                            <a href={href} target="_blank" rel="noreferrer">
                                {children}
                            </a>
                        ) : (
                            <span>{children}</span>
                        ),
                    img: ({ alt }) => <span>{alt || "[图片]"}</span>,
                }}
            >
                {text}
            </Markdown>
        </div>
    );
});

function CopyText({ text }: { text: string }) {
    const [label, set] = useState("复制");
    return (
        <button
            onClick={async () => {
                try {
                    await navigator.clipboard.writeText(text);
                    set("已复制");
                } catch {
                    set("请手动复制");
                }
                setTimeout(() => set("复制"), 1800);
            }}
        >
            {label === "已复制" ? <Check /> : <Copy />}
            {label}
        </button>
    );
}

type ToolPart = Extract<Extract<Row, { type: "assistant" }>["parts"][number], { type: "toolCall" }>;
function Tool({ call, running, nav }: { call: ToolPart; running: boolean; nav: Navigation }) {
    const [show, setShow] = useState(false);
    const { result, name } = call;
    const image = result?.image && nav.sessionPath ? "/v1/" + nav.sessionPath + "/images/" + result.position : undefined;
    const args = call.arguments as Record<string, unknown> | null;
    const label = name === "tool_search" ? "搜索工具" :
        name.replace(/^mcp__([a-z][a-z0-9_]{0,19})_[a-f0-9]{20}__(\w+)$/, "$1 · $2");
    const created = name === "subagent";
    const mail = name === "send_message";
    const destination = agentLink(nav, result?.agentSessionId, created);
    const verb =
        name === "skill"
            ? "Skill"
            : name === "schedule"
              ? "定时任务"
              : created
                ? "创建 Agent"
                : mail
                  ? "发送消息"
                  : name === "list_agents"
                    ? "查看 Agent 列表"
                    : label;
    const hint =
        destination?.address ?? args?.command ?? args?.path ?? args?.name ?? args?.target ?? args?.task;
    const Icon = created
        ? Bot
        : mail
          ? Send
          : name === "list_agents"
            ? Network
            : name === "bash"
              ? SquareTerminal
              : ["read", "write", "edit"].includes(name)
                ? FileText
                : Wrench;
    const success = created ? "已创建" : mail ? "已送达" : "已完成";
    return (
        <div className="work">
            <div className="tool-heading">
                <button aria-expanded={show} onClick={() => setShow(!show)}>
                    <Icon />
                    <span className="summaryText">
                        {verb} {typeof hint === "string" && hint}
                    </span>
                    <span className={"duration " + (result ? (result.failed ? "error" : "ok") : "")}>
                        {result ? (result.failed ? "失败" : success) : running ? "等待结果" : "未收到结果"}
                    </span>
                    <ChevronRight className="go" />
                </button>
                {destination && (
                    <button
                        className="jump-agent"
                        aria-label={"查看会话 " + destination.address}
                        title={"查看会话 " + destination.address}
                        onClick={destination.open}
                    >
                        <span>查看会话</span>
                        <ArrowUpRight />
                    </button>
                )}
            </div>
            {show && (
                <div className="output">
                    <span>调用参数</span>
                    <pre>{JSON.stringify(call.arguments, null, 2)}</pre>
                    {result && (
                        <>
                            <span>工具结果</span>
                            <pre>{result.text || "（无输出）"}</pre>
                            {image && (
                                <a className="read-image" href={image} target="_blank" rel="noopener noreferrer" title="查看原尺寸图片">
                                    <img src={image} alt={typeof args?.path === "string" ? args.path : "读取的图片"} loading="lazy" />
                                </a>
                            )}
                        </>
                    )}
                </div>
            )}
        </div>
    );
}

function Receipt({ read }: { read: boolean }) {
    return (
        <div className={read ? "receipt" : "receipt pending"}>
            {read ? <CheckCheck /> : <Check />}
            {read ? "已读" : "已送达"}
        </div>
    );
}

type Edit = (action: "fork" | "prune", position: number) => void;
function EntryRow({
    item,
    read,
    running,
    edit,
    nav,
}: {
    item: Row;
    read: boolean;
    running: boolean;
    edit?: Edit;
    nav: Navigation;
}) {
    if (item.type === "input") {
        if (item.source === "user")
            return (
                <>
                    <div className="human">{item.text}</div>
                    <Receipt read={read} />
                </>
            );
        const sender = agentLink(nav, item.senderSessionId);
        const planned = item.schedule;
        const label = planned
            ? "定时任务 · " +
              planned.name +
              " · " +
              new Date(planned.scheduledAt).toLocaleString("zh-CN", {
                  timeZone: planned.timezone,
                  dateStyle: "medium",
                  timeStyle: "short",
              }) +
              " " +
              planned.timezone
            : item.senderName || { agent: "其他 Agent", schedule: "定时任务", system: "系统通知" }[item.source];
        return (
            <div className="mail-note">
                <strong>
                    {sender ? (
                        <button onClick={sender.open} title={"查看发信人 " + sender.address}>
                            {label} <ArrowUpRight />
                        </button>
                    ) : (
                        label
                    )}
                </strong>
                {item.text}
            </div>
        );
    }
    if (item.type !== "assistant")
        return (
            <div className="compact">
                {item.type === "gap"
                    ? "正在同步中间的消息"
                    : item.type === "compaction"
                      ? "上下文已压缩"
                      : "上下文已重置"}
            </div>
        );
    const text = item.parts.map((p) => (p.type === "text" ? p.text : "")).join("\n");
    const answer = item.outcome !== "tools" && item.parts.every((p) => p.type === "text");
    return (
        <>
            <div className="row author">
                <Logo />
                Pi
            </div>
            {item.parts.map((p, i) =>
                p.type === "text" ? (
                    <Body key={i} text={p.text} />
                ) : (
                    <Tool key={i} call={p} running={running} nav={nav} />
                ),
            )}
            {item.outcome === "interrupted" && <div className="muted">已中断</div>}
            {item.outcome === "error" && <div className="error">生成失败</div>}
            {answer && (
                <div className="actions row">
                    {text && <CopyText text={text} />}
                    {edit && (
                        <>
                            <button onClick={() => edit("fork", item.position)}>
                                <GitFork />
                                新建分支
                            </button>
                            <button onClick={() => edit("prune", item.position)}>
                                <Scissors />
                                删除后继
                            </button>
                        </>
                    )}
                </div>
            )}
        </>
    );
}

function Draft({ text, batch }: { text: string; batch: Feed["draftBatch"] }) {
    const [visible, show] = useState(text);
    useLayoutEffect(() => {
        if (!batch || window.matchMedia("(prefers-reduced-motion: reduce)").matches) {
            show(text);
            return;
        }
        const at = draftPlayback(text, batch);
        let frame: number;
        function draw() {
            const next = at(performance.now());
            show(next);
            if (next.length < text.length) frame = requestAnimationFrame(draw);
        }
        draw();
        return () => cancelAnimationFrame(frame);
    }, [text, batch]);
    return <div className="writing ans">{visible}</div>;
}

const initialIndex = 1_000_000;
export function Thread({
    live,
    feed,
    edit,
    nav,
}: {
    live: ReturnType<typeof useFeed>;
    feed: Feed;
    edit?: Edit;
    nav: Navigation;
}) {
    const { earlier, loading, olderError, status } = live;
    const { entries, preview, gap, draft, before } = feed;
    const result = useMemo(() => timeline({ entries, preview, gap }), [entries, preview, gap]);
    const streaming = !!draft;
    const rows = useMemo(
        () => (streaming ? result.rows.concat({ type: "draft", position: -2 }) : result.rows),
        [result, streaming],
    );
    const confirmed = entries.at(-1)?.position ?? 0;
    const [atBottom, bottom] = useState(true);
    const [visible, setVisible] = useState(0);
    const [offset, setOffset] = useState({ index: initialIndex, first: rows[0]?.position });
    let start = offset.index;
    const first = rows[0]?.position;
    if (first !== offset.first) {
        const added = rows.findIndex((r) => r.position === offset.first);
        start = added > 0 ? offset.index - added : initialIndex;
        setOffset({ index: start, first });
    }
    const navigation = useMemo(
        () => navigators(rows, atBottom ? rows.length : visible - start),
        [rows, atBottom, visible, start],
    );
    const list = useRef<VirtuosoHandle>(null);
    function jump(index: number) {
        // Use the virtual list's offset once. Repeated index correction fights an immediate scroll or prepend.
        list.current?.scrollIntoView({
            index,
            calculateViewLocation: ({ itemTop }) => {
                list.current?.scrollTo({ top: itemTop });
                return null;
            },
        });
    }
    const end = () => list.current?.scrollToIndex({ index: "LAST", align: "end" });
    useEffect(() => {
        if (!loading && !olderError && before && (result.missingCall || !rows.length)) void earlier();
    }, [before, result.missingCall, rows.length, loading, olderError, earlier]);
    useEffect(() => {
        if (!atBottom || !draft) return;
        const frame = requestAnimationFrame(end);
        return () => cancelAnimationFrame(frame);
    }, [draft, atBottom]);

    return (
        <div className="thread">
            {olderError && (
                <button className="retry" onClick={earlier}>
                    重新加载较早的消息
                </button>
            )}
            {rows.length > 0 && (
                <Virtuoso
                    className="scroller"
                    ref={list}
                    data={rows}
                    firstItemIndex={start}
                    initialTopMostItemIndex={{ index: "LAST", align: "end" }}
                    defaultItemHeight={120}
                    increaseViewportBy={{ top: 0, bottom: 350 }}
                    atBottomThreshold={64}
                    atBottomStateChange={bottom}
                    followOutput="auto"
                    rangeChanged={(range) => setVisible(range.startIndex)}
                    startReached={() => {
                        if (!olderError) void earlier();
                    }}
                    computeItemKey={(_, item) => item.position}
                    itemContent={(_, item) => (
                        <div className="column item">
                            {item.type === "draft" ? (
                                <>
                                    <div className="row author">
                                        <Logo />
                                        Pi
                                    </div>
                                    <Draft text={draft!} batch={feed.draftBatch} />
                                </>
                            ) : (
                                <EntryRow
                                    nav={nav}
                                    item={item}
                                    running={status?.state !== "idle"}
                                    read={
                                        item.position <= confirmed ||
                                        (item.type === "input" &&
                                            !!item.messageId &&
                                            feed.read.has(item.messageId))
                                    }
                                    edit={
                                        item.position <= confirmed && feed.revision && !gap ? edit : undefined
                                    }
                                />
                            )}
                        </div>
                    )}
                />
            )}
            {!rows.length && !before && !feed.pending.length && <p className="empty muted">暂无消息</p>}
            {!atBottom && (
                <button id="jump" onClick={end}>
                    <ArrowDown />
                    回到最新
                </button>
            )}
            <div id="ticks" aria-label="消息导航">
                {visible !== 0 &&
                    navigation.items.map((item) => (
                        <button
                            key={item.index}
                            aria-label={item.caption}
                            className={item.index === navigation.current ? "here" : ""}
                            onClick={() => jump(item.index)}
                        >
                            <i />
                            <span>{item.caption}</span>
                        </button>
                    ))}
            </div>
        </div>
    );
}
