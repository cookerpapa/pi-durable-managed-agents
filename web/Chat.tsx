import { lazy, Suspense, useEffect, useLayoutEffect, useRef, useState, type ReactNode } from "react";
import {
    ArrowDown,
    ArrowUpLeft,
    ArrowUp,
    BookOpen,
    Plug,
    CalendarClock,
    ChevronDown,
    CornerRightUp,
    Folder,
    FolderOpen,
    ListEnd,
    PanelLeftOpen,
    Paperclip,
    Play,
    Plus,
    RotateCcw,
    SlidersHorizontal,
    Square,
    X,
} from "lucide-react";
import type { SessionTree } from "./agents.ts";
import { missingDirectory } from "./model.ts";
import type { AgentSelection, AgentSettings, ModelChoice, Mail, Mode, Session, Workspace } from "./model.ts";
import { api, explain, Refusal, useFeed } from "./feed.ts";
import { AttachmentTray, stage, saveAttachment, type Attachments, type Transfer } from "./Attachments.tsx";
import { failure } from "./upload.ts";
import { WorkspaceFiles } from "./WorkspaceFiles.tsx";
import { Logo, Thread } from "./Thread.tsx";

const Connections = lazy(() => import("./Connections.tsx"));
const Skills = lazy(() => import("./Skills.tsx"));
const Schedules = lazy(() => import("./Schedules.tsx"));

type Settings = { workspaceId: string; cwd: string };
type Attempt = Settings & {
    sessionId: string;
    requestKey: string;
    content: string;
    mode: Mode;
    agent?: AgentSettings;
};
export type Draft = { text: string; mode: Mode; attachments?: Attachments; retry?: Attempt; workspace?: Settings; agent?: AgentSettings };
type Props = {
    base: string;
    session?: Session;
    title: string;
    filesEnabled: boolean;
    mcpEnabled: boolean;
    sessions: Session[];
    tree: SessionTree;
    family: (members: Session[]) => void;
    models: ModelChoice[];
    workspaces: Workspace[];
    drafts: Map<string, Draft>;
    reload: () => Promise<void>;
    open: (id: string) => void;
    sidebar: () => void;
    unavailable: () => void;
};

function Dialog({ children, close, title }: { children: ReactNode; close: () => void; title: string }) {
    const ref = useRef<HTMLDialogElement>(null);
    useEffect(() => {
        const el = ref.current!;
        el.showModal();
        return () => el.close();
    }, []);
    return (
        <dialog aria-label={title} ref={ref} onCancel={close}>
            <div className="row">
                <h2>{title}</h2>
                <span className="fill" />
                <button title="关闭" onClick={close}>
                    <X />
                </button>
            </div>
            {children}
        </dialog>
    );
}

const thinkingLabels: Record<string, string> = {
    off: "关闭",
    minimal: "极低",
    low: "低",
    medium: "中",
    high: "高",
    xhigh: "很高",
    max: "最高",
};

function AgentControls({
    models,
    selection,
    disabled,
    active,
    change,
    customize,
}: {
    models: ModelChoice[];
    selection: AgentSelection;
    disabled: boolean;
    active: boolean;
    change: (patch: Partial<AgentSettings>) => void;
    customize: () => void;
}) {
    const model = models.find((m) => m.id === selection.modelId);
    const levels = model?.thinkingLevels ?? [];
    return (
        <div className="row agent-controls">
            {active && (
                <span className="next-settings" title="正在进行的回复和中途引导沿用原设置">
                    下次
                </span>
            )}
            <label className="row option model-choice" title={active ? "下次独立输入或跟进时生效" : "选择模型"}>
                <select
                    aria-label="模型"
                    disabled={disabled}
                    value={selection.modelId}
                    onChange={(e) => change({ modelId: e.target.value })}
                >
                    {!model && (
                        <option value={selection.modelId} disabled>
                            {selection.modelId} · 未列出
                        </option>
                    )}
                    {models.map((m) => (
                        <option key={m.id} value={m.id}>
                            {m.name}
                        </option>
                    ))}
                </select>
                <ChevronDown />
            </label>
            <label className="row option" title="思考强度">
                <select
                    aria-label="思考强度"
                    disabled={disabled || !model || levels.length < 2}
                    value={selection.thinkingLevel}
                    onChange={(e) => change({ thinkingLevel: e.target.value })}
                >
                    {!levels.includes(selection.thinkingLevel) && (
                        <option disabled value={selection.thinkingLevel}>
                            未设置
                        </option>
                    )}
                    {levels.map((level) => (
                        <option key={level} value={level}>
                            思考 · {thinkingLabels[level] ?? level}
                        </option>
                    ))}
                </select>
                {levels.length > 1 && <ChevronDown />}
            </label>
            <button className="icon" disabled={disabled} title="自定义指令" onClick={customize}>
                <SlidersHorizontal />
            </button>
        </div>
    );
}

function Instructions({
    text,
    active,
    save,
    close,
}: {
    text: string;
    active: boolean;
    save: (value: string) => Promise<void>;
    close: () => void;
}) {
    const [value, setValue] = useState(text);
    const [error, fail] = useState("");
    const [saving, wait] = useState(false);
    return (
        <Dialog title="自定义指令" close={close}>
            <form
                onSubmit={async (e) => {
                    e.preventDefault();
                    wait(true);
                    try {
                        await save(value);
                        close();
                    } catch (err) {
                        fail(explain(err));
                    } finally {
                        wait(false);
                    }
                }}
            >
                <label>
                    此会话的工作要求
                    <textarea
                        className="instructions"
                        aria-label="自定义指令"
                        value={value}
                        onChange={(e) => setValue(e.target.value)}
                        rows={7}
                        maxLength={16000}
                        autoFocus
                        placeholder="例如，使用中文回答。修改代码后运行相关测试。"
                    />
                </label>
                <div className="tiny">
                    {active
                        ? "当前任务继续使用原设置。新指令在下一次独立输入或跟进时生效。"
                        : "保存后从下一次回复开始使用。清空并保存可移除指令。"}
                </div>
                {error && (
                    <div role="alert" className="error">
                        {error}
                    </div>
                )}
                <div className="row">
                    <button
                        className="secondary"
                        type="button"
                        onClick={() => setValue("")}
                        disabled={saving || !value}
                    >
                        清空
                    </button>
                    <button className="primary" disabled={saving || value === text}>
                        保存
                    </button>
                </div>
            </form>
        </Dialog>
    );
}

function ChooseWorkspace({
    base,
    workspaces,
    current,
    filesEnabled,
    sessions,
    reload,
    save,
    close,
}: Pick<Props, "base" | "workspaces" | "filesEnabled" | "sessions" | "reload"> & {
    current: Settings;
    save: (choice: Settings) => Promise<void>;
    close: () => void;
}) {
    const [id, select] = useState(
        workspaces.some((w) => w.workspaceId === current.workspaceId)
            ? current.workspaceId
            : (workspaces[0]?.workspaceId ?? ""),
    );
    const [cwd, setCwd] = useState(id === current.workspaceId ? current.cwd : "/workspace");
    const [screen, show] = useState<"edit" | "browse" | "delete">("edit");
    const [error, fail] = useState("");
    const [busy, wait] = useState(false);
    const selected = workspaces.find((w) => w.workspaceId === id);
    const cancel = () => {
        fail("");
        show("edit");
    };
    if (selected && screen === "browse")
        return (
            <Dialog title="选择工作目录" close={cancel}>
                <WorkspaceFiles
                    base={base + "workspaces/" + id}
                    name={selected.name}
                    choose={(path) => {
                        setCwd(path);
                        cancel();
                    }}
                />
            </Dialog>
        );
    if (selected && screen === "delete") {
        const count = sessions.filter((s) => s.workspaceId === id).length;
        return (
            <Dialog title="删除工作区？" close={cancel}>
                <p className="workspace-warning">将永久删除「{selected.name}」中的全部文件。此操作无法撤销。</p>
                <p>
                    {count
                        ? "目前有 " +
                          count +
                          " 个会话使用此工作区。会话历史会保留，继续工作前需要重新选择工作区。"
                        : "删除会影响所有使用该工作区的会话，已有对话记录会保留。"}
                </p>
                {error && (
                    <p role="alert" className="error">
                        {error}
                    </p>
                )}
                <div className="row">
                    <button className="secondary" disabled={busy} onClick={cancel}>
                        取消
                    </button>
                    <button
                        className="primary danger"
                        disabled={busy}
                        onClick={async () => {
                            wait(true);
                            try {
                                await api(base + "workspaces/" + id + "/delete", {});
                                await reload();
                                close();
                            } catch (e) {
                                fail(explain(e));
                            } finally {
                                wait(false);
                            }
                        }}
                    >
                        确认删除工作区
                    </button>
                </div>
            </Dialog>
        );
    }
    return (
        <Dialog title="工作区" close={close}>
            <form
                onSubmit={async (e) => {
                    e.preventDefault();
                    const values = new FormData(e.currentTarget);
                    wait(true);
                    try {
                        const workspaceId =
                            id ||
                            (await api<Workspace>(base + "workspaces", { name: values.get("name") }))
                                .workspaceId;
                        select(workspaceId);
                        await save({ workspaceId, cwd });
                        close();
                    } catch (e) {
                        fail(explain(e));
                    } finally {
                        wait(false);
                    }
                }}
            >
                <label>
                    工作区
                    <select
                        value={id}
                        disabled={busy}
                        onChange={(e) => {
                            const next = e.target.value;
                            select(next);
                            fail("");
                            setCwd(next === current.workspaceId ? current.cwd : "/workspace");
                        }}
                    >
                        {workspaces.map((w) => (
                            <option key={w.workspaceId} value={w.workspaceId}>
                                {w.name}
                            </option>
                        ))}
                        <option value="">＋ 新建工作区</option>
                    </select>
                </label>
                {!id && (
                    <label>
                        工作区名称
                        <input name="name" required maxLength={128} placeholder="例如 frontend" />
                    </label>
                )}
                <div className="directory-field">
                    <label htmlFor="start-directory">工作目录</label>
                    <div className="row">
                        <input
                            id="start-directory"
                            name="cwd"
                            value={cwd}
                            onChange={(e) => setCwd(e.target.value)}
                            required
                            pattern="/workspace(/.*)?"
                            title="请选择 /workspace 或其子目录"
                            disabled={busy || !id}
                        />
                        {filesEnabled && selected && (
                            <button
                                type="button"
                                className="secondary"
                                disabled={busy}
                                onClick={() => show("browse")}
                            >
                                <FolderOpen /> 浏览目录
                            </button>
                        )}
                    </div>
                </div>
                <div className="tiny">
                    同一工作区的会话共享文件。
                    {!id ? "新工作区从 /workspace 开始。" : "工具会从选定目录开始执行。"}
                </div>
                {error && (
                    <div role="alert" className="error">
                        {error}
                    </div>
                )}
                <div className="row">
                    {selected && selected.name !== "Default" && (
                        <button
                            type="button"
                            className="delete-workspace"
                            disabled={busy}
                            onClick={() => {
                                fail("");
                                show("delete");
                            }}
                        >
                            删除工作区
                        </button>
                    )}
                    <span className="fill" />
                    <button className="primary" disabled={busy || (!!id && !selected)}>
                        保存
                    </button>
                </div>
            </form>
        </Dialog>
    );
}

type EditMail = (mail: Mail, change: object) => void;
function Queue({
    items,
    read,
    edit,
    disabled,
}: {
    items: Mail[];
    read: Set<string>;
    edit: EditMail;
    disabled: boolean;
}) {
    return (
        <div className="queue">
            {items.map((m, i) => {
                const move = (j: number) =>
                    edit(m, {
                        action: "move",
                        relativeTo: items[j].messageId,
                        position: i > j ? "before" : "after",
                    });
                return (
                    <div key={m.messageId} className="row queued">
                        <span className="queueText" title={m.text}>
                            {m.text}
                        </span>
                        {read.has(m.messageId) ? (
                            <span className="tiny">已读</span>
                        ) : (
                            <>
                                <span className="tiny">已送达</span>
                                <button
                                    disabled={disabled || !m.editable}
                                    title="切换投递方式"
                                    onClick={() =>
                                        edit(m, {
                                            action: "mode",
                                            mode: m.mode === "steer" ? "followUp" : "steer",
                                        })
                                    }
                                >
                                    {m.mode === "steer" ? "即时引导" : "排队跟进"}
                                </button>
                                {items.length > 1 && (
                                    <>
                                        <button
                                            disabled={disabled || !m.editable || !items[i - 1]?.editable}
                                            title="上移"
                                            onClick={() => move(i - 1)}
                                        >
                                            <ArrowUp />
                                        </button>
                                        <button
                                            disabled={disabled || !m.editable || !items[i + 1]?.editable}
                                            title="下移"
                                            onClick={() => move(i + 1)}
                                        >
                                            <ArrowDown />
                                        </button>
                                    </>
                                )}
                                <button
                                    disabled={disabled || !m.editable}
                                    title="撤回到输入框"
                                    onClick={() => edit(m, { action: "withdraw" })}
                                >
                                    <RotateCcw />
                                </button>
                            </>
                        )}
                    </div>
                );
            })}
        </div>
    );
}

export function Chat({
    session,
    base,
    title,
    models,
    workspaces,
    filesEnabled,
    mcpEnabled,
    sessions,
    tree,
    family,
    drafts,
    reload,
    open,
    sidebar,
    unavailable,
}: Props) {
    const id = session?.sessionId ?? "";
    const path = id ? base + "sessions/" + id : null;
    const live = useFeed(path, unavailable, family);
    const parent = session?.parentSessionId && tree.nodes.get(session.parentSessionId);
    const { status, feed, offline } = live;
    const [draft, setDraft] = useState<Draft>(() => drafts.get(id) ?? { text: "", mode: "steer" });
    const [error, fail] = useState("");
    const [busy, wait] = useState(false);
    const [workspace, choose] = useState(false);
    const [showPlans, plans] = useState(false);
    const [connections, manageConnections] = useState<string>();
    const [skills, manageSkills] = useState<string>();
    const [files, browse] = useState<string>();
    const picker = useRef<HTMLInputElement>(null);
    const upload = useRef<AbortController | null>(null);
    const [dragging, drag] = useState(false);
    const [transfer, setTransfer] = useState<Transfer>();
    const [instructions, customize] = useState<string>();
    const local = draft.agent ?? {
        modelId: models[0].id,
        thinkingLevel: models[0].thinkingLevels[0],
        instructions: "",
    };
    const selection = status?.agent ?? local;
    const [prune, confirm] = useState<{ position: number; revision: string }>();
    const [stopped, remember] = useState<string[]>([]);
    const input = useRef<HTMLTextAreaElement>(null);
    const mounted = useRef(true);
    const previous = useRef(status?.state);
    const { workspaceId, cwd } = status?.workspace ??
        session ??
        draft.workspace ?? { workspaceId: workspaces[0]?.workspaceId, cwd: "/workspace" };
    const known = workspaces.find((w) => w.workspaceId === workspaceId)?.name;
    const name = status ? status.workspace.name : known;
    const unavailableDirectory = feed && missingDirectory(feed, workspaceId, cwd);
    useEffect(() => {
        if (
            !workspace &&
            session &&
            status &&
            (session.workspaceId !== workspaceId || session.cwd !== cwd || (known ?? null) !== name)
        )
            void reload();
    }, [workspace, workspaceId, cwd, name, known, session?.workspaceId, session?.cwd, reload]);
    const state = status?.state;
    const active = !!state && state !== "idle";
    const control = status?.control;
    const batch = draft.attachments;
    const changed = !!batch && (batch.workspaceId !== workspaceId || batch.cwd !== cwd);
    const sendable = !!name && !changed && (!!draft.text.trim() || !!batch);
    const stop = control?.action === "stop" && !draft.text && !batch;
    useLayoutEffect(() => () => upload.current?.abort(), [workspaceId, cwd]);
    const frozen = busy || offline || !!status?.stopRequested || (!!id && (!status || !feed || !feed.revision));
    const mode = draft.mode;
    const restore = (text: string) => {
        setDraft((old) => ({ ...old, text: [text, old.text].filter(Boolean).join("\n\n"), retry: undefined }));
        input.current?.focus();
    };
    useEffect(() => {
        mounted.current = true;
        return () => {
            mounted.current = false;
        };
    }, []);
    useEffect(() => {
        document.title = title + " · Pi Managed Agents";
    }, [title]);
    useEffect(() => {
        if (state === "idle" && previous.current && previous.current !== "idle") void reload();
        previous.current = state;
    }, [state, reload]);
    const syncing = useRef(false);
    useEffect(() => {
        if (syncing.current && feed?.revision) void reload();
        syncing.current = feed?.revision === null;
    }, [feed?.revision, reload]);
    useLayoutEffect(() => {
        drafts.set(id, draft);
        const box = input.current!;
        box.style.height = "auto";
        box.style.height = box.scrollHeight + "px";
    }, [draft, drafts, id]);
    useEffect(() => {
        if (!stopped.length || !path || state !== "idle") return;
        remember([]);
        void api<{ returned: string[] }>(path + "/mail", { action: "returned", ids: stopped })
            .then(({ returned }) => {
                if (returned.length) restore(returned.join("\n\n"));
            })
            .catch((e) => fail(explain(e)));
    }, [stopped, state, path]);

    async function run(action: () => Promise<void>) {
        if (busy) return;
        wait(true);
        fail("");
        try {
            await action();
        } catch (err) {
            fail(explain(err));
            if (err instanceof Refusal && err.code === 409) live.reconnect();
        } finally {
            wait(false);
        }
    }
    async function setAgent(patch: Partial<AgentSettings>) {
        if (path) {
            await api(path + "/agent", patch);
            return;
        }
        const next = { ...local, ...patch };
        const levels = models.find((m) => m.id === next.modelId)!.thinkingLevels;
        if (!levels.includes(next.thinkingLevel)) next.thinkingLevel = levels[0];
        setDraft((old) => ({ ...old, agent: next, retry: undefined }));
    }
    function openInstructions() {
        if (!path) return customize(local.instructions);
        void run(async () => customize((await api<AgentSettings>(path + "/agent")).instructions));
    }
    function changeAttachments(next?: Attachments) {
        fail("");
        setDraft((old) => ({ ...old, attachments: next, retry: undefined }));
        input.current?.focus();
    }
    function addFiles(files: FileList | null, pasted = false) {
        if (!files?.length || !filesEnabled || !name || changed || busy) return;
        try {
            const added = Array.from(files, (file) => stage(file, pasted));
            changeAttachments({ workspaceId, cwd, items: [...(batch?.items ?? []), ...added] });
        } catch (error) {
            fail(failure(error));
        }
    }
    function send(delivery: Mode) {
        if (frozen || !sendable || upload.current) return;
        void run(async () => {
            let next = draft;
            if (batch) {
                const controller = new AbortController();
                upload.current = controller;
                const items = batch.items.slice();
                let filename = "";
                try {
                    for (const [i, item] of items.entries()) {
                        if (item.path) continue;
                        filename = item.name;
                        const progress = (percent: number) => setTransfer({ id: item.id, percent });
                        progress(0);
                        const saved = await saveAttachment(base, batch, item, progress, controller.signal);
                        controller.signal.throwIfAborted();
                        items[i] = { ...item, path: saved };
                        next = { ...next, attachments: { ...batch, items: items.slice() } };
                        setDraft(next);
                    }
                } catch (err) {
                    fail(
                        controller.signal.aborted
                            ? "已取消发送，已上传的文件保留在工作区"
                            : filename + " · " + failure(err),
                    );
                    return;
                } finally {
                    setTransfer(undefined);
                    upload.current = null;
                }
            }
            const content = [next.text, ...(next.attachments?.items.map((item) => item.path) ?? [])]
                .filter(Boolean)
                .join("\n");
            const attempt =
                next.retry?.content === content &&
                next.retry.mode === delivery &&
                next.retry.workspaceId === workspaceId &&
                next.retry.cwd === cwd
                    ? next.retry
                    : {
                          sessionId: id || crypto.randomUUID(),
                          requestKey: crypto.randomUUID(),
                          content,
                          agent: id ? undefined : next.agent,
                          mode: delivery,
                          workspaceId,
                          cwd,
                      };
            setDraft({ ...next, mode: delivery, retry: attempt });
            const receipt = await api<{ sessionId: string }>(
                path ? path + "/messages" : base + "sessions",
                attempt,
            );
            if (drafts.get(id)?.retry === attempt) drafts.delete(id);
            setDraft({ text: "", mode: "steer" });
            if (!id) {
                await reload();
                if (mounted.current) open(receipt.sessionId);
            } else {
                void reload();
                input.current?.focus();
            }
        });
    }
    function command() {
        if (!control || frozen) return;
        void run(async () => {
            const stopping = control.action === "stop";
            const reply = await api<{ status: string }>(path + (stopping ? "/stop" : "/continue"), {
                turnId: control.target,
            });
            if (reply.status === "stale" || reply.status === "nothing_to_continue") throw new Refusal(409);
            if (stopping && feed) remember(feed.pending.map((m) => m.messageId));
            await reload();
        });
    }
    const edit: EditMail = (item, change) =>
        void run(async () => {
            const reply = await api<{ content?: string }>(path + "/mail", {
                messageId: item.messageId,
                ...change,
            });
            if (reply.content) {
                restore(reply.content);
                await reload();
            }
        });
    function history(action: "fork" | "prune", position: number) {
        if (!feed?.revision) return;
        if (action === "prune") return confirm({ position, revision: feed.revision });
        void run(async () => {
            const result = await api<{ sessionId: string }>(path + "/fork", {
                position,
                sessionId: crypto.randomUUID(),
            });
            await reload();
            if (mounted.current) open(result.sessionId);
        });
    }
    const hint = offline
        ? "正在重连…"
        : !session
          ? "新会话"
          : !status
            ? "正在连接…"
            : status.stopRequested
              ? "正在停止…"
              : feed?.revision === null
                ? "正在同步…"
                : status.paused
                  ? "已停止"
                  : { idle: "空闲", queued: "排队中", sleeping: "等待中", running: "正在运行" }[status.state];
    return (
        <>
            <header className="row">
                <button id="open" className="icon" title="打开侧栏" onClick={sidebar}>
                    <PanelLeftOpen />
                </button>
                {parent && (
                    <button className="icon return-parent" title={"返回上级 · " + (parent.title || "main")}
                        aria-label="返回上级会话" onClick={() => open(parent.sessionId)}>
                        <ArrowUpLeft />
                    </button>
                )}
                <h1 title={title}>{parent ? tree.addresses.get(id) : title}</h1>
                <span className="divider" />
                <button
                    className="location"
                    title={active ? "空闲后可以更改工作区" : "选择工作区"}
                    disabled={active || frozen}
                    onClick={() => choose(true)}
                >
                    <Folder />
                    <span>{name ?? "重新选择工作区"}</span>
                    <ChevronDown />
                </button>
                <span className="fill" />
                {mcpEnabled && name && (
                    <button className="browse" aria-label="管理 MCP" title="管理 MCP" onClick={()=>manageConnections(workspaceId)}>
                        <Plug/><span>MCP</span>
                    </button>
                )}
                {filesEnabled && name && (
                    <button className="browse" aria-label="管理 Skill" title="管理 Skill" onClick={()=>manageSkills(workspaceId)}>
                        <BookOpen/><span>Skill</span>
                    </button>
                )}
                {path && (
                    <button className="browse" title="定时任务" aria-label="定时任务" onClick={()=>plans(true)}>
                        <CalendarClock /><span>定时任务</span>
                    </button>
                )}
                {filesEnabled && name && (
                    <button
                        className="browse"
                        title="工作区文件"
                        onClick={() => browse(workspaceId)}
                        disabled={busy}
                    >
                        <FolderOpen /> 文件
                    </button>
                )}
                <button className="icon mobile" title="新会话" onClick={() => open("")}>
                    <Plus />
                </button>
            </header>
            {!path ? (
                <div className="empty welcome">
                    <Logo />
                    <h1>今天想做什么？</h1>
                </div>
            ) : feed ? (
                <Thread live={live} feed={feed} nav={{ current: session!, tree, open, sessionPath: path }}
                    edit={active || frozen ? undefined : history} />
            ) : (
                <div className="empty muted">{offline ? "连接已断开，正在重试…" : "正在加载会话…"}</div>
            )}
            <div className="bottom">
                <div className="column">
                    {(!name || unavailableDirectory) && !active && (
                        <div className="row workspace-issue" role="alert">
                            <span>
                                {!name
                                    ? "工作区已不可用，请重新选择。"
                                    : "无法进入工作目录 " + cwd + "，本次执行已结束。"}
                            </span>
                            <button className="link" disabled={frozen} onClick={() => choose(true)}>
                                {name ? "重新选择目录" : "选择工作区"}
                            </button>
                        </div>
                    )}
                    {name && control && control.action !== "stop" && (
                        <button id="resume" disabled={frozen} onClick={command}>
                            <Play />
                            {control.action === "mail" ? "处理待收消息" : "继续运行"}
                        </button>
                    )}
                    {error && (
                        <div className="row issue" role="alert">
                            {error}
                            <button onClick={() => fail("")}>
                                <X />
                            </button>
                        </div>
                    )}
                    {!!feed?.pending.length && (
                        <Queue items={feed.pending} read={feed.read} edit={edit} disabled={frozen} />
                    )}
                    <div
                        className={"composer" + (dragging ? " file-over" : "")}
                        onDragOver={(event) => {
                            if (!event.dataTransfer.types.includes("Files")) return;
                            event.preventDefault();
                            const allowed = filesEnabled && name && !changed && !busy;
                            event.dataTransfer.dropEffect = allowed ? "copy" : "none";
                            drag(!!allowed);
                        }}
                        onDragLeave={(event) => {
                            if (
                                !(event.relatedTarget instanceof Node) ||
                                !event.currentTarget.contains(event.relatedTarget)
                            )
                                drag(false);
                        }}
                        onDrop={(event) => {
                            if (!event.dataTransfer.types.includes("Files")) return;
                            event.preventDefault();
                            drag(false);
                            if (
                                Array.from(event.dataTransfer.items).some(
                                    (item) => item.webkitGetAsEntry?.()?.isDirectory,
                                )
                            ) {
                                fail("请选择文件，暂不支持拖入文件夹");
                                return;
                            }
                            addFiles(event.dataTransfer.files);
                        }}
                    >
                        {batch && (
                            <AttachmentTray
                                batch={batch}
                                busy={busy}
                                transfer={transfer}
                                changed={changed}
                                remove={(id) => {
                                    const items = batch.items.filter((item) => item.id !== id);
                                    changeAttachments(items.length ? { ...batch, items } : undefined);
                                }}
                                cancel={() => upload.current?.abort()}
                                retarget={() =>
                                    changeAttachments({
                                        workspaceId,
                                        cwd,
                                        items: batch.items.map((item) => ({ ...item, path: undefined })),
                                    })
                                }
                            />
                        )}
                        {dragging && (
                            <div className="drop-label">
                                <Paperclip />
                                松开以添加附件
                            </div>
                        )}
                        <textarea
                            aria-label="消息"
                            placeholder={
                                filesEnabled ? "输入消息，粘贴截图或拖入文件…" : "输入消息，或继续追问…"
                            }
                            ref={input}
                            autoFocus
                            rows={1}
                            value={draft.text}
                            readOnly={busy}
                            onPaste={(event) => {
                                if (!filesEnabled || !event.clipboardData.files.length) return;
                                event.preventDefault();
                                addFiles(event.clipboardData.files, true);
                            }}
                            onChange={(e) => setDraft({ ...draft, text: e.target.value, retry: undefined })}
                            onKeyDown={(e) => {
                                if (e.nativeEvent.isComposing || e.keyCode === 229) return;
                                if (e.key === "Escape" && stop) {
                                    e.preventDefault();
                                    command();
                                }
                                if (
                                    e.key !== "Enter" ||
                                    e.shiftKey ||
                                    window.matchMedia("(pointer:coarse)").matches
                                )
                                    return;
                                e.preventDefault();
                                send(e.altKey ? "followUp" : mode);
                            }}
                        />
                        <div className="row controls">
                            {filesEnabled && (
                                <>
                                    <input
                                        type="file"
                                        hidden
                                        multiple
                                        ref={picker}
                                        onChange={(event) => {
                                            addFiles(event.currentTarget.files);
                                            event.currentTarget.value = "";
                                        }}
                                    />
                                    <button
                                        className="icon attach"
                                        aria-label="添加附件"
                                        title="添加附件，支持粘贴截图和拖入文件"
                                        disabled={busy || changed || !name}
                                        onClick={() => picker.current?.click()}
                                    >
                                        <Paperclip />
                                    </button>
                                </>
                            )}
                            <span className={"row status" + (active ? " doing" : "")}>
                                <i className="dot" />
                                {hint}
                            </span>
                            <button
                                className="cwd"
                                title={cwd}
                                disabled={active || frozen}
                                onClick={() => choose(true)}
                            >
                                {cwd}
                            </button>
                            <AgentControls
                                models={models}
                                selection={selection}
                                disabled={frozen}
                                active={active}
                                change={(patch) => void run(() => setAgent(patch))}
                                customize={openInstructions}
                            />
                            <span className="fill" />
                            <label className="row mode">
                                {mode === "steer" ? <CornerRightUp /> : <ListEnd />}
                                <select
                                    aria-label="投递方式"
                                    value={mode}
                                    disabled={busy}
                                    onChange={(e) => setDraft({ ...draft, mode: e.target.value as Mode })}
                                >
                                    <option value="steer">即时引导</option>
                                    <option value="followUp">排队跟进</option>
                                </select>
                                <ChevronDown />
                            </label>
                            <button
                                id="send"
                                className={stop ? "stop" : ""}
                                title={stop ? "停止" : "发送"}
                                aria-label={stop ? "停止" : "发送"}
                                disabled={frozen || (!stop && !sendable)}
                                onClick={() => (stop ? command() : send(mode))}
                            >
                                {stop ? <Square size={13} fill="currentColor" /> : <ArrowUp />}
                            </button>
                        </div>
                    </div>
                </div>
            </div>
            {connections && connections === workspaceId && name && (
                <Dialog title="管理 MCP" close={()=>manageConnections(undefined)}>
                    <Suspense fallback={<p className="muted">正在读取连接…</p>}>
                        <Connections key={workspaceId} path={base+"workspaces/"+workspaceId+"/mcp"} workspace={name}/>
                    </Suspense>
                </Dialog>
            )}
            {skills && skills === workspaceId && name && (
                <Dialog title="管理 Skill" close={()=>manageSkills(undefined)}>
                    <Suspense fallback={<p className="muted">正在读取目录…</p>}>
                        <Skills path={base+"workspaces/"+workspaceId+"/skills"} workspace={name}/>
                    </Suspense>
                </Dialog>
            )}
            {path && showPlans && (
                <Dialog title="定时任务" close={()=>plans(false)}>
                    <Suspense fallback={<p className="muted">正在读取计划…</p>}>
                        <Schedules path={path+"/schedules"} version={live.plansVersion} paused={!!status?.paused} />
                    </Suspense>
                </Dialog>
            )}
            {instructions !== undefined && (
                <Instructions
                    text={instructions}
                    active={active}
                    save={(instructions) => setAgent({ instructions })}
                    close={() => customize(undefined)}
                />
            )}
            {files && files === workspaceId && name && (
                <Dialog title="工作区文件" close={() => browse(undefined)}>
                    <WorkspaceFiles
                        base={base + "workspaces/" + workspaceId}
                        name={name}
                        insert={(path) => {
                            browse(undefined);
                            setDraft((old) => ({
                                ...old,
                                text: [old.text, path].filter(Boolean).join("\n"),
                                retry: undefined,
                            }));
                            requestAnimationFrame(() => input.current?.focus());
                        }}
                    />
                </Dialog>
            )}
            {workspace && (
                <ChooseWorkspace
                    current={{ workspaceId, cwd }}
                    base={base}
                    workspaces={workspaces}
                    sessions={sessions}
                    reload={reload}
                    filesEnabled={filesEnabled}
                    close={() => choose(false)}
                    save={async (choice) => {
                        try {
                            if (path) await api(path + "/workspace", choice);
                            else setDraft({ ...draft, workspace: choice });
                        } finally {
                            await reload();
                        }
                    }}
                />
            )}
            {prune && (
                <Dialog title="删除这条回答之后的内容？" close={() => confirm(undefined)}>
                    <p>
                        保留这条回答和之前的历史。之后的消息和由它们创建的子 Agent
                        都会删除。独立分支和工作区文件会保留。
                    </p>
                    <div className="row">
                        <button className="secondary" onClick={() => confirm(undefined)}>
                            取消
                        </button>
                        <button
                            className="primary danger"
                            onClick={() => {
                                confirm(undefined);
                                void run(async () => {
                                    await api(path + "/prune", { ...prune, requestKey: crypto.randomUUID() });
                                    await reload();
                                });
                            }}
                        >
                            确认删除
                        </button>
                    </div>
                </Dialog>
            )}
        </>
    );
}
