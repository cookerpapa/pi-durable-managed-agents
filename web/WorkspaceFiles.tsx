import { useEffect, useRef, useState } from "react";
import { ArrowUp, Download, FileText, Folder, RefreshCw, Upload } from "lucide-react";
import { api, explain, Refusal } from "./feed.ts";

type Item = { name: string; kind: "directory" | "file" | "other"; size: number | null };
type Listing = { items: Item[]; after: string | null };
type Props = { base: string; name: string } & (
    | { insert: (path: string) => void; choose?: never }
    | { choose: (path: string) => void; insert?: never }
);

function size(bytes: number) {
    if (bytes < 1024) return bytes + " B";
    const unit = Math.min(Math.floor(Math.log2(bytes) / 10), 4);
    return +(bytes / 1024 ** unit).toFixed(1) + " " + ["B", "KiB", "MiB", "GiB", "TiB"][unit];
}

function upload(url: string, file: File, percent: (n: number) => void, signal: AbortSignal) {
    if (file.size > 256 * 1024 * 1024) throw new Refusal(413);
    return new Promise<void>((resolve, reject) => {
        const req = new XMLHttpRequest();
        req.open("POST", "/v1/" + url);
        req.setRequestHeader("Content-Type", "application/octet-stream");
        req.upload.onprogress = (event) => {
            if (event.total) percent(Math.round((100 * event.loaded) / event.total));
        };
        const cancel = () => req.abort();
        signal.addEventListener("abort", cancel, { once: true });
        req.onloadend = () => {
            signal.removeEventListener("abort", cancel);
            if (req.status === 401) window.dispatchEvent(new Event("signed-out"));
            if (req.status === 201) resolve();
            else reject(new Refusal(req.status));
        };
        req.send(file);
    });
}

function failure(error: unknown) {
    if (error instanceof Refusal) {
        switch (error.code) {
            case 400:
                return "请检查文件名和所在目录";
            case 409:
                return "已有同名项目，已保留原文件";
            case 413:
                return "单个文件不能超过 256 MiB";
            case 507:
                return "工作区空间不足";
            case 0:
            case 503:
                return "无法确认上传结果，请刷新检查";
        }
    }
    return explain(error);
}

export function WorkspaceFiles({ base, name, insert, choose }: Props) {
    const [dir, setDir] = useState("");
    const [page, setPage] = useState<Listing>();
    const [loading, load] = useState(false);
    const [error, fail] = useState("");
    const [progress, report] = useState("");
    const [notice, note] = useState("");
    const [dragging, drag] = useState(false);
    const picker = useRef<HTMLInputElement>(null);
    const current = useRef<AbortController | null>(null);
    const list = useRef<HTMLDivElement>(null);
    const full = (file: string) => (dir ? dir + "/" + file : file);
    const url = (path: string) => base + "/files?path=" + encodeURIComponent(path);

    async function refresh(path: string, after?: string) {
        current.current?.abort();
        const controller = new AbortController();
        current.current = controller;
        fail("");
        load(true);
        if (!after) {
            setPage(undefined);
            setDir(path);
            list.current?.scrollTo(0, 0);
        }
        try {
            const next = await api<Listing>(
                url(path) + (after ? "&after=" + encodeURIComponent(after) : ""),
                undefined,
                controller.signal,
            );
            if (controller.signal.aborted) return;
            setPage((old) => (after && old ? { ...next, items: old.items.concat(next.items) } : next));
        } catch (e) {
            if (!controller.signal.aborted) fail(explain(e));
        } finally {
            if (!controller.signal.aborted) load(false);
        }
    }
    useEffect(() => {
        void refresh("");
        return () => current.current?.abort();
    }, [base]);

    function open(path: string) {
        note("");
        void refresh(path);
    }

    async function add(files: File[]) {
        if (!files.length || progress || loading || !page) return;
        const controller = new AbortController();
        current.current = controller;
        note("");
        const failed: string[] = [];
        for (const [i, file] of files.entries()) {
            const label = (files.length > 1 ? i + 1 + "/" + files.length + " · " : "") + file.name;
            report(label);
            try {
                await upload(
                    url(full(file.name)),
                    file,
                    (n) => report(label + (n === 100 ? " · 正在保存" : " · " + n + "%")),
                    controller.signal,
                );
            } catch (e) {
                failed.push(file.name + " · " + failure(e));
            }
            if (controller.signal.aborted) return;
        }
        report("");
        const saved = files.length - failed.length;
        note([saved ? "已上传 " + saved + " 个文件" : "", ...failed].filter(Boolean).join("\n"));
        await refresh(dir);
    }

    const busy = !!progress || loading;
    const items = choose ? page?.items.filter((file) => file.kind === "directory") : page?.items;
    return (
        <div
            className={"files" + (dragging ? " dragging" : "")}
            onDragOver={(e) => {
                e.preventDefault();
                drag(!choose && !busy && !!page);
            }}
            onDragLeave={(e) => {
                if (!(e.relatedTarget instanceof Node) || !e.currentTarget.contains(e.relatedTarget))
                    drag(false);
            }}
            onDrop={(e) => {
                e.preventDefault();
                drag(false);
                if (!choose) void add(Array.from(e.dataTransfer.files));
            }}
        >
            <div className="row files-bar">
                <button
                    className="icon"
                    title="上一级"
                    disabled={!dir || busy}
                    onClick={() => open(dir.split("/").slice(0, -1).join("/"))}
                >
                    <ArrowUp />
                </button>
                <div className="files-path fill">
                    <div className="tiny" title={name}>
                        {name}
                    </div>
                    <bdi title={"/workspace/" + dir}>
                        /workspace/
                        <wbr />
                        {dir}
                    </bdi>
                </div>
                <button className="icon" title="刷新目录" disabled={busy} onClick={() => open(dir)}>
                    <RefreshCw />
                </button>
                {!choose && (
                    <>
                        <input
                            type="file"
                            multiple
                            hidden
                            ref={picker}
                            onChange={(e) => {
                                void add(Array.from(e.target.files ?? []));
                                e.target.value = "";
                            }}
                        />
                        <button
                            className="primary"
                            disabled={busy || !page}
                            onClick={() => picker.current?.click()}
                        >
                            <Upload /> 上传
                        </button>
                    </>
                )}
            </div>
            <div className="files-list" ref={list}>
                {items?.map((file) => (
                    <div className="row file-row" key={file.name}>
                        {file.kind === "directory" ? (
                            <button
                                className="file-folder"
                                disabled={busy}
                                onClick={() => open(full(file.name))}
                            >
                                <Folder />
                                <bdi title={file.name}>{file.name}</bdi>
                            </button>
                        ) : (
                            <>
                                <FileText className="muted" />
                                <bdi className="fill" title={file.name}>
                                    {file.name}
                                </bdi>
                                {file.size === null ? (
                                    <span className="tiny">特殊文件</span>
                                ) : (
                                    <>
                                        <span className="tiny">{size(file.size)}</span>
                                        <button
                                            className="file-insert"
                                            title="将路径填入消息"
                                            disabled={!!progress}
                                            onClick={() => insert?.("/workspace/" + full(file.name))}
                                        >
                                            引用
                                        </button>
                                        <a
                                            className="icon"
                                            download
                                            title="下载"
                                            href={
                                                "/v1/" +
                                                base +
                                                "/download?path=" +
                                                encodeURIComponent(full(file.name))
                                            }
                                        >
                                            <Download />
                                        </a>
                                    </>
                                )}
                            </>
                        )}
                    </div>
                ))}
                {error ? (
                    <p role="alert">{error}</p>
                ) : loading ? (
                    <p>正在读取…</p>
                ) : !items?.length ? (
                    <p>{choose ? (page?.after ? "这一页没有目录" : "没有下级目录") : "目录为空，可拖入文件"}</p>
                ) : null}
                {page?.after && (
                    <button className="link" disabled={busy} onClick={() => void refresh(dir, page.after!)}>
                        加载更多
                    </button>
                )}
            </div>
            {choose ? (
                <div className="row files-notice">
                    <button
                        className="primary"
                        disabled={!page || busy || !!error}
                        onClick={() => choose(dir ? "/workspace/" + dir : "/workspace")}
                    >
                        选用当前目录
                    </button>
                </div>
            ) : (
                <div className="files-notice" role="status">
                    {progress || notice || "可拖入文件，单个文件上限 256 MiB。已有文件不会被覆盖。"}
                </div>
            )}
        </div>
    );
}
