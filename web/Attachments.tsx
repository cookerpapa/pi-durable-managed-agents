import { useEffect, useRef, useState } from "react";
import { FileText, X } from "lucide-react";
import { Refusal } from "./feed.ts";
import { maxUpload, size, upload } from "./upload.ts";
import "./attachments.css";

export type Attachment = { id: string; file: File; name: string; path?: string };
export type Attachments = { workspaceId: string; cwd: string; items: Attachment[] };
export type Transfer = { id: string; percent: number };

export function stage(file: File, pasted: boolean): Attachment {
    if (file.size > maxUpload) throw new Refusal(413);
    const id = crypto.randomUUID();
    let name = file.name;
    if (pasted && file.type.startsWith("image/") && (!name || /^image(?:\.\w+)?$/i.test(name))) {
        const extension = /^image\/(png|jpe?g|webp|gif|bmp)$/.exec(file.type)?.[1] ?? "img";
        name = "screenshot-" + id.slice(0, 8) + "." + extension;
    }
    if (
        !name ||
        name === "." ||
        name === ".." ||
        /[\x00-\x1f\x7f/\\]/.test(name) ||
        new TextEncoder().encode(name).length > 255
    )
        throw new Refusal(400);
    return { id, name, file };
}

function alternateName({ name, id }: Attachment) {
    const dot = name.lastIndexOf(".");
    const ext = dot > 0 && name.length - dot <= 16 ? name.slice(dot) : "";
    const stem = Array.from(name.slice(0, name.length - ext.length));
    const suffix = "-" + id.slice(0, 8) + ext;
    const encoder = new TextEncoder();
    while (encoder.encode(stem.join("") + suffix).length > 255) stem.pop();
    return stem.join("") + suffix;
}

export async function saveAttachment(
    base: string,
    batch: Attachments,
    item: Attachment,
    progress: (n: number) => void,
    signal: AbortSignal,
) {
    const dir = batch.cwd
        .split("/")
        .slice(2)
        .filter((p) => p && p !== ".");
    const save = async (name: string) => {
        const relative = [...dir, name].join("/");
        const url = base + "workspaces/" + batch.workspaceId + "/files?path=" + encodeURIComponent(relative);
        const saved = await upload(url, item.file, progress, signal);
        if (saved !== relative) throw new Refusal(503);
        return "/workspace/" + saved;
    };
    try {
        return await save(item.name);
    } catch (error) {
        if (!(error instanceof Refusal && error.code === 409)) throw error;
        progress(0);
        return save(alternateName(item));
    }
}

function Thumbnail({ file }: { file: File }) {
    const [url, preview] = useState<string>();
    useEffect(() => {
        if (!/^image\/(png|jpe?g|gif|webp|bmp)$/i.test(file.type) || file.size > 32 * 1024 * 1024) return;
        const src = URL.createObjectURL(file);
        preview(src);
        return () => URL.revokeObjectURL(src);
    }, [file]);
    return url ? <img src={url} alt="" onError={() => preview(undefined)} /> : <FileText />;
}

export function AttachmentTray({
    batch,
    transfer,
    changed,
    busy,
    remove,
    cancel,
    retarget,
}: {
    batch: Attachments;
    transfer?: Transfer;
    changed: boolean;
    busy: boolean;
    remove: (id: string) => void;
    cancel: () => void;
    retarget: () => void;
}) {
    const saved = batch.items.some((item) => item.path);
    const list = useRef<HTMLDivElement>(null);
    useEffect(() => {
        const row = list.current?.querySelector('[aria-busy="true"]') ?? list.current?.lastElementChild;
        row?.scrollIntoView({ block: "nearest" });
    }, [batch.items.length, transfer?.id]);
    return (
        <div className="attachments">
            <div className="attachment-list" ref={list}>
                {batch.items.map((item) => {
                    const name = item.path?.split("/").at(-1) ?? item.name;
                    const active = transfer?.id === item.id;
                    return (
                        <div key={item.id} className="attachment" aria-busy={active}>
                            <Thumbnail file={item.file} />
                            <div className="fill">
                                <bdi title={item.path ?? name}>{name}</bdi>
                                <small>
                                    {active
                                        ? transfer.percent === 100
                                            ? "正在保存"
                                            : "上传中 " + transfer.percent + "%"
                                        : item.path
                                          ? "已上传"
                                          : size(item.file.size)}
                                </small>
                            </div>
                            {!busy && (
                                <button
                                    type="button"
                                    aria-label={"移除附件 " + name}
                                    title="移除附件"
                                    onClick={() => remove(item.id)}
                                >
                                    <X />
                                </button>
                            )}
                        </div>
                    );
                })}
            </div>
            <div className="attachment-note" role="status">
                {changed ? (
                    <>
                        <span>工作区或目录已更改</span>
                        <button disabled={busy} onClick={retarget}>
                            改用当前目录
                        </button>
                    </>
                ) : transfer ? (
                    <>
                        <span>正在上传到 {batch.cwd}</span>
                        <button onClick={cancel}>取消上传</button>
                    </>
                ) : saved ? (
                    <span>移除附件会保留已上传的文件</span>
                ) : (
                    <span title={batch.cwd}>发送时上传至 {batch.cwd} 并引用路径</span>
                )}
            </div>
        </div>
    );
}
