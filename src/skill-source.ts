import { createHash } from "node:crypto";
import { ControlError } from "./tenant-control.ts";

export type SkillScope = "workspace" | "user";
export type SkillItem = { name: string; description: string; scope: SkillScope; path: string };
export type SkillRequest =
    | { action: "list" | "refresh" }
    | { action: "remove"; scope: SkillScope; name: string }
    | { action: "install"; scope: SkillScope; source: string; ref?: string };
export type PackageFile = { path: string; data: string; executable: boolean };

function check(ok: unknown): asserts ok {
    if (!ok) throw new ControlError(400);
}

function validPath(path: string) {
    const parts = path.split("/");
    return (
        parts.length <= 12 &&
        parts.every(
            (s) =>
                s &&
                s !== "." &&
                s !== ".." &&
                s !== ".git" &&
                Buffer.byteLength(s) <= 255 &&
                !/[\\\x00-\x1f\x7f]/.test(s),
        )
    );
}

export function skillRequest(value: unknown): SkillRequest {
    check(value && typeof value === "object" && !Array.isArray(value));
    const args = value as Record<string, unknown>;
    const { action, name, scope = "workspace" } = args;
    let { source, ref } = args;
    const only = (...keys: string[]) =>
        check(Object.keys(args).every((k) => k === "action" || keys.includes(k)));
    check(scope === "workspace" || scope === "user");
    if (action === "list" || action === "refresh") {
        only();
        return { action };
    }
    if (action === "remove") {
        only("name", "scope");
        check(typeof name === "string" && name.length <= 64 && /^[\p{L}\p{N}-]+$/u.test(name));
        return { action, name, scope };
    }
    only("source", "scope", "ref");
    check(action === "install" && typeof source === "string" && source.length <= 1024);
    if (source.startsWith("https://github.com/")) {
        const url = /^https:\/\/github\.com\/([\w-]+\/[\w.-]+)(?:\/tree\/([\w.-]+)\/(.+?))?\/?$/.exec(source);
        check(url && !(url[2] && ref !== undefined));
        if (url[2]) ref = url[2];
        source = url[1] + (url[3] ? "/" + url[3] : "");
    }
    check(typeof source === "string");
    if (source.startsWith("/workspace/")) {
        check(ref === undefined && validPath(source.slice(11)));
    } else {
        const [owner, repo, ...path] = source.split("/");
        check(
            /^[a-zA-Z0-9-]{1,39}$/.test(owner) &&
                !!repo &&
                /^[\w.-]{1,100}$/.test(repo) &&
                repo !== "." &&
                repo !== "..",
        );
        check(!path.length || validPath(path.join("/")));
        check(
            ref === undefined ||
                (typeof ref === "string" && /^[a-zA-Z0-9_./-]{1,160}$/.test(ref) && validPath(ref)),
        );
    }
    return { action, source, scope, ...(ref !== undefined && { ref }) };
}

async function get(url: string, limit: number, signal: AbortSignal, accept: string, fallback?: string) {
    const request = async (target: string, media: string, timeout: number) => {
        const response = await fetch(target, {
            redirect: "error",
            signal: AbortSignal.any([signal, AbortSignal.timeout(timeout)]),
            headers: { accept: media, "user-agent": "pi-managed-agents" },
        });
        if (!response.ok || !response.body) {
            await response.body?.cancel();
            if (response.status >= 500) throw Error("GitHub temporarily unavailable");
            throw new ControlError(response.status === 404 ? 404 : 503);
        }
        let size = 0;
        const chunks: Buffer[] = [];
        for await (const data of response.body) {
            size += data.byteLength;
            if (size > limit) throw new ControlError(413);
            chunks.push(Buffer.from(data));
        }
        return Buffer.concat(chunks);
    };
    try {
        return await request(url, accept, fallback ? 6000 : 15000);
    } catch (error) {
        if (signal.aborted || error instanceof ControlError) throw error;
        return fallback
            ? request(fallback, "application/vnd.github.raw+json", 15000)
            : request(url, accept, 15000);
    }
}

export async function githubSkill(source: string, ref = "HEAD") {
    const input = skillRequest({ action: "install", source, ref });
    check(input.action === "install" && !input.source.startsWith("/"));
    const [owner, repo, ...dirs] = source.split("/");
    const prefix = dirs.length ? dirs.join("/") + "/" : "";
    const api = "https://api.github.com/repos/" + owner + "/" + repo;
    const signal = AbortSignal.timeout(60_000);
    const commit = (
        await get(api + "/commits/" + encodeURIComponent(ref), 80, signal, "application/vnd.github.sha")
    )
        .toString()
        .trim();
    check(/^[0-9a-f]{40}$/.test(commit));
    const tree = JSON.parse(
        (
            await get(
                api + "/git/trees/" + commit + "?recursive=1",
                8 << 20,
                signal,
                "application/vnd.github+json",
            )
        ).toString(),
    );
    check(!tree.truncated && Array.isArray(tree.tree));
    let bytes = 0;
    const sources: { file: string; sha: string; size: number; mode: string }[] = [];
    for (const item of tree.tree) {
        if (!item.path.startsWith(prefix) || item.type === "tree") continue;
        const file = item.path.slice(prefix.length);
        check(item.type === "blob" && ["100644", "100755"].includes(item.mode) && validPath(file));
        check(/^[0-9a-f]{40}$/.test(item.sha) && Number.isSafeInteger(item.size) && item.size >= 0);
        bytes += item.size;
        if (item.size > 2 << 20 || bytes > 8 << 20 || sources.length >= 128) throw new ControlError(413);
        sources.push({ file, sha: item.sha, size: item.size, mode: item.mode });
    }
    if (!sources.some((item) => item.file === "SKILL.md")) throw new ControlError(404);
    const files: PackageFile[] = [];
    for (let i = 0; i < sources.length; i += 4) {
        const part = await Promise.all(
            sources.slice(i, i + 4).map(async (item) => {
                const path = prefix + item.file;
                const url =
                    "https://raw.githubusercontent.com/" +
                    owner +
                    "/" +
                    repo +
                    "/" +
                    commit +
                    "/" +
                    path.split("/").map(encodeURIComponent).join("/");
                const data = await get(
                    url,
                    item.size,
                    signal,
                    "application/octet-stream",
                    api + "/git/blobs/" + item.sha,
                );
                check(
                    data.length === item.size &&
                        createHash("sha1")
                            .update("blob " + data.length + "\0")
                            .update(data)
                            .digest("hex") === item.sha,
                );
                return { path: item.file, data: data.toString("base64"), executable: item.mode === "100755" };
            }),
        );
        files.push(...part);
    }
    return { files, commit };
}
