import { request as http, type IncomingMessage, type ServerResponse } from "node:http";
import { request as https } from "node:https";
import { pipeline } from "node:stream/promises";
import { ControlError } from "./tenant-control.ts";

export type FileAccess = { tenantId: string; userId: string; loginId: string; workspaceId: string };
export type FileService = { url: string; secret: string };
export const maxUpload = 256 * 1024 * 1024;

export function uploadSize(req: IncomingMessage) {
    if (req.headers["content-type"] !== "application/octet-stream" || req.headers["content-encoding"])
        throw new ControlError(415);
    if (req.headers["content-length"] === undefined) throw new ControlError(411);
    const length = Number(req.headers["content-length"]);
    if (!Number.isSafeInteger(length) || length < 0 || length > maxUpload) throw new ControlError(413);
    return length;
}

export function fileClient({ url, secret }: FileService) {
    const endpoint = new URL(url);
    if (
        endpoint.origin !== url ||
        secret.length < 32 ||
        (endpoint.protocol !== "https:" &&
            !(endpoint.protocol === "http:" && ["127.0.0.1", "localhost", "[::1]"].includes(endpoint.hostname)))
    )
        throw Error("Invalid private file service endpoint");

    return async (req: IncomingMessage, res: ServerResponse, owner: FileAccess, download: boolean) => {
        const upload = req.method === "POST";
        if (upload && download) throw new ControlError(405);
        const query = new URL(req.url!, "http://localhost").searchParams;
        const path = query.get("path") ?? "";
        const target = new URL("/files", endpoint);
        target.search = new URLSearchParams({
            ...owner,
            path,
            after: query.get("after") ?? "",
            operation: upload ? "publish" : download ? "download" : "list",
        }).toString();
        const headers: Record<string, string> = { authorization: "Bearer " + secret };
        if (upload) {
            headers["content-length"] = String(uploadSize(req));
            headers["content-type"] = "application/octet-stream";
        }
        const send = target.protocol === "https:" ? https : http;
        const upstream = send(target, { method: req.method, headers, agent: false });
        const abort = () => upstream.destroy();
        req.once("aborted", abort);
        res.once("close", abort);
        upstream.setTimeout(120000, abort);
        try {
            const reply = await new Promise<IncomingMessage>((resolve, reject) => {
                upstream.once("error", reject);
                upstream.once("response", resolve);
                if (upload) req.pipe(upstream);
                else upstream.end();
            });
            const code = reply.statusCode!;
            if (code !== 200 && code !== 201) {
                reply.resume();
                throw new ControlError(code >= 400 && code <= 599 ? code : 503);
            }
            res.statusCode = code;
            res.setHeader("X-Content-Type-Options", "nosniff");
            if (download) {
                const filename = encodeURIComponent(path.split("/").at(-1)!).replace(
                    /['()*]/g,
                    (c) => "%" + c.charCodeAt(0).toString(16),
                );
                res.setHeader("Content-Type", "application/octet-stream");
                res.setHeader("Content-Disposition", "attachment; filename*=UTF-8''" + filename);
                res.setHeader("Content-Security-Policy", "default-src 'none'; sandbox");
                res.setHeader("Content-Length", reply.headers["content-length"]!);
            } else res.setHeader("Content-Type", "application/json; charset=utf-8");
            await pipeline(reply, res);
        } finally {
            req.off("aborted", abort);
            res.off("close", abort);
            upstream.destroy();
        }
    };
}
