import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { accountAuthentication, type AccountOptions } from "./authentication.ts";
import { ControlError, TenantControl, uuid } from "./tenant-control.ts";
import { choices, type SessionDefaults } from "./agent-settings.ts";
import { SessionWakeNotifier } from "./session-wake-notifier.ts";
import { SessionEvents } from "./session-events.ts";
import type { LiveAccess } from "./live-session.ts";
import { fileClient, type FileService } from "./file-transfer.ts";
import { ScheduleError } from "./schedule-time.ts";
import { catalogEndpoint } from "./catalog-client.ts";
import { serveWeb } from "./web.ts";
import { transcriptImage, transcriptPage } from "./transcript.ts";

async function parseBody(req: IncomingMessage) {
    if (req.headers["content-type"]?.split(";")[0].trim().toLowerCase() !== "application/json")
        throw new ControlError(415);
    const chunks: Buffer[] = [];
    let length = 0;
    for await (const chunk of req) {
        length += chunk.length;
        if (length > 1024 * 1024) throw new ControlError(413);
        chunks.push(chunk);
    }
    let body: unknown;
    try {
        body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    } catch {
        throw new ControlError(400);
    }
    if (!body || typeof body !== "object" || Array.isArray(body)) throw new ControlError(400);
    return body as Record<string, unknown>;
}

export function createAccountServer(
    options: AccountOptions & { defaults: SessionDefaults; live?: LiveAccess; files?: FileService; mcpEnabled?: boolean },
) {
    const auth = accountAuthentication(options);
    const files = options.files && fileClient(options.files);
    const wake = new SessionWakeNotifier(options.pool.options);
    const control = new TenantControl(options.pool, options.defaults, wake);
    const events = new SessionEvents(options.pool, options.live);
    async function handle(req: IncomingMessage, res: ServerResponse) {
        const method = req.method;
        if (method !== "GET" && method !== "POST") throw new ControlError(405);
        if ((method === "POST" || req.headers.origin !== undefined) && req.headers.origin !== options.origin)
            throw new ControlError(403);
        const path = req.url?.split("?")[0].split("/").slice(1) ?? [];
        if (path[0] !== "v1") {
            if (method === "GET" && (await serveWeb(req.url!.split("?")[0], res, !!options.allowRegistration)))
                return;
            throw new ControlError(404);
        }
        const cookie = req.headers.cookie ?? "";
        if (path[1] === "auth" && path.length === 3 && method === "POST") {
            const body = await parseBody(req);
            const logout = path[2] === "logout" ? await auth.authenticate(cookie) : undefined;
            const reply = await auth.handle(path[2], body, cookie, req.socket.remoteAddress ?? "127.0.0.1");
            if (reply.ok && logout) await events.revoke(logout.loginId);
            return reply;
        }
        const identity = await auth.authenticate(cookie);
        if (!identity) throw new ControlError(401);
        if (method === "GET" && path.length === 2 && path[1] === "me")
            return Response.json({
                userId: identity.userId,
                username: identity.username,
                spaces: await control.spaces(identity.userId),
                models: choices(options.defaults),
                workspaceFiles: !!files,
                mcpEnabled: !!files && !!options.mcpEnabled,
            });
        if (path[1] !== "tenants" || path.length < 4) throw new ControlError(404);
        const actor = { tenantId: uuid(path[2]), userId: identity.userId };
        if (path.length === 6 && path[3] === "workspaces" && (path[5] === "skills" || path[5] === "mcp")) {
            if (!options.files || (path[5] === "mcp" && !options.mcpEnabled)) throw new ControlError(404);
            const viewer = { ...actor, loginId: identity.loginId, workspaceId: uuid(path[4]) };
            const command = method === "GET" ? { action: "list" } : await parseBody(req);
            return Response.json(
                await catalogEndpoint(options.files.url, options.files.secret, path[5], { viewer, command }, true),
            );
        }
        if (path.length === 6 && path[3] === "workspaces" && (path[5] === "files" || path[5] === "download")) {
            if (!files) throw new ControlError(404);
            const owner = { ...actor, loginId: identity.loginId, workspaceId: uuid(path[4]) };
            return files(req, res, owner, path[5] === "download");
        }
        if (method === "GET" && path.length === 7 && path[3] === "sessions" && path[5] === "images") {
            const position = Number(path[6]);
            if (!Number.isSafeInteger(position) || position < 1) throw new ControlError(400);
            const image = await transcriptImage(options.pool, actor, uuid(path[4]), position);
            res.writeHead(200, {
                "Content-Type": image.mimeType,
                "X-Content-Type-Options": "nosniff",
                "Cross-Origin-Resource-Policy": "same-origin",
                "Content-Security-Policy": "default-src 'none'; sandbox",
            }).end(Buffer.from(image.data, "base64"));
            return;
        }
        if (method === "GET" && path.length === 6 && path[3] === "sessions") {
            const query = new URLSearchParams(req.url?.split("?")[1]);
            const id = uuid(path[4]);
            if (path[5] === "messages") {
                const before = query.has("before") ? Number(query.get("before")) : undefined;
                if (before !== undefined && (!Number.isSafeInteger(before) || before < 1))
                    throw new ControlError(400);
                return Response.json((await transcriptPage(options.pool, actor, id, before)).page);
            }
            if (path[5] === "events") {
                const pending = query.getAll("pending");
                if (pending.length > 128) throw new ControlError(400);
                return events.subscribe(
                    res,
                    { ...identity, ...actor },
                    id,
                    pending.map(uuid),
                    query.get("live") === "1",
                );
            }
        }
        const data = await control.request(
            actor,
            method,
            path.slice(3),
            method === "POST" ? await parseBody(req) : {},
        );
        return Response.json(data);
    }
    const server = createServer(async (req, res) => {
        res.setHeader("Cache-Control", "no-store");
        try {
            const reply = await handle(req, res);
            if (!reply) return;
            res.statusCode = reply.status;
            const cookies = reply.headers.getSetCookie();
            if (cookies.length) res.setHeader("Set-Cookie", cookies);
            if (reply.headers.has("content-type"))
                res.setHeader("Content-Type", reply.headers.get("content-type")!);
            res.end(Buffer.from(await reply.arrayBuffer()));
        } catch (error) {
            if (res.headersSent || res.destroyed) return res.destroy();
            const code = (error as { code?: string })?.code;
            res.statusCode =
                error instanceof ControlError || error instanceof ScheduleError
                    ? error.status
                    : code === "PMA07"
                      ? 403
                      : ["PMA03", "PMA04", "PMA05", "PMA06", "PMA08", "23505", "23503"].includes(code ?? "")
                        ? 409
                        : 503;
            res.end();
        }
    });
    return {
        server,
        async close() {
            await events.close();
            if (server.listening)
                await new Promise<void>((resolve, reject) => server.close((e) => (e ? reject(e) : resolve())));
            await wake.close();
        },
    };
}
