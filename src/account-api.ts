import { createServer, type IncomingMessage } from "node:http";
import { accountAuthentication, type AccountOptions } from "./authentication.ts";
import { ControlError, TenantControl, uuid, type SessionDefaults } from "./tenant-control.ts";
import { SessionWakeNotifier } from "./session-wake-notifier.ts";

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

export function createAccountServer(options: AccountOptions & { defaults: SessionDefaults }) {
    const auth = accountAuthentication(options);
    const wake = new SessionWakeNotifier(options.pool.options);
    const control = new TenantControl(options.pool, options.defaults, wake);
    async function handle(req: IncomingMessage) {
        const method = req.method;
        if (method !== "GET" && method !== "POST") throw new ControlError(405);
        if ((method === "POST" || req.headers.origin !== undefined) && req.headers.origin !== options.origin)
            throw new ControlError(403);
        const path = req.url?.split("?")[0].split("/").slice(1) ?? [];
        if (path[0] !== "v1") throw new ControlError(404);
        const cookie = req.headers.cookie ?? "";
        if (path[1] === "auth" && path.length === 3 && method === "POST") {
            return auth.handle(path[2], await parseBody(req), cookie, req.socket.remoteAddress ?? "127.0.0.1");
        }
        const identity = await auth.authenticate(cookie);
        if (!identity) throw new ControlError(401);
        if (method === "GET" && path.length === 2 && path[1] === "me")
            return Response.json({ ...identity, spaces: await control.spaces(identity.userId) });
        if (path[1] !== "tenants" || path.length < 4) throw new ControlError(404);
        const actor = { tenantId: uuid(path[2]), userId: identity.userId };
        const data = await control.request(actor, method, path.slice(3), method === "POST" ? await parseBody(req) : {});
        return Response.json(data);
    }
    const server = createServer(async (req, res) => {
        res.setHeader("Cache-Control", "no-store");
        try {
            const reply = await handle(req);
            res.statusCode = reply.status;
            const cookies = reply.headers.getSetCookie();
            if (cookies.length) res.setHeader("Set-Cookie", cookies);
            if (reply.headers.has("content-type")) res.setHeader("Content-Type", reply.headers.get("content-type")!);
            res.end(Buffer.from(await reply.arrayBuffer()));
        } catch (error) {
            const code = (error as { code?: string })?.code;
            res.statusCode =
                error instanceof ControlError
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
            if (server.listening)
                await new Promise<void>((resolve, reject) => server.close((e) => (e ? reject(e) : resolve())));
            await wake.close();
        },
    };
}
