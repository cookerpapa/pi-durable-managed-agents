import { lookup } from "node:dns/promises";
import { request } from "node:https";
import { BlockList, isIP } from "node:net";
import { Readable } from "node:stream";
import {
    McpClient,
    StreamableHttpTransport,
    normalizeMcpInputSchema,
    isMcpInputSchemaDeclarable,
    type McpFetch,
} from "@earendil-works/pi-mcp";
import { publicEgress } from "./public-egress.ts";
import { ControlError } from "./tenant-control.ts";

export type McpTool = { name: string; description: string; parameters: Record<string, unknown> };
export type McpTarget = { endpoint: string; token: string };
export type McpRemote = {
    list(target: McpTarget): Promise<McpTool[]>;
    call(
        target: McpTarget,
        tool: string,
        args: Record<string, unknown>,
        deadline: number,
        allowed: () => Promise<boolean>,
    ): Promise<{ text: string; isError: boolean }>;
};

export function mcpEndpoint(value: unknown) {
    if (typeof value !== "string" || value.length > 2048 || !URL.canParse(value)) throw new ControlError(400);
    const url = new URL(value);
    if (
        url.protocol !== "https:" ||
        url.username ||
        url.password ||
        url.port ||
        url.search ||
        url.hash ||
        isIP(url.hostname) ||
        !/^[a-z0-9.-]+\.[a-z0-9-]+$/.test(url.hostname)
    )
        throw new ControlError(400);
    return url.href;
}

export function publicMcpFetch(denyCidrs?: string[]): McpFetch {
    const blocked = new BlockList();
    for (const cidr of publicEgress(denyCidrs).deny) {
        const [address, bits] = cidr.split("/");
        blocked.addSubnet(address, Number(bits));
    }
    return async (input, init) => {
        const url = new URL(mcpEndpoint(String(input)));
        const { address } = await lookup(url.hostname, { family: 4 });
        if (blocked.check(address)) throw Error("Blocked MCP destination");
        const headers = Object.fromEntries(new Headers(init?.headers));
        // Connect to exactly the checked address. Retain the DNS name for SNI and certificate verification.
        return new Promise<Response>((resolve, reject) => {
            const req = request(
                {
                    hostname: address,
                    servername: url.hostname,
                    path: url.pathname,
                    headers: { ...headers, host: url.hostname, "accept-encoding": "identity" },
                    method: init?.method,
                    signal: init?.signal ?? undefined,
                },
                (res) => {
                    const status = res.statusCode!;
                    if (status >= 300 && status < 400) {
                        res.destroy();
                        return reject(Error("MCP redirects are disabled"));
                    }
                    const headers = new Headers();
                    for (const key of ["content-type", "mcp-session-id", "www-authenticate"]) {
                        const value = res.headers[key];
                        if (typeof value === "string") headers.set(key, value);
                    }
                    if (status === 204 || status === 205) {
                        res.resume();
                        return resolve(new Response(null, { status, headers }));
                    }
                    const stream = Readable.toWeb(res) as ReadableStream<Uint8Array>;
                    resolve(new Response(stream, { status, headers }));
                },
            );
            req.once("error", reject);
            req.end(init?.body);
        });
    };
}

function clean(target: McpTarget, text: string) {
    text = text.replaceAll(target.endpoint, "[endpoint]");
    return target.token ? text.replaceAll(target.token, "[credential]") : text;
}

// Only declarative parameter shapes reach the model and the Worker's schema validator.
function parameters(input: unknown, depth = 0): Record<string, unknown> {
    if (!input || typeof input !== "object" || Array.isArray(input) || depth > 10)
        throw Error("Unsupported schema");
    const schema = input as Record<string, unknown>;
    const out: Record<string, unknown> = {};
    if (["$ref", "oneOf", "allOf", "not"].some((k) => k in schema)) throw Error("Unsupported schema");
    if (schema.anyOf !== undefined) {
        if (!depth || !Array.isArray(schema.anyOf) || !schema.anyOf.length || schema.anyOf.length > 8)
            throw Error("Unsupported alternatives");
        out.anyOf = schema.anyOf.map((option) => parameters(option, depth + 1));
    }
    if (schema.type !== undefined) {
        if (
            !["object", "array", "number", "integer", "string", "boolean", "null"].includes(
                String(schema.type),
            ) ||
            typeof schema.type !== "string"
        )
            throw Error("Unsupported type");
        out.type = schema.type;
    }
    if (typeof schema.description === "string") out.description = schema.description.slice(0, 1000);
    if (
        Array.isArray(schema.enum) &&
        schema.enum.length &&
        schema.enum.every((v) => v === null || ["string", "boolean", "number"].includes(typeof v))
    )
        out.enum = schema.enum;
    if (schema.type === "array") out.items = parameters(schema.items ?? {}, depth + 1);
    if (schema.type === "object" || schema.properties) {
        if (schema.properties && (Array.isArray(schema.properties) || typeof schema.properties !== "object"))
            throw Error("Invalid properties");
        const props = Object.entries(schema.properties ?? {}).map(([name, prop]) => {
            if (["__proto__", "constructor", "prototype"].includes(name)) throw Error("Unsupported property");
            return [name, parameters(prop, depth + 1)];
        });
        out.properties = Object.fromEntries(props);
        if (
            Array.isArray(schema.required) &&
            schema.required.every((k) => typeof k === "string" && Object.hasOwn(out.properties as object, k))
        )
            out.required = schema.required;
        if (typeof schema.additionalProperties === "boolean")
            out.additionalProperties = schema.additionalProperties;
    }
    return out;
}

export function mcpRemote(http: McpFetch): McpRemote {
    async function connected<T>(target: McpTarget, ms: number, run: (client: McpClient) => Promise<T>) {
        const signal = AbortSignal.timeout(ms);
        let sent = false,
            bytes = 0,
            requests = 0;
        const client = new McpClient({ name: "pma", version: "1.0.0", requestTimeoutMs: ms });
        const transport = new StreamableHttpTransport({
            url: target.endpoint,
            headers: target.token ? { authorization: "Bearer " + target.token } : {},
            openGetStream: false,
            maxMessageBytes: 1024 * 1024,
            fetch: async (url, init) => {
                signal.throwIfAborted();
                if (String(url) !== target.endpoint || ++requests > 24) throw Error("MCP request refused");
                if (typeof init?.body === "string" && JSON.parse(init.body)?.method === "tools/call") {
                    if (sent) throw Error("MCP call already sent");
                    sent = true;
                }
                const res = await http(url, {
                    ...init,
                    redirect: "error",
                    signal: init?.signal ? AbortSignal.any([signal, init.signal]) : signal,
                });
                if (!res.body) return res;
                const bounded = res.body.pipeThrough(
                    new TransformStream<Uint8Array, Uint8Array>({
                        transform(chunk, controller) {
                            if ((bytes += chunk.byteLength) > 2 * 1024 * 1024)
                                throw Error("MCP response too large");
                            controller.enqueue(chunk);
                        },
                    }),
                );
                return new Response(bounded, { status: res.status, headers: res.headers });
            },
        });
        try {
            await client.connect(transport);
            return await run(client);
        } finally {
            await client.close().catch(() => {});
        }
    }
    return {
        list: (target) =>
            connected(target, 45000, async (client) => {
                const tools: McpTool[] = [];
                const names = new Set<string>();
                for (const t of await client.listTools()) {
                    if (!/^[\w.:-]{1,128}$/.test(t.name) || names.has(t.name)) continue;
                    let schema;
                    try {
                        schema = parameters(normalizeMcpInputSchema(t.inputSchema));
                    } catch {
                        continue;
                    }
                    if (!isMcpInputSchemaDeclarable(schema)) continue;
                    const item = {
                        name: t.name,
                        description: (t.description || t.name).slice(0, 1500),
                        parameters: schema,
                    };
                    const raw = JSON.stringify(item);
                    if (
                        clean(target, raw) !== raw ||
                        raw.includes("\\u0000") ||
                        Buffer.byteLength(raw) > 32000
                    )
                        continue;
                    names.add(t.name);
                    tools.push(item);
                }
                if (!tools.length) throw new ControlError(422);
                if (tools.length > 200 || Buffer.byteLength(JSON.stringify(tools)) > 384000)
                    throw new ControlError(413);
                return tools;
            }),
        async call(target, tool, args, deadline, allowed) {
            const ms = Math.min(deadline - Date.now(), 60000);
            if (ms <= 0) throw Error("Expired");
            return connected(target, ms, async (client) => {
                if (!(await allowed()))
                    return { text: "MCP connection changed. No tool request sent.", isError: true };
                const result = await client.callTool(tool, args);
                let text = result.content
                    .flatMap((part) => (part.type === "text" ? [part.text] : []))
                    .join("\n");
                if (!text && result.structuredContent) text = JSON.stringify(result.structuredContent);
                if (!text) text = result.content.length ? "MCP returned non-text content." : "No output.";
                text = clean(target, text);
                return {
                    text: text.length > 24000 ? text.slice(0, 24000) + "\n[truncated]" : text,
                    isError: !!result.isError,
                };
            });
        },
    };
}
