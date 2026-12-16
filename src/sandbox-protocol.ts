import { setTimeout as delay } from "node:timers/promises";
import { Type, type Static } from "typebox";
import { Value } from "typebox/value";
import type { SessionLease } from "./session-leases.ts";
import type { Admission, ToolRequest } from "./tool-executor.ts";
import type { JobReply } from "./tool-replies.ts";

export const batchSize = 32;
export const lifetimeMs = 60_000;
const uuid = Type.String({ pattern: "^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$" });
const routeSchema = Type.Object({
    backend: Type.String({ pattern: "^[a-zA-Z0-9_.-]{1,100}$" }), boot: uuid, allocation: uuid,
}, { additionalProperties: false });
const leaseSchema = Type.Object({
    sessionId: uuid, leaseId: uuid, epoch: Type.String({ pattern: "^[1-9][0-9]{0,18}$" }),
}, { additionalProperties: false });
export type Route = Static<typeof routeSchema>;
export const isLease = (x: unknown): x is SessionLease => Value.Check(leaseSchema, x);
export const isRoute = (x: unknown): x is Route => Value.Check(routeSchema, x);
type Refusal = "stopped" | "fenced" | "unavailable";
export type Preparation = { decision: "ready"; route: Route; numbers: string[] }
    | { decision: Refusal | "preparing" };
export type Delivery = { decision: "inline"; reply: Exclude<JobReply, string> }
    | { decision: Refusal | "pending" | "unconfirmed" | "conflict" | "expired" };

const outcomes: Admission[] = ["accepted", "duplicate", "expired", "closed", "conflict", "fenced", "stopped"];
export function sandboxClient(url: string, secret: string, forwarded = false) {
    const endpoint = new URL(url);
    if (endpoint.username || endpoint.password || secret.length < 32 ||
        (endpoint.protocol !== "https:" &&
            !(endpoint.protocol === "http:" && ["localhost", "127.0.0.1", "[::1]"].includes(endpoint.hostname))))
        throw Error("Invalid sandbox endpoint");
    async function post(path: string, body: unknown) {
        const response = await fetch(new URL(path, endpoint), {
            method: "POST",
            redirect: "error",
            signal: AbortSignal.timeout(15000),
            headers: {
                authorization: "Bearer " + secret,
                "content-type": "application/json",
                ...(forwarded ? { "pma-forwarded": "1" } : {}),
            },
            body: JSON.stringify(body),
        });
        if (!response.ok) {
            await response.body?.cancel();
            throw Error("Sandbox service unavailable");
        }
        return response.json();
    }
    return {
        async submit(request: ToolRequest): Promise<Admission> {
            const { decision } = await post("/tools", request) as { decision: Admission };
            if (!outcomes.includes(decision)) throw Error("Invalid admission response");
            return decision;
        },
        async prepare({ sessionId, leaseId, epoch }: SessionLease): Promise<Preparation> {
            const result = await post("/prepare", { sessionId, leaseId, epoch }) as Preparation;
            if (result.decision === "ready" ? isRoute(result.route) &&
                Value.Check(Type.Array(uuid, { minItems: 1, maxItems: batchSize, uniqueItems: true }), result.numbers)
                : ["stopped", "fenced", "unavailable", "preparing"].includes(result.decision)) return result;
            throw Error("Invalid preparation response");
        },
        async execute(route: Route, request: ToolRequest): Promise<Delivery> {
            const result = await post("/tools", { route, request }) as Delivery;
            if (result.decision === "inline" ? typeof result.reply?.text === "string" && typeof result.reply.isError === "boolean"
                : ["pending","fenced","stopped","unavailable","expired","conflict","unconfirmed"].includes(result.decision))
                return result;
            throw Error("Invalid dispatch response");
        },
    };
}

export type WorkspaceTransport = Pick<ReturnType<typeof sandboxClient>, "prepare" | "execute">;

/** Created with the extension on each lease, including warm Harness reuse. */
export function workspaceChannel(transport: WorkspaceTransport) {
    let batch: { route: Route; numbers: string[]; expires: number } | undefined;
    let preparing: Promise<Preparation> | undefined;
    async function refill(lease: SessionLease) {
        const started = performance.now();
        const result = await transport.prepare(lease);
        if (result.decision === "ready")
            batch = { ...result, expires: started + lifetimeMs - 1000 };
        return result;
    }
    return {
        async take(lease: SessionLease, signal: AbortSignal | undefined, budget: number, canSend: () => boolean) {
            const until = performance.now() + budget;
            while (performance.now() < until) {
                signal?.throwIfAborted();
                if (!canSend()) return;
                if (batch && batch.expires > performance.now() && batch.numbers.length)
                    return { id: batch.numbers.pop()!, route: batch.route };
                preparing ??= refill(lease).finally(() => { preparing = undefined; });
                const result = await preparing;
                if (result.decision === "preparing") await delay(100, undefined, { signal });
                else if (result.decision !== "ready") return result.decision;
            }
            return "unavailable" as const;
        },
        async send(route: Route, request: ToolRequest) {
            try {
                const result = await transport.execute(route, request);
                if (result.decision !== "pending" && result.decision !== "inline" && batch?.route === route)
                    batch = undefined;
                return result;
            } catch (error) {
                if (batch?.route === route) batch = undefined;
                throw error;
            }
        },
    };
}
export type WorkspaceChannel = ReturnType<typeof workspaceChannel>;
