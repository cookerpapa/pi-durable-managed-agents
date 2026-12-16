import crypto from "node:crypto";

export type ModelOwner = {
    proxy: string;
    sessionId: string;
    tenant_id: string;
    assigned_user_id: string;
};

const requestId: () => string = Reflect.get(crypto, "randomUUIDv7") ?? crypto.randomUUID;

// Pi Durable 1.10.0 calls streamSimple for generation and completeSimple for compaction.
export function gatewayArguments(owner: ModelOwner, method: string, args: unknown[]) {
    const purpose = method === "streamSimple" ? "generation" : method === "completeSimple" ? "compaction" : "unknown";
    const options = args[2] as { fetch?: typeof fetch } | undefined;
    const send = options?.fetch ?? globalThis.fetch;
    const target = new URL(owner.proxy.replace(/\/+$/, "") + "/responses");
    const tagged: typeof fetch = (input, init) => {
        const url = new URL(input instanceof Request ? input.url : input);
        if (url.origin !== target.origin || url.pathname !== target.pathname)
            throw new Error("Unexpected model gateway destination");
        const headers = new Headers(init?.headers ?? (input instanceof Request ? input.headers : undefined));
        headers.set("X-Pma-Request", [
            requestId(), owner.sessionId, owner.tenant_id, owner.assigned_user_id, purpose,
        ].join(" "));
        return send(input, { ...init, headers, redirect: "error" });
    };
    return [args[0], args[1], { ...options, fetch: tagged }];
}
