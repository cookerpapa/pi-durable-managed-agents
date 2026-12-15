import { ControlError } from "./tenant-control.ts";
import type { McpTool } from "./mcp-remote.ts";
import type { SkillItem } from "./skill-source.ts";
import type { SessionLease } from "./session-leases.ts";

function catalog<T>(kind: "skills" | "mcp") {
    return (url: string, secret: string) =>
        async ({ sessionId, leaseId, epoch }: SessionLease) => {
            const result = await catalogEndpoint(url, secret, kind, { lease: { sessionId, leaseId, epoch } });
            return (result as { items: T[] }).items;
        };
}
export const skillCatalog = catalog<SkillItem>("skills");
export const mcpCatalog = catalog<McpTool>("mcp");

export async function catalogEndpoint(
    url: string,
    secret: string,
    kind: "skills" | "mcp",
    request: object,
    web = false,
) {
    const endpoint = new URL((web ? "/files/" : "/") + kind, url);
    if (
        secret.length < 32 ||
        endpoint.username ||
        endpoint.password ||
        !(
            endpoint.protocol === "https:" ||
            (endpoint.protocol === "http:" && ["127.0.0.1", "[::1]", "localhost"].includes(endpoint.hostname))
        )
    )
        throw Error("Invalid catalog endpoint");
    const res = await fetch(endpoint, {
        method: "POST",
        redirect: "error",
        signal: AbortSignal.timeout(web ? 90000 : 8000),
        headers: { authorization: "Bearer " + secret, "content-type": "application/json" },
        body: JSON.stringify(request),
    });
    if (!res.ok) {
        await res.body?.cancel();
        throw new ControlError(res.status);
    }
    return res.json();
}
