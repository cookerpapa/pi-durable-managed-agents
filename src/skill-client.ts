import { ControlError } from "./tenant-control.ts";
import type { SkillItem } from "./skill-source.ts";
import type { SessionLease } from "./session-leases.ts";

export function skillCatalog(url: string, secret: string) {
    return async ({ sessionId, leaseId, epoch }: SessionLease): Promise<SkillItem[]> => {
        const result = (await skillEndpoint(url, secret, { lease: { sessionId, leaseId, epoch } })) as {
            items: SkillItem[];
        };
        return result.items;
    };
}

export async function skillEndpoint(url: string, secret: string, request: object, web = false) {
    const endpoint = new URL(web ? "/files/skills" : "/skills", url);
    if (
        secret.length < 32 ||
        endpoint.username ||
        endpoint.password ||
        !(
            endpoint.protocol === "https:" ||
            (endpoint.protocol === "http:" && ["127.0.0.1", "[::1]", "localhost"].includes(endpoint.hostname))
        )
    )
        throw Error("Invalid Skill endpoint");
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
