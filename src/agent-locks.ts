import type { StorageWrite } from "@earendil-works/pi-durable";
import type { PoolClient } from "pg";

export async function lockMemberships(client: PoolClient, sessions: readonly string[]) {
    await client.query(`
        SELECT m.user_id FROM pma_platform.tenant_members m
        JOIN pma_platform.sessions s ON (s.tenant_id,s.assigned_user_id)=(m.tenant_id,m.user_id)
        WHERE s.session_id=ANY($1::uuid[])
        ORDER BY m.tenant_id,m.user_id FOR SHARE OF m
    `, [sessions]);
}

export async function lockAgentRoutes(
    client: PoolClient,
    groups: Iterable<{
        sessionId: string;
        writes: readonly StorageWrite[];
    }>,
) {
    const sources = new Set<string>();
    const targets: { sender: string; address: string }[] = [];
    for (const { sessionId, writes } of groups) {
        sources.add(sessionId);
        for (const write of writes) {
            if (write.type !== "entry" || write.value.kind !== "pi.tool-result") continue;
            const result = write.value.model?.[0];
            if (result?.role !== "toolResult" || result.isError) continue;
            const meta = result.details as { agentMail?: { target: string }; agentChild?: unknown } | undefined;
            if (meta?.agentMail || meta?.agentChild) {
                targets.push({ sender: sessionId, address: meta.agentMail?.target ?? "main" });
            }
        }
    }
    if (!targets.length) return;
    await lockMemberships(client, [...sources]);
    // Acquire the whole batch's Session locks before a sender can hold A while another holds B.
    await client.query(
        `
        WITH routes AS (SELECT * FROM jsonb_to_recordset($1::jsonb) AS r(sender uuid,address text))
        SELECT f.session_id FROM pma_platform.session_fencing f WHERE f.session_id IN (
            SELECT unnest($2::uuid[])
            UNION SELECT pma_platform.agent_target(sender,address) FROM routes
            UNION SELECT pma_platform.agent_target(sender,'main') FROM routes
        ) ORDER BY f.session_id FOR UPDATE
    `,
        [JSON.stringify(targets), [...sources]],
    );
}
