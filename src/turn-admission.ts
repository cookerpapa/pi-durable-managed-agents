import { LiveDoc } from "@earendil-works/pi-durable";
import type { PoolClient } from "pg";
import { SessionQueries } from "./postgres.ts";
import { readConversationDocument } from "./storage.ts";
import type { MailTarget } from "./platform-mailbox.ts";

export async function readAdmission(client: PoolClient, target: MailTarget) {
    const { rows: [state] } = await client.query<{ configured: boolean; busy: boolean; waiting: boolean }>(`
        SELECT EXISTS(SELECT 1 FROM pma_platform.conversation_settings WHERE session_id=$1 AND conversation_id=$2)
            AS configured,
            EXISTS(SELECT 1 FROM pma_platform.turns WHERE session_id=$1 AND conversation_id=$2
                AND state IN ('queued','running')) AS busy,
            EXISTS(SELECT 1 FROM pma_platform.user_or_agent_messages WHERE session_id=$1 AND conversation_id=$2
                AND state IN ('pending','sending')) AS waiting
    `, [target.sessionId, target.conversationId]);
    if (state.configured && !state.busy && state.waiting) {
        const live = await readConversationDocument(
            new SessionQueries(client, target.sessionId), target.conversationId, LiveDoc.definition.kind,
        );
        state.busy = live?.value.run !== undefined;
    }
    return state;
}

export async function openNextTurns(client: PoolClient, targets: readonly MailTarget[]) {
    if (targets.length === 0) return [];
    const { rows } = await client.query<{ turn_id: string; opening_message_id: string }>(`
        SELECT * FROM pma_platform.open_next_turns($1::uuid[], $2::bigint[])
    `, [targets.map((target) => target.sessionId), targets.map((target) => target.conversationId)]);
    return rows;
}
