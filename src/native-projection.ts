import type { DocumentRecord, StorageWrite } from "@earendil-works/pi-durable";
import type { PoolClient } from "pg";
import type { SessionRecord } from "./session-log.ts";
import { encodeIndexedString, isCurrentOnly, nativeNextId } from "./storage.ts";

export type NativeCommit = Extract<SessionRecord, { kind: "commit" }>;
type DocumentChange = Extract<StorageWrite, { type: "document.change" }>;
type RecordType = "conversation" | "entry" | "task" | "submission";
type ObjectId = { session_id: string; id: number };
type StoredRow = ObjectId & { record: string };
type ConversationRow = StoredRow & { owner_conversation_id?: number; owner_task_id?: number };
type EntryRow = StoredRow & { conversation_id: number; head?: number; commit_seq: number };
type TaskRow = StoredRow & {
    conversation_id: number; kind: string; status: string; abort_requested: boolean; background: boolean;
};
type SubmissionRow = StoredRow & { conversation_id: number; request_id?: string; status: string };
type PendingRevision = { seq: number; content: DocumentChange["content"] };
type PendingDocument = ObjectId & { changes: PendingRevision[] };
type SessionRange = { session_id: string; epoch: string; first_seq: number; next_seq: string; next_id: number };

const taskStates = new Set(["pending", "running", "waiting", "sleeping", "completing", "terminal"]);
const submissionStates = new Set(["queued", "placed", "done", "unanswered"]);
const objectKey = (sessionId: string, id: string | number) => sessionId + "/" + id;

export function canBatchNativeCommit(commit: NativeCommit): boolean {
    return commit.writes.every((write) => write.type !== "document.create"
        && write.type !== "document.copy" && write.type !== "document.retire");
}

export async function applyNativeProjection(client: PoolClient, commits: readonly NativeCommit[]): Promise<void> {
    const sessions = new Map<string, SessionRange>();
    const ids = new Map<string, ObjectId & { record_type: RecordType }>();
    const conversations: ConversationRow[] = [];
    const entries: EntryRow[] = [];
    const tasks = new Map<string, TaskRow>();
    const submissions = new Map<string, SubmissionRow>();
    const documents = new Map<string, PendingDocument>();
    for (const { sessionId, epoch, seq, nextId, writes } of commits) {
        const session = sessions.get(sessionId) ?? { session_id: sessionId, epoch, first_seq: seq, next_seq: "", next_id: 2 };
        session.next_seq = String(BigInt(seq) + 1n);
        session.next_id = nativeNextId(writes, Math.max(session.next_id, nextId));
        sessions.set(sessionId, session);

        for (const write of writes) {
            if (write.type === "document.change") {
                const key = objectKey(sessionId, write.id);
                const document = documents.get(key) ?? { session_id: sessionId, id: write.id, changes: [] };
                if (document.changes.at(-1)?.seq === seq) throw new Error(`Document ${write.id} has more than one content command`);
                document.changes.push({ seq, content: write.content });
                documents.set(key, document);
                continue;
            }
            if (!("value" in write)) throw new Error("Unsupported native projection write");
            const key = objectKey(sessionId, write.value.id);
            const claimed = ids.get(key);
            if (claimed && (claimed.record_type !== write.type || write.type === "entry" || write.type === "conversation")) {
                throw new Error(`Conflicting native record ID ${write.value.id}`);
            }
            const id = { session_id: sessionId, id: write.value.id };
            ids.set(key, { ...id, record_type: write.type });
            const row = { ...id, record: JSON.stringify(write.value) };
            switch (write.type) {
                case "conversation":
                    conversations.push({
                        ...row, owner_conversation_id: write.value.owner?.conversationId, owner_task_id: write.value.owner?.taskId,
                    });
                    break;
                case "entry":
                    entries.push({ ...row, conversation_id: write.value.conversationId, head: write.value.head, commit_seq: seq });
                    break;
                case "task":
                    if (!taskStates.has(write.value.state.status)) throw new Error("Invalid native Task status");
                    tasks.set(key, {
                        ...row, conversation_id: write.value.conversationId, kind: encodeIndexedString(write.value.kind),
                        status: write.value.state.status, abort_requested: write.value.abortRequested === true,
                        background: write.value.background === true,
                    });
                    break;
                case "submission":
                    if (!submissionStates.has(write.value.status)) throw new Error("Invalid native Submission status");
                    // Projection stores the latest receipt. Deferred triggers settle mail and the Turn.
                    submissions.set(key, {
                        ...row, conversation_id: write.value.conversationId, status: write.value.status,
                        request_id: write.value.requestId === undefined ? undefined : encodeIndexedString(write.value.requestId),
                    });
                    break;
            }
        }
    }

    const history = await prepareRevisions(client, [...documents.values()]);
    await client.query("SELECT pi_durable.apply_native_projection($1::jsonb)", [JSON.stringify({
        sessions: [...sessions.values()], ids: [...ids.values()], conversations, entries,
        tasks: [...tasks.values()], submissions: [...submissions.values()], ...history,
    })]);
}

async function prepareRevisions(client: PoolClient, documents: readonly PendingDocument[]) {
    const resets: ObjectId[] = [];
    const revisions: (ObjectId & { seq: number; kind: string; version: number; content: string })[] = [];
    if (!documents.length) return { resets, revisions };

    const { rows } = await client.query<{ session_id: string; id: string; record: string; version: number | null }>(
        `SELECT d.session_id, d.id, d.record, latest.version
         FROM jsonb_to_recordset($1::jsonb) AS wanted(session_id uuid, id bigint)
         JOIN pi_durable.documents d USING (session_id, id)
         LEFT JOIN LATERAL (
             SELECT version FROM pi_durable.document_revisions r
             WHERE (r.session_id, r.document_id) = (d.session_id, d.id)
             ORDER BY seq DESC LIMIT 1
         ) latest ON true`,
        [JSON.stringify(documents.map(({ session_id, id }) => ({ session_id, id })))],
    );
    const existing = new Map(rows.map((row) => [objectKey(row.session_id, row.id), row]));
    for (const { session_id, id, changes } of documents) {
        const row = existing.get(objectKey(session_id, id));
        if (!row) throw new Error(`Unknown document: ${id}`);
        const record = JSON.parse(row.record) as DocumentRecord;
        if (record.retiredAt !== undefined) throw new Error(`Document ${id} is retired`);
        const currentOnly = isCurrentOnly(record);
        const start = revisions.length;
        let version = row.version;
        let reset = false;
        for (const { seq, content } of changes) {
            if (content.kind === "delta") {
                if (version === null) throw new Error(`Document ${id} delta has no base`);
                if (version !== content.version) throw new Error(`Document ${id} version transition requires a base`);
            } else if (currentOnly) {
                reset = true;
                revisions.length = start;
            }
            version = content.version;
            revisions.push({
                session_id, id, seq, kind: content.kind, version,
                content: JSON.stringify(content.kind === "base" ? content.value : content.ops),
            });
        }
        if (reset) resets.push({ session_id, id });
    }
    return { resets, revisions };
}
