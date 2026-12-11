import type { StorageWrite } from "@earendil-works/pi-durable";
import type { NativeCommit } from "./native-projection.ts";
import type { SessionRecord } from "./session-log.ts";

export type DraftStart = Readonly<{ offset: string; epoch: string; seq: number }>;
export type LiveDocuments = Record<string, Readonly<{ version: number | null; draft: DraftStart | null }>>;
type DocumentChange = Extract<StorageWrite, { type: "document.change" }>;

export function draftChange(writes: readonly StorageWrite[]): DocumentChange | undefined {
    const [write] = writes;
    if (writes.length !== 1 || write?.type !== "document.change" || write.content.kind !== "delta") return;
    if (write.content.ops.length && write.content.ops.every(([op, path]) =>
        op !== "r" && path[0] === "generation" && path[1] === "message" && (op !== "d" || path.length > 2))) {
        return write;
    }
}

function replacesDraft(content: DocumentChange["content"]): boolean {
    return content.kind === "base" || content.ops.some(([op, path]) =>
        op === "r" || ((op === "s" || op === "d") && path[0] === "generation"
            && (path.length === 1 || (path.length === 2 && path[1] === "message"))));
}

export function projectDraft(
    commit: NativeCommit,
    offset: bigint,
    live: LiveDocuments,
    saveStart: (documentId: number, draft: DraftStart | null) => void,
): NativeCommit {
    const draft = draftChange(commit.writes);
    if (draft && live[draft.id]?.version === draft.content.version) {
        const document = live[draft.id];
        if (!document.draft) {
            const start = { offset: offset.toString(), epoch: commit.epoch, seq: commit.seq };
            live[draft.id] = { ...document, draft: start };
            saveStart(draft.id, start);
        }
        return { ...commit, writes: [] };
    }

    for (const write of commit.writes) {
        switch (write.type) {
            case "document.create":
            case "document.copy":
                if (write.record.kind === "pi.live" && write.record.scope.kind === "conversation"
                    && write.record.history === "latest") {
                    live[write.record.id] = { version: write.type === "document.create" ? write.content.version : null, draft: null };
                }
                break;
            case "document.change": {
                const document = live[write.id];
                if (!document || !replacesDraft(write.content)) break;
                if (document.draft) saveStart(write.id, null);
                live[write.id] = { version: write.content.version, draft: null };
                break;
            }
            case "document.retire":
                if (live[write.id]?.draft) saveStart(write.id, null);
                delete live[write.id];
                break;
        }
    }
    return commit;
}

export async function restoreDrafts(
    starts: ReadonlyMap<string, DraftStart>,
    nextSeq: number,
    read: (firstOffset: bigint) => AsyncIterable<{ offset: bigint; record: SessionRecord }>,
    append: (seq: number, write: StorageWrite) => void,
): Promise<void> {
    if (!starts.size) return;
    const first = [...starts.values()].reduce((a, b) => BigInt(a.offset) < BigInt(b.offset) ? a : b);
    const pending = new Set(starts.keys());
    let epoch = BigInt(first.epoch);
    let open = true;
    let expected = first.seq;
    for await (const { offset, record } of read(BigInt(first.offset))) {
        const incoming = BigInt(record.epoch);
        if (incoming < epoch) continue;
        if (record.kind === "fence") {
            if (incoming > epoch) {
                epoch = incoming;
                open = true;
            }
            continue;
        }
        if (incoming !== epoch) throw new Error("Kafka draft recovery found a writer without a fence");
        if (!open) continue;
        if (record.kind === "seal") {
            open = false;
            continue;
        }
        if (record.kind !== "commit" || record.seq !== expected) throw new Error("Missing Session commit during Kafka draft recovery");
        const draft = draftChange(record.writes);
        if (draft) {
            const id = String(draft.id);
            const start = starts.get(id);
            if (start && offset >= BigInt(start.offset)) {
                if (offset === BigInt(start.offset) && record.epoch === start.epoch && record.seq === start.seq) {
                    pending.delete(id);
                }
                append(record.seq, draft);
            }
        }
        if (++expected === nextSeq) break;
    }
    if (expected !== nextSeq || pending.size) throw new Error("Kafka draft recovery did not reach the projected Session sequence");
}
